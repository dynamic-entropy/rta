// Copyright 2026 The rta Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package classify

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// Classification is one classified failure.
// Error is the wire value. ErrorClass is the metrics label.
type Classification struct {
	Class Class
	Error *msg.TransferError
}

// ErrorClass returns the stable error_class label.
func (c Classification) ErrorClass() string {
	return c.Class.Label()
}

// Classify applies the FTS table and builds the wire message.
// text is the storage message. An empty text uses the canonical
// sentence for the errno, which is also what the table then sees.
// A connection reset stays recoverable even when the message matches
// a non-retry needle.
func Classify(scope msg.Scope, phase msg.Phase, errno int, text string) (Classification, error) {
	return build(scope, phase, classForErrno(errno), errno, 0, text, "", recoverFromTable)
}

// FromHTTP maps a failure status onto an errno and then classifies it.
// 401 and 403 are EACCES, 404 is ENOENT, 409 is ENOENT for a missing
// parent, 412 is EEXIST, and 507 is ENOSPC. 429 is EAGAIN and always
// recoverable: dCache answers it to every request from an agent for 20s
// after a few bad tokens, whichever job sent them. Any other 5xx is EIO
// and stays recoverable. Any other 4xx is EUNKNOWN and is not recoverable.
// Statuses below 400 are not failures.
func FromHTTP(scope msg.Scope, phase msg.Phase, status int, text string) (Classification, error) {
	if status < http.StatusBadRequest || status > 599 {
		return Classification{}, fmt.Errorf("classify: status %d is not an HTTP error", status)
	}
	extra := ""
	mode := recoverFromTable
	errno := 0
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		errno = EACCES
	case http.StatusNotFound:
		errno = ENOENT
	case http.StatusConflict:
		errno = ENOENT
		extra = "parent collection is missing"
	case http.StatusPreconditionFailed:
		errno = EEXIST
	case http.StatusInsufficientStorage:
		errno = ENOSPC
	case http.StatusTooManyRequests:
		errno = EAGAIN
		mode = recoverAlways
	default:
		if status >= http.StatusInternalServerError {
			errno = EIO
			mode = recoverAlways
		} else {
			mode = recoverNever
			if text == "" {
				text = "HTTP " + strconv.Itoa(status)
			}
		}
	}
	return build(scope, phase, classForErrno(errno), errno, status, text, extra, mode)
}

// FromError maps a transport or syscall error onto the table.
// Timeouts, including a net.Error that reports Timeout, are ETIMEDOUT.
// Connection resets stay recoverable. context.Canceled is ECANCELED.
// A plain error is EUNKNOWN and is classified from its text.
func FromError(scope msg.Scope, phase msg.Phase, cause error, text string) (Classification, error) {
	if cause == nil {
		return Classification{}, errors.New("classify: nil error")
	}
	errno := errnoOf(cause)
	if text == "" && errno == 0 {
		text = cause.Error()
	}
	return build(scope, phase, classForErrno(errno), errno, 0, text, "", recoverFromTable)
}

// TokenExpired is the failure used when a token is too short and refresh
// does not fix it. The scope is TRANSFER and the failure is recoverable.
func TokenExpired(phase msg.Phase) (Classification, error) {
	return build(msg.ScopeTransfer, phase, ClassTokenExpired, 0, 0, "", "", recoverAlways)
}

// Stalled is a marker-idle or no-progress timeout. kind is empty,
// StallMarkerIdle, or StallNoProgress. The failure is recoverable.
func Stalled(phase msg.Phase, kind string) (Classification, error) {
	switch kind {
	case "", StallMarkerIdle, StallNoProgress:
	default:
		return Classification{}, fmt.Errorf("classify: stall kind %q is not marker_idle or no_progress", kind)
	}
	return build(msg.ScopeTransfer, phase, ClassStalled, 0, 0, kind, "", recoverAlways)
}

// LeaseLost is the class recorded when the broker lease is lost.
// The supervisor publishes no result in that case. The class is
// recoverable so a result that does carry it asks Rucio to retry.
func LeaseLost(phase msg.Phase) (Classification, error) {
	return build(msg.ScopeTransfer, phase, ClassLeaseLost, 0, 0, "", "", recoverAlways)
}

type recoverMode int

const (
	recoverFromTable recoverMode = iota
	recoverAlways
	recoverNever
)

func build(scope msg.Scope, phase msg.Phase, class Class, errno, status int, text, extra string, mode recoverMode) (Classification, error) {
	detail := text
	if text == "" {
		detail = extra
	}
	if class == ClassUnknown && errno != 0 && detail == "" {
		detail = "errno " + strconv.Itoa(errno)
	}
	transferErr, err := msg.NewTransferError(scope, phase, string(class), status, false, detail)
	if err != nil {
		return Classification{}, err
	}
	searched := text
	if text == "" {
		var sentenceErr error
		searched, sentenceErr = canonicalSentence(class)
		if sentenceErr != nil {
			return Classification{}, sentenceErr
		}
	}
	// recoverNever keeps the zero value: the failure is not recoverable.
	var recoverable bool
	switch mode {
	case recoverAlways:
		recoverable = true
	case recoverFromTable:
		recoverable = errno == ECONNRESET || Retry(errno, string(scope), searched)
	}
	transferErr.Recoverable = recoverable
	return Classification{Class: class, Error: transferErr}, nil
}

// canonicalSentence is the text msg.NewTransferError emits for class
// when no detail is appended. An empty caller message is classified
// against that sentence, because it is the text on the wire.
func canonicalSentence(class Class) (string, error) {
	probe, err := msg.NewTransferError(msg.ScopeTransfer, msg.PhaseTransfer, string(class), 0, false, "")
	if err != nil {
		return "", err
	}
	const marker = "] "
	i := strings.Index(probe.Message, marker)
	if i < 0 || i+len(marker) >= len(probe.Message) {
		return "", errors.New("classify: canonical sentence missing")
	}
	return probe.Message[i+len(marker):], nil
}

func errnoOf(cause error) int {
	switch {
	case isTimeout(cause):
		return ETIMEDOUT
	case errors.Is(cause, syscall.ECONNRESET) || strings.Contains(strings.ToLower(cause.Error()), "connection reset"):
		return ECONNRESET
	case errors.Is(cause, context.Canceled):
		return ECANCELED
	case errors.Is(cause, syscall.EPERM):
		return EPERM
	case errors.Is(cause, syscall.ENOENT):
		return ENOENT
	case errors.Is(cause, syscall.EIO):
		return EIO
	case errors.Is(cause, syscall.E2BIG):
		return E2BIG
	case errors.Is(cause, syscall.EAGAIN):
		return EAGAIN
	case errors.Is(cause, syscall.EACCES):
		return EACCES
	case errors.Is(cause, syscall.EFAULT):
		return EFAULT
	case errors.Is(cause, syscall.EEXIST):
		return EEXIST
	case errors.Is(cause, syscall.ENOTDIR):
		return ENOTDIR
	case errors.Is(cause, syscall.EISDIR):
		return EISDIR
	case errors.Is(cause, syscall.EFBIG):
		return EFBIG
	case errors.Is(cause, syscall.ENOSPC):
		return ENOSPC
	case errors.Is(cause, syscall.EROFS):
		return EROFS
	case errors.Is(cause, syscall.ENAMETOOLONG):
		return ENAMETOOLONG
	case errors.Is(cause, syscall.EPROTONOSUPPORT):
		return EPROTONOSUPPORT
	case errors.Is(cause, syscall.ECONNREFUSED):
		return ECONNREFUSED
	case errors.Is(cause, syscall.ETIMEDOUT):
		return ETIMEDOUT
	case errors.Is(cause, syscall.ECANCELED):
		return ECANCELED
	default:
		return 0
	}
}

func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var timed interface{ Timeout() bool }
	if errors.As(err, &timed) && timed.Timeout() {
		return true
	}
	return errors.Is(err, syscall.ETIMEDOUT)
}
