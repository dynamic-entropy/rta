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

package webdav

import (
	"errors"
	"net/http"
	"strconv"
)

// Errno-style codes for metadata failures. The names match the result
// error codes in internal/msg and the mapping in design §2.6.
const (
	// CodeEACCES is HTTP 401 and 403.
	CodeEACCES = "EACCES"
	// CodeENOENT is HTTP 404 and a missing parent (409).
	CodeENOENT = "ENOENT"
	// CodeEEXIST is HTTP 412.
	CodeEEXIST = "EEXIST"
	// CodeENOSPC is HTTP 507.
	CodeENOSPC = "ENOSPC"
	// CodeENOTSUP is HTTP 405, or 501 when the server has no such method.
	CodeENOTSUP = "ENOTSUP"
	// CodeEINVAL is a request or redirect the client will not send.
	CodeEINVAL = "EINVAL"
	// CodeEIO is a status or transport failure with no more specific code.
	CodeEIO = "EIO"
	// CodeETIMEDOUT is a timeout, including HTTP 408.
	CodeETIMEDOUT = "ETIMEDOUT"
	// CodeECONNRESET is a connection reset by the peer.
	CodeECONNRESET = "ECONNRESET"
	// CodeECANCELED is a cancelled context.
	CodeECANCELED = "ECANCELED"
)

var (
	// ErrRedirectLoop is a Location that returns to a URL already requested.
	ErrRedirectLoop = errors.New("redirect loop")
	// ErrTooManyRedirects is a chain longer than MaxRedirects.
	ErrTooManyRedirects = errors.New("too many redirects")
	// ErrRedirectDowngrade is a Location that changes https to http.
	ErrRedirectDowngrade = errors.New("https to http redirect")
	// ErrRedirectNotHTTPS is a Location whose scheme is not https.
	ErrRedirectNotHTTPS = errors.New("redirect target is not https")
)

// Error is one failed metadata call or a redirect the client refused.
type Error struct {
	// Op is the HTTP method, or MKCOL for a parent-creation failure.
	Op string
	// URL is the resource the failure is about.
	URL string
	// StatusCode is the HTTP status. It is zero for a transport failure.
	StatusCode int
	// Code is an errno-style token such as ENOENT or EACCES.
	Code string
	// Recoverable is true for 5xx responses, timeouts, and connection resets.
	Recoverable bool
	// Err is the underlying failure, when there is one.
	Err error
}

// Error returns the method, URL, status, and code.
func (e *Error) Error() string {
	if e == nil {
		return "webdav: nil error"
	}
	msg := e.Op
	if e.URL != "" {
		if msg != "" {
			msg += " "
		}
		msg += e.URL
	}
	if e.StatusCode != 0 {
		if msg != "" {
			msg += ": "
		}
		msg += strconv.Itoa(e.StatusCode)
		if text := http.StatusText(e.StatusCode); text != "" {
			msg += " " + text
		}
	}
	if e.Code != "" {
		msg += " [" + e.Code + "]"
	}
	if e.Err != nil {
		if msg != "" {
			msg += ": "
		}
		msg += e.Err.Error()
	}
	if msg == "" {
		return "webdav: request failed"
	}
	return msg
}

// Unwrap returns the underlying error.
func (e *Error) Unwrap() error { return e.Err }

// IsNotExist reports whether err is a metadata error with code ENOENT.
func IsNotExist(err error) bool {
	var target *Error
	return errors.As(err, &target) && target.Code == CodeENOENT
}

// IsMethodNotAllowed reports whether err is HTTP 405.
func IsMethodNotAllowed(err error) bool {
	var target *Error
	return errors.As(err, &target) && target.StatusCode == http.StatusMethodNotAllowed
}

// MapStatus converts an HTTP status to an errno-style code.
// 5xx, and 408, are recoverable. 401 and 403 are EACCES, 404 and 409
// are ENOENT, 412 is EEXIST, and 507 is ENOSPC.
func MapStatus(status int) (code string, recoverable bool) {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return CodeEACCES, false
	case http.StatusNotFound, http.StatusConflict:
		return CodeENOENT, false
	case http.StatusPreconditionFailed:
		return CodeEEXIST, false
	case http.StatusInsufficientStorage:
		return CodeENOSPC, true
	case http.StatusMethodNotAllowed:
		return CodeENOTSUP, false
	case http.StatusNotImplemented:
		return CodeENOTSUP, true
	case http.StatusRequestTimeout:
		return CodeETIMEDOUT, true
	case http.StatusBadRequest, http.StatusRequestURITooLong, http.StatusRequestedRangeNotSatisfiable:
		return CodeEINVAL, false
	default:
		if status >= 500 && status <= 599 {
			return CodeEIO, true
		}
		if status >= 400 && status <= 499 {
			return CodeEIO, false
		}
		return "", false
	}
}

func statusError(op, rawURL string, status int) *Error {
	code, recoverable := MapStatus(status)
	if code == "" {
		code = CodeEIO
	}
	return &Error{
		Op:          op,
		URL:         rawURL,
		StatusCode:  status,
		Code:        code,
		Recoverable: recoverable,
	}
}
