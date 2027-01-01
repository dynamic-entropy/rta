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

package classify_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc/classify"
)

func TestClassLabelsAreStable(t *testing.T) {
	t.Parallel()
	want := []string{
		"EPERM",
		"ENOENT",
		"EIO",
		"E2BIG",
		"EAGAIN",
		"EACCES",
		"EFAULT",
		"EEXIST",
		"ENOTDIR",
		"EISDIR",
		"EFBIG",
		"ENOSPC",
		"EROFS",
		"ENAMETOOLONG",
		"EPROTONOSUPPORT",
		"ECONNRESET",
		"ECONNREFUSED",
		"ETIMEDOUT",
		"ECANCELED",
		"TOKEN_EXPIRED",
		"STALLED",
		"LEASE_LOST",
		"EUNKNOWN",
	}
	labelRE := regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	got := classify.Classes()
	if !slices.Equal(gotLabels(got), want) {
		t.Fatalf("labels %#v, want %#v", gotLabels(got), want)
	}
	seen := map[string]bool{}
	for _, class := range got {
		label := class.Label()
		if label != string(class) || !labelRE.MatchString(label) || seen[label] {
			t.Fatalf("label %q for %q", label, class)
		}
		seen[label] = true
	}
}

func TestClassifyMessagesAndClasses(t *testing.T) {
	t.Parallel()
	phase := msg.PhaseTransfer

	exist, err := classify.Classify(msg.ScopeDestination, msg.PhasePreparation, classify.EEXIST, "")
	if err != nil {
		t.Fatal(err)
	}
	const overwrite = "DESTINATION [17] Destination file exists and overwrite is not enabled"
	if exist.Error.Message != overwrite {
		t.Fatalf("message %q", exist.Error.Message)
	}
	if !strings.Contains(exist.Error.Message, msg.FileExistsMessage) {
		t.Fatalf("missing overwrite sentence in %q", exist.Error.Message)
	}
	if exist.ErrorClass() != "EEXIST" || exist.Error.Code != "EEXIST" || exist.Error.Recoverable {
		t.Fatalf("class %s code %s recoverable %v", exist.ErrorClass(), exist.Error.Code, exist.Error.Recoverable)
	}
	// FTS matches "File exists and overwrite" with a capital F. The Rucio
	// sentence starts "Destination file exists", so the needle does not
	// match. DESTINATION and TRANSFER still refuse EEXIST by errno.
	// SOURCE does not list EEXIST, so that scope stays recoverable.
	sourceExist, err := classify.Classify(msg.ScopeSource, phase, classify.EEXIST, "")
	if err != nil {
		t.Fatal(err)
	}
	if sourceExist.Error.Message != "SOURCE [17] "+msg.FileExistsMessage || !sourceExist.Error.Recoverable {
		t.Fatalf("source exist %+v", sourceExist.Error)
	}
	if !classify.Retry(0, "SOURCE", msg.FileExistsMessage) {
		t.Fatal("overwrite sentence tripped the case-sensitive File exists needle")
	}
	if classify.Retry(0, "SOURCE", "File exists and overwrite") {
		t.Fatal("the FTS needle itself was retried")
	}
	if !classify.Retry(classify.EEXIST, "SOURCE", "x") {
		t.Fatal("SOURCE EEXIST with a neutral message was not retried")
	}

	httpExist, err := classify.FromHTTP(msg.ScopeDestination, msg.PhasePreparation, http.StatusPreconditionFailed, "")
	if err != nil {
		t.Fatal(err)
	}
	if httpExist.Error.Message != overwrite || httpExist.Error.HTTPStatus != http.StatusPreconditionFailed || httpExist.Error.Recoverable {
		t.Fatalf("412 %+v", httpExist.Error)
	}
	if httpExist.ErrorClass() != "EEXIST" {
		t.Fatalf("412 class %s", httpExist.ErrorClass())
	}

	withDetail, err := classify.Classify(msg.ScopeDestination, msg.PhasePreparation, classify.EEXIST, "size 10")
	if err != nil {
		t.Fatal(err)
	}
	if withDetail.Error.Message != overwrite+" size 10" {
		t.Fatalf("detail %q", withDetail.Error.Message)
	}

	type httpCase struct {
		status      int
		scope       msg.Scope
		text        string
		class       string
		recoverable bool
		message     string
	}
	httpCases := []httpCase{
		{http.StatusUnauthorized, msg.ScopeSource, "", "EACCES", false, "SOURCE [13] Permission denied"},
		{http.StatusForbidden, msg.ScopeDestination, "", "EACCES", false, "DESTINATION [13] Permission denied"},
		{http.StatusNotFound, msg.ScopeSource, "", "ENOENT", false, "SOURCE [2] No such file or directory"},
		{http.StatusConflict, msg.ScopeDestination, "", "ENOENT", false, "DESTINATION [2] No such file or directory parent collection is missing"},
		{http.StatusInsufficientStorage, msg.ScopeTransfer, "", "ENOSPC", false, "TRANSFER [28] No space left on device"},
		{http.StatusInsufficientStorage, msg.ScopeSource, "", "ENOSPC", true, "SOURCE [28] No space left on device"},
		{http.StatusInternalServerError, msg.ScopeTransfer, "", "EIO", true, "TRANSFER [5] Input/output error"},
		{http.StatusServiceUnavailable, msg.ScopeDestination, "Permission denied", "EIO", true, "DESTINATION [5] Input/output error Permission denied"},
		{599, msg.ScopeSource, "", "EIO", true, "SOURCE [5] Input/output error"},
		{http.StatusTooManyRequests, msg.ScopeDestination, "", "EAGAIN", true, "DESTINATION [11] Resource temporarily unavailable"},
		{http.StatusTooManyRequests, msg.ScopeTransfer, "Permission denied", "EAGAIN", true, "TRANSFER [11] Resource temporarily unavailable Permission denied"},
		{http.StatusBadRequest, msg.ScopeDestination, "", "EUNKNOWN", false, "DESTINATION [EUNKNOWN] unclassified transfer error HTTP 400"},
	}
	for _, tc := range httpCases {
		t.Run(fmt.Sprintf("%s-%d", tc.scope, tc.status), func(t *testing.T) {
			t.Parallel()
			got, err := classify.FromHTTP(tc.scope, phase, tc.status, tc.text)
			if err != nil {
				t.Fatal(err)
			}
			if got.ErrorClass() != tc.class || got.Error.Code != tc.class || got.Error.Recoverable != tc.recoverable {
				t.Fatalf("class %s code %s recoverable %v", got.ErrorClass(), got.Error.Code, got.Error.Recoverable)
			}
			if got.Error.HTTPStatus != tc.status || got.Error.Message != tc.message {
				t.Fatalf("status %d message %q", got.Error.HTTPStatus, got.Error.Message)
			}
		})
	}

	if _, err := classify.FromHTTP(msg.ScopeSource, phase, http.StatusOK, ""); err == nil {
		t.Fatal("accepted a success status")
	}
	if _, err := classify.FromHTTP(msg.ScopeSource, phase, 399, ""); err == nil {
		t.Fatal("accepted status 399")
	}
	if _, err := classify.FromHTTP(msg.ScopeSource, phase, 600, ""); err == nil {
		t.Fatal("accepted status 600")
	}

	// 5xx is recoverable even when the body matches a non-retry needle.
	// The FTS table itself would not retry that message on EIO.
	if classify.Retry(classify.EIO, "TRANSFER", "Permission denied") {
		t.Fatal("table retried EIO Permission denied")
	}
}

func TestCanonicalPhrasesStayInTheMessage(t *testing.T) {
	t.Parallel()
	// Operator suspicious_pattern regexes are applied to the whole err_msg.
	// Upstream Rucio ships no default list; these are the bracket shape and
	// the phrases those regexes are written against.
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`^SOURCE \[\d+\]`),
		regexp.MustCompile(`\[2\].*No such file or directory`),
		regexp.MustCompile(`\[13\].*Permission denied`),
		regexp.MustCompile(`Destination file exists and overwrite is not enabled`),
		regexp.MustCompile(`checksum do not match`),
		regexp.MustCompile(`CHECKSUM MISMATCH`),
		regexp.MustCompile(`The source file is not ONLINE`),
	}
	samples := []struct {
		errno int
		scope msg.Scope
		text  string
	}{
		{classify.ENOENT, msg.ScopeSource, ""},
		{classify.EACCES, msg.ScopeSource, ""},
		{classify.EEXIST, msg.ScopeDestination, ""},
		{classify.EIO, msg.ScopeSource, "checksum do not match"},
		{classify.EIO, msg.ScopeDestination, "CHECKSUM MISMATCH"},
		{classify.EAGAIN, msg.ScopeSource, "The source file is not ONLINE"},
	}
	var messages []string
	for _, sample := range samples {
		got, err := classify.Classify(sample.scope, msg.PhaseTransfer, sample.errno, sample.text)
		if err != nil {
			t.Fatal(err)
		}
		messages = append(messages, got.Error.Message)
		if sample.text != "" && !strings.Contains(got.Error.Message, sample.text) {
			t.Fatalf("dropped caller text %q from %q", sample.text, got.Error.Message)
		}
		if got.Error.Recoverable != classify.Retry(sample.errno, string(sample.scope), searched(sample.errno, sample.text)) {
			t.Fatalf("recoverable disagrees with the table for errno %d text %q (%s)", sample.errno, sample.text, got.Error.Message)
		}
	}
	for _, pattern := range patterns {
		if !slices.ContainsFunc(messages, pattern.MatchString) {
			t.Fatalf("pattern %s matched none of %#v", pattern, messages)
		}
	}
}

func TestRTAClasses(t *testing.T) {
	t.Parallel()
	expired, err := classify.TokenExpired(msg.PhasePreparation)
	if err != nil {
		t.Fatal(err)
	}
	if expired.ErrorClass() != "TOKEN_EXPIRED" || expired.Error.Scope != msg.ScopeTransfer || !expired.Error.Recoverable {
		t.Fatalf("%+v", expired.Error)
	}
	if expired.Error.Message != "TRANSFER [TOKEN_EXPIRED] token was too short" || expired.Error.HTTPStatus != 0 {
		t.Fatalf("token message %q status %d", expired.Error.Message, expired.Error.HTTPStatus)
	}

	stalled, err := classify.Stalled(msg.PhaseTransfer, "")
	if err != nil {
		t.Fatal(err)
	}
	if stalled.ErrorClass() != "STALLED" || !stalled.Error.Recoverable || stalled.Error.Message != "TRANSFER [STALLED] transfer stalled" {
		t.Fatalf("%+v", stalled.Error)
	}
	idle, err := classify.Stalled(msg.PhaseTransfer, classify.StallMarkerIdle)
	if err != nil {
		t.Fatal(err)
	}
	if idle.Error.Message != "TRANSFER [STALLED] transfer stalled marker_idle" || idle.ErrorClass() != "STALLED" || !idle.Error.Recoverable {
		t.Fatalf("idle %+v", idle.Error)
	}
	progress, err := classify.Stalled(msg.PhaseTransfer, classify.StallNoProgress)
	if err != nil {
		t.Fatal(err)
	}
	if progress.Error.Message != "TRANSFER [STALLED] transfer stalled no_progress" {
		t.Fatalf("progress %q", progress.Error.Message)
	}
	if _, err := classify.Stalled(msg.PhaseTransfer, "other"); err == nil {
		t.Fatal("accepted an unknown stall kind")
	}

	lost, err := classify.LeaseLost(msg.PhaseTransfer)
	if err != nil {
		t.Fatal(err)
	}
	if lost.ErrorClass() != "LEASE_LOST" || lost.Error.Scope != msg.ScopeTransfer || !lost.Error.Recoverable {
		t.Fatalf("%+v", lost.Error)
	}
	if lost.Error.Message != "TRANSFER [LEASE_LOST] lease lost" {
		t.Fatalf("lease %q", lost.Error.Message)
	}
}

func TestClassifyErrorMapsTransport(t *testing.T) {
	t.Parallel()
	phase := msg.PhaseTransfer
	scope := msg.ScopeTransfer

	timeout, err := classify.FromError(scope, phase, context.DeadlineExceeded, "")
	if err != nil {
		t.Fatal(err)
	}
	if timeout.ErrorClass() != "ETIMEDOUT" || !timeout.Error.Recoverable || timeout.Error.Message != "TRANSFER [110] Connection timed out" {
		t.Fatalf("deadline %+v", timeout.Error)
	}
	osTimeout, err := classify.FromError(scope, phase, os.ErrDeadlineExceeded, "")
	if err != nil || osTimeout.ErrorClass() != "ETIMEDOUT" || !osTimeout.Error.Recoverable {
		t.Fatalf("os deadline %+v %v", osTimeout.Error, err)
	}
	netTimeout, err := classify.FromError(scope, phase, timeoutNetError{}, "")
	if err != nil || netTimeout.ErrorClass() != "ETIMEDOUT" || !netTimeout.Error.Recoverable {
		t.Fatalf("net timeout %+v %v", netTimeout.Error, err)
	}

	reset, err := classify.FromError(scope, phase, fmt.Errorf("read: %w", syscall.ECONNRESET), "Permission denied")
	if err != nil {
		t.Fatal(err)
	}
	if reset.ErrorClass() != "ECONNRESET" || !reset.Error.Recoverable {
		t.Fatalf("reset %+v", reset.Error)
	}
	if reset.Error.Message != "TRANSFER [104] Connection reset by peer Permission denied" {
		t.Fatalf("reset message %q", reset.Error.Message)
	}
	// The table would stop for this message. A reset stays recoverable,
	// including when the caller already has the errno.
	if classify.Retry(classify.ECONNRESET, "TRANSFER", "Permission denied") {
		t.Fatal("table retried a reset that said Permission denied")
	}
	fromErrno, err := classify.Classify(scope, phase, classify.ECONNRESET, "Permission denied")
	if err != nil || !fromErrno.Error.Recoverable || fromErrno.ErrorClass() != "ECONNRESET" {
		t.Fatalf("errno reset %+v %v", fromErrno.Error, err)
	}
	stringReset, err := classify.FromError(scope, phase, errors.New("read: connection reset by peer"), "")
	if err != nil || stringReset.ErrorClass() != "ECONNRESET" || !stringReset.Error.Recoverable {
		t.Fatalf("string reset %+v %v", stringReset.Error, err)
	}

	refused, err := classify.FromError(scope, phase, syscall.ECONNREFUSED, "")
	if err != nil || refused.ErrorClass() != "ECONNREFUSED" || !refused.Error.Recoverable {
		t.Fatalf("refused %+v %v", refused.Error, err)
	}
	if refused.Error.Message != "TRANSFER [111] Connection refused" {
		t.Fatalf("refused message %q", refused.Error.Message)
	}

	missing, err := classify.FromError(msg.ScopeSource, phase, syscall.ENOENT, "")
	if err != nil || missing.ErrorClass() != "ENOENT" || missing.Error.Recoverable {
		t.Fatalf("enoent %+v %v", missing.Error, err)
	}

	canceled, err := classify.FromError(scope, phase, context.Canceled, "")
	if err != nil || canceled.ErrorClass() != "ECANCELED" || canceled.Error.Recoverable {
		t.Fatalf("canceled %+v %v", canceled.Error, err)
	}
	if canceled.Error.Message != "TRANSFER [125] Operation canceled" {
		t.Fatalf("canceled message %q", canceled.Error.Message)
	}

	plain, err := classify.FromError(scope, phase, errors.New("boom"), "")
	if err != nil || plain.ErrorClass() != "EUNKNOWN" || !plain.Error.Recoverable {
		t.Fatalf("plain %+v %v", plain.Error, err)
	}
	if plain.Error.Message != "TRANSFER [EUNKNOWN] unclassified transfer error boom" {
		t.Fatalf("plain message %q", plain.Error.Message)
	}
	denied, err := classify.FromError(scope, phase, errors.New("Permission denied"), "")
	if err != nil || denied.Error.Recoverable || denied.ErrorClass() != "EUNKNOWN" {
		t.Fatalf("denied %+v %v", denied.Error, err)
	}

	if _, err := classify.FromError(scope, phase, nil, ""); err == nil {
		t.Fatal("accepted a nil error")
	}
}

func TestErrnoMessagesMatchTheWireConstructor(t *testing.T) {
	t.Parallel()
	pairs := []struct {
		errno int
		code  string
	}{
		{classify.EPERM, msg.CodeEPERM},
		{classify.ENOENT, msg.CodeENOENT},
		{classify.EIO, msg.CodeEIO},
		{classify.E2BIG, msg.CodeE2BIG},
		{classify.EAGAIN, msg.CodeEAGAIN},
		{classify.EACCES, msg.CodeEACCES},
		{classify.EFAULT, msg.CodeEFAULT},
		{classify.EEXIST, msg.CodeEEXIST},
		{classify.ENOTDIR, msg.CodeENOTDIR},
		{classify.EISDIR, msg.CodeEISDIR},
		{classify.EFBIG, msg.CodeEFBIG},
		{classify.ENOSPC, msg.CodeENOSPC},
		{classify.EROFS, msg.CodeEROFS},
		{classify.ENAMETOOLONG, msg.CodeENAMETOOLONG},
		{classify.EPROTONOSUPPORT, msg.CodeEPROTONOSUPPORT},
		{classify.ECONNRESET, msg.CodeECONNRESET},
		{classify.ECONNREFUSED, msg.CodeECONNREFUSED},
		{classify.ETIMEDOUT, msg.CodeETIMEDOUT},
		{classify.ECANCELED, msg.CodeECANCELED},
	}
	for _, pair := range pairs {
		got, err := classify.Classify(msg.ScopeDestination, msg.PhaseTransfer, pair.errno, "")
		if err != nil {
			t.Fatal(err)
		}
		want, err := msg.NewTransferError(msg.ScopeDestination, msg.PhaseTransfer, pair.code, 0, false, "")
		if err != nil {
			t.Fatal(err)
		}
		if got.Error.Message != want.Message || got.ErrorClass() != pair.code || got.Error.Code != pair.code {
			t.Fatalf("errno %d message %q class %s, constructor %q", pair.errno, got.Error.Message, got.ErrorClass(), want.Message)
		}
	}
}

func TestLinuxErrnoNumbers(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("Linux errno numbers")
	}
	pairs := []struct {
		host  syscall.Errno
		linux int
	}{
		{syscall.EPERM, classify.EPERM},
		{syscall.ENOENT, classify.ENOENT},
		{syscall.EIO, classify.EIO},
		{syscall.E2BIG, classify.E2BIG},
		{syscall.EAGAIN, classify.EAGAIN},
		{syscall.EACCES, classify.EACCES},
		{syscall.EFAULT, classify.EFAULT},
		{syscall.EEXIST, classify.EEXIST},
		{syscall.ENOTDIR, classify.ENOTDIR},
		{syscall.EISDIR, classify.EISDIR},
		{syscall.EFBIG, classify.EFBIG},
		{syscall.ENOSPC, classify.ENOSPC},
		{syscall.EROFS, classify.EROFS},
		{syscall.ENAMETOOLONG, classify.ENAMETOOLONG},
		{syscall.EPROTONOSUPPORT, classify.EPROTONOSUPPORT},
		{syscall.ECONNRESET, classify.ECONNRESET},
		{syscall.ECONNREFUSED, classify.ECONNREFUSED},
		{syscall.ETIMEDOUT, classify.ETIMEDOUT},
		{syscall.ECANCELED, classify.ECANCELED},
	}
	for _, pair := range pairs {
		if int(pair.host) != pair.linux {
			t.Fatalf("errno %d != %d", pair.host, pair.linux)
		}
	}
}

func TestClassificationValidatesOnAResult(t *testing.T) {
	t.Parallel()
	exist, err := classify.FromHTTP(msg.ScopeDestination, msg.PhasePreparation, http.StatusPreconditionFailed, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := msg.NewTransferResult(failedResult(exist.Error, &msg.DstFile{
		Size:          10,
		ChecksumType:  "adler32",
		ChecksumValue: "0a1b2c3d",
	}), nil); err != nil {
		t.Fatal(err)
	}

	missing, err := classify.FromHTTP(msg.ScopeSource, msg.PhaseTransfer, http.StatusNotFound, "")
	if err != nil {
		t.Fatal(err)
	}
	result := failedResult(missing.Error, nil)
	result.SourceURLUsed = "davs://se1.example/atlas/file"
	if _, err := msg.NewTransferResult(result, []string{result.SourceURLUsed}); err != nil {
		t.Fatal(err)
	}

	for _, build := range []func() (classify.Classification, error){
		func() (classify.Classification, error) {
			return classify.TokenExpired(msg.PhasePreparation)
		},
		func() (classify.Classification, error) {
			return classify.Stalled(msg.PhaseTransfer, classify.StallNoProgress)
		},
		func() (classify.Classification, error) {
			return classify.LeaseLost(msg.PhaseTransfer)
		},
	} {
		got, err := build()
		if err != nil {
			t.Fatal(err)
		}
		if got.ErrorClass() == "" {
			t.Fatal("empty error class")
		}
		if _, err := msg.NewTransferResult(failedResult(got.Error, nil), nil); err != nil {
			t.Fatalf("%s: %v", got.ErrorClass(), err)
		}
	}
}

func failedResult(errInfo *msg.TransferError, dst *msg.DstFile) *msg.TransferResult {
	submitted := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	return &msg.TransferResult{
		Version:     msg.Version,
		TransferID:  "transfer-1",
		RequestID:   "abc",
		AgentID:     "rta-1",
		State:       msg.StatusFailed,
		SubmittedAt: submitted,
		StartedAt:   submitted,
		FinishedAt:  submitted,
		Error:       errInfo,
		DstFile:     dst,
		Metadata:    json.RawMessage(`{}`),
	}
}

func gotLabels(classes []classify.Class) []string {
	labels := make([]string, len(classes))
	for i, class := range classes {
		labels[i] = class.Label()
	}
	return labels
}

// searched is the message the table sees: the caller text, or the canonical
// sentence when the caller did not supply one.
func searched(errno int, text string) string {
	if text != "" {
		return text
	}
	switch errno {
	case classify.ENOENT:
		return "No such file or directory"
	case classify.EACCES:
		return "Permission denied"
	case classify.EEXIST:
		return msg.FileExistsMessage
	case classify.EIO:
		return "Input/output error"
	case classify.EAGAIN:
		return "Resource temporarily unavailable"
	default:
		return text
	}
}

type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return true }

// Ensure the timeout type satisfies net.Error so the assertion matches
// what a real dialer returns.
var _ net.Error = timeoutNetError{}
