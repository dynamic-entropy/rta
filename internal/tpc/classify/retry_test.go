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
	"maps"
	"testing"

	"github.com/dynamic-entropy/rta/internal/tpc/classify"
)

// FTS retryTransfer needles and errno switches, transcribed from
// src/url-copy/heuristics.cpp. The match is a case-sensitive substring.
// Order is: retry needles, ETIMEDOUT, ECANCELED, non-retry needles,
// then the scope switch. Any other category uses the TRANSFER switch.
// Anything left is recoverable.

var ftsRetryNeedles = []string{
	"performance marker",
	"Name or service not known",
	"Connection timed out",
	"end-of-file was reached",
	"end of file occurred",
	"SRM_INTERNAL_ERROR",
	"was forcefully killed",
	"operation timeout",
}

var ftsNoRetryNeedles = []string{
	"proxy expired",
	"with an error 550 File not found",
	"File exists and overwrite",
	"No such file or directory",
	"SRM_INVALID_PATH",
	"The certificate has expired",
	"The available CRL has expired",
	"SRM Authentication failed",
	"SRM_DUPLICATION_ERROR",
	"SRM_AUTHENTICATION_FAILURE",
	"SRM_NO_FREE_SPACE",
	"digest too big for rsa key",
	"Can not determine address of local host",
	"Permission denied",
	"System error in write into HDFS",
	"File exists",
	"checksum do not match",
	"CHECKSUM MISMATCH",
	"The source file is not ONLINE",
}

func TestRetryTransferTable(t *testing.T) {
	t.Parallel()
	if len(ftsRetryNeedles) != 8 || len(ftsNoRetryNeedles) != 19 {
		t.Fatalf("needle counts %d and %d", len(ftsRetryNeedles), len(ftsNoRetryNeedles))
	}

	t.Run("retry needles", func(t *testing.T) {
		t.Parallel()
		for _, needle := range ftsRetryNeedles {
			t.Run(needle, func(t *testing.T) {
				t.Parallel()
				// EPERM on SOURCE is terminal unless the message says retry.
				for _, message := range []string{needle, "pre " + needle + " post"} {
					if !classify.Retry(classify.EPERM, "SOURCE", message) {
						t.Fatalf("Retry(EPERM, SOURCE, %q) = false", message)
					}
				}
				if classify.Retry(classify.EPERM, "SOURCE", "no such phrase") {
					t.Fatal("control message was retried")
				}
			})
		}
	})

	t.Run("non-retry needles", func(t *testing.T) {
		t.Parallel()
		for _, needle := range ftsNoRetryNeedles {
			t.Run(needle, func(t *testing.T) {
				t.Parallel()
				// errno 0 is not in any switch, so only the needle can refuse the retry.
				for _, message := range []string{needle, "pre " + needle + " post"} {
					if classify.Retry(0, "SOURCE", message) {
						t.Fatalf("Retry(0, SOURCE, %q) = true", message)
					}
				}
			})
		}
	})

	t.Run("needles are case sensitive", func(t *testing.T) {
		t.Parallel()
		if !classify.Retry(0, "SOURCE", "Permission Denied") {
			t.Fatal("capitalised Permission Denied was treated as the needle")
		}
		if classify.Retry(classify.EPERM, "SOURCE", "PERFORMANCE MARKER") {
			t.Fatal("capitalised performance marker forced a retry")
		}
	})

	t.Run("precedence", func(t *testing.T) {
		t.Parallel()
		// A retry needle wins over a non-retry needle, over ETIMEDOUT's
		// neighbours, and over cancellation.
		if !classify.Retry(classify.EPERM, "SOURCE", "Permission denied after performance marker") {
			t.Fatal("retry needle lost to Permission denied")
		}
		if !classify.Retry(classify.ECANCELED, "TRANSFER", "performance marker") {
			t.Fatal("retry needle lost to ECANCELED")
		}
		if !classify.Retry(classify.ETIMEDOUT, "SOURCE", "Permission denied") {
			t.Fatal("ETIMEDOUT lost to Permission denied")
		}
		if !classify.Retry(classify.ETIMEDOUT, "DESTINATION", "") {
			t.Fatal("bare ETIMEDOUT was not retried")
		}
		if classify.Retry(classify.ECANCELED, "SOURCE", "Permission denied") {
			t.Fatal("ECANCELED was retried")
		}
		if classify.Retry(classify.ECANCELED, "TRANSFER", "") {
			t.Fatal("bare ECANCELED was retried")
		}
		if !classify.Retry(0, "SOURCE", "") {
			t.Fatal("empty message and errno 0 was not retried")
		}
	})

	source := map[int]string{
		classify.ENOENT:          "ENOENT",
		classify.EPERM:           "EPERM",
		classify.EACCES:          "EACCES",
		classify.EISDIR:          "EISDIR",
		classify.ENAMETOOLONG:    "ENAMETOOLONG",
		classify.E2BIG:           "E2BIG",
		classify.ENOTDIR:         "ENOTDIR",
		classify.EPROTONOSUPPORT: "EPROTONOSUPPORT",
	}
	destination := map[int]string{
		classify.EPERM:           "EPERM",
		classify.EACCES:          "EACCES",
		classify.EISDIR:          "EISDIR",
		classify.E2BIG:           "E2BIG",
		classify.EROFS:           "EROFS",
		classify.EFAULT:          "EFAULT",
		classify.ENAMETOOLONG:    "ENAMETOOLONG",
		classify.EPROTONOSUPPORT: "EPROTONOSUPPORT",
		classify.EEXIST:          "EEXIST",
	}
	transfer := map[int]string{
		classify.ENOSPC:          "ENOSPC",
		classify.EPERM:           "EPERM",
		classify.EACCES:          "EACCES",
		classify.EEXIST:          "EEXIST",
		classify.EFBIG:           "EFBIG",
		classify.EROFS:           "EROFS",
		classify.ENAMETOOLONG:    "ENAMETOOLONG",
		classify.EPROTONOSUPPORT: "EPROTONOSUPPORT",
	}
	if len(source) != 8 || len(destination) != 9 || len(transfer) != 8 {
		t.Fatalf("errno switch sizes %d %d %d", len(source), len(destination), len(transfer))
	}

	// Errnos that appear in at least one switch, plus controls that appear in none.
	catalog := map[int]string{
		classify.EIO:          "EIO",
		classify.ECONNRESET:   "ECONNRESET",
		classify.ECONNREFUSED: "ECONNREFUSED",
		classify.EAGAIN:       "EAGAIN",
		0:                     "0",
		999:                   "999",
	}
	maps.Copy(catalog, source)
	maps.Copy(catalog, destination)
	maps.Copy(catalog, transfer)

	scopes := []struct {
		name string
		set  map[int]string
	}{
		{name: "SOURCE", set: source},
		{name: "DESTINATION", set: destination},
		{name: "TRANSFER", set: transfer},
		// FTS's else branch is the TRANSFER switch, including the AGENT scope.
		{name: "GENERAL_FAILURE", set: transfer},
		{name: "", set: transfer},
		{name: "source", set: transfer},
	}

	t.Run("scope errno", func(t *testing.T) {
		t.Parallel()
		for _, scope := range scopes {
			for errno, name := range catalog {
				_, terminal := scope.set[errno]
				want := !terminal
				got := classify.Retry(errno, scope.name, "x")
				if got != want {
					t.Errorf("Retry(%s, %q, x) = %v, want %v", name, scope.name, got, want)
				}
			}
		}
	})
}
