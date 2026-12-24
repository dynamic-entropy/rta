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

package tpc_test

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // G501: RFC 3230 content digest, not a password hash
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/adler32"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue/memq"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestChecksumModes(t *testing.T) {
	body := []byte("hello rta")
	sum := adlerHex(body)
	cases := []struct {
		name    string
		mode    msg.ChecksumMode
		algo    string
		digests []string
		source  bool
		dest    bool
	}{
		{name: "none", mode: msg.ChecksumNone, digests: []string{"", ""}},
		{name: "source", mode: msg.ChecksumSource, algo: "ADLER32", digests: []string{"adler32", "", ""}, source: true},
		{name: "target", mode: msg.ChecksumTarget, digests: []string{"", "adler32"}, dest: true},
		{name: "both", mode: msg.ChecksumBoth, algo: "adler32", digests: []string{"adler32", "", "adler32"}, source: true, dest: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := filePair(t, body, body)
			eng, _ := newEngine(t, quietTimeouts(), srv)
			job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, tc.mode, sum)
			job.ChecksumAlgo = tc.algo
			rep := mustTransfer(t, eng, job)
			if rep.Error != nil || rep.Outcome == nil || rep.Outcome.Error != nil || rep.DstFile != nil {
				t.Fatalf("report %+v outcome %+v", rep, rep.Outcome)
			}
			assertDigests(t, srv.Requests(), tc.digests)
			assertNoDelete(t, srv.Requests())
			if !tc.source && !tc.dest {
				if rep.Checksum != nil {
					t.Fatalf("checksum %+v", rep.Checksum)
				}
				return
			}
			if rep.Checksum == nil || rep.Checksum.Algo != "adler32" {
				t.Fatalf("checksum %+v", rep.Checksum)
			}
			if tc.source && rep.Checksum.Source != sum {
				t.Fatalf("source %q", rep.Checksum.Source)
			}
			if !tc.source && rep.Checksum.Source != "" {
				t.Fatalf("source %q", rep.Checksum.Source)
			}
			if tc.dest && rep.Checksum.Destination != sum {
				t.Fatalf("destination %q", rep.Checksum.Destination)
			}
			if !tc.dest && rep.Checksum.Destination != "" {
				t.Fatalf("destination %q", rep.Checksum.Destination)
			}
		})
	}
}

func TestChecksumLeadingZeroAndCase(t *testing.T) {
	body := []byte("hello rta")

	t.Run("source", func(t *testing.T) {
		srv := fakestorage.New(t,
			fakestorage.WithObject("/src/f", fakestorage.Object{
				Body:    append([]byte{}, body...),
				Digests: map[string]string{"adler32": "ab"},
			}),
			fakestorage.WithDir("/dst"),
			fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
		)
		eng, _ := newEngine(t, quietTimeouts(), srv)
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumSource, "000000AB")
		rep := mustTransfer(t, eng, job)
		if rep.Error != nil || rep.Checksum == nil || rep.Checksum.Source != "000000ab" {
			t.Fatalf("report error %v checksum %+v", rep.Error, rep.Checksum)
		}
	})

	t.Run("target", func(t *testing.T) {
		srv := filePair(t, nil, []byte{})
		eng, _ := newEngine(t, quietTimeouts(), srv)
		empty := adlerHex(nil)
		trimmed := strings.TrimLeft(empty, "0")
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", []byte{}, msg.ChecksumTarget, strings.ToUpper(trimmed))
		rep := mustTransfer(t, eng, job)
		if rep.Error != nil || rep.Checksum == nil || rep.Checksum.Destination != empty {
			t.Fatalf("report error %v checksum %+v", rep.Error, rep.Checksum)
		}
	})
}

func TestChecksumBase64MD5(t *testing.T) {
	body := []byte("hello rta")
	sum := md5Hex(body)
	srv := filePair(t, body, body)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumSource, strings.ToUpper(sum))
	job.ChecksumAlgo = "md5"
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.Checksum == nil || rep.Checksum.Algo != "md5" || rep.Checksum.Source != sum {
		t.Fatalf("report error %v checksum %+v", rep.Error, rep.Checksum)
	}
	heads := headRecords(srv.Requests())
	if len(heads) == 0 || heads[0].Header.Get("Want-Digest") != "md5" {
		t.Fatalf("requests %s", requestLine(srv.Requests()))
	}
}

func TestChecksumUnsupportedSkips(t *testing.T) {
	const marker = "leak-marker-9f3a"
	body := []byte("hello rta")

	t.Run("missing digest", func(t *testing.T) {
		srv := filePair(t, body, body)
		eng, _ := newEngine(t, quietTimeouts(), srv)
		log, buf := newTestLog()
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumSource, adlerHex(body))
		job.ChecksumAlgo = "sha256"
		job.Copy.SourceToken = marker
		job.Copy.DestinationToken = marker
		job.Log = log
		rep := mustTransfer(t, eng, job)
		if rep.Error != nil || rep.Checksum != nil {
			t.Fatalf("report error %v checksum %+v", rep.Error, rep.Checksum)
		}
		assertSkipped(t, buf, marker)
	})

	t.Run("destination", func(t *testing.T) {
		srv := filePair(t, body, body)
		eng, _ := newEngine(t, quietTimeouts(), srv)
		log, buf := newTestLog()
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumTarget, adlerHex(body))
		job.ChecksumAlgo = "sha256"
		job.Copy.DestinationToken = marker
		job.Log = log
		rep := mustTransfer(t, eng, job)
		if rep.Error != nil || rep.Checksum != nil {
			t.Fatalf("report error %v checksum %+v", rep.Error, rep.Checksum)
		}
		assertSkipped(t, buf, marker)
	})

	t.Run("ENOTSUP", func(t *testing.T) {
		srv := fakestorage.New(t,
			fakestorage.Route(fakestorage.Scenario{
				Method: http.MethodHead,
				Path:   "/src/f",
				Steps:  []fakestorage.Step{fakestorage.Status(http.StatusNotImplemented, "no digest")},
			}),
			fakestorage.WithDir("/dst"),
			fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
		)
		eng, _ := newEngine(t, quietTimeouts(), srv)
		log, buf := newTestLog()
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumBoth, adlerHex(body))
		job.Copy.SourceToken = marker
		job.Copy.DestinationToken = marker
		job.Log = log
		rep := mustTransfer(t, eng, job)
		if rep.Error != nil {
			t.Fatalf("report %+v", rep.Error)
		}
		// The source check was skipped, so only the destination digest is kept.
		if rep.Checksum == nil || rep.Checksum.Source != "" || rep.Checksum.Destination != adlerHex(body) {
			t.Fatalf("checksum %+v", rep.Checksum)
		}
		assertSkipped(t, buf, marker)
		if !strings.Contains(buf.String(), "ENOTSUP") {
			t.Fatalf("log %s", buf.String())
		}
	})
}

func TestChecksumMismatchScope(t *testing.T) {
	body := []byte("hello rta")
	sum := adlerHex(body)
	const marker = "leak-marker-9f3a"

	t.Run("source", func(t *testing.T) {
		srv := fakestorage.New(t,
			fakestorage.WithFile("/src/f", body),
			fakestorage.WithFile("/dst/f", body),
		)
		eng, _ := newEngine(t, quietTimeouts(), srv)
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumSource, "00000000")
		job.Copy.Overwrite = true
		job.CleanupOnFailure = true
		job.Copy.SourceToken = marker
		rep, err := eng.Transfer(t.Context(), job)
		if err != nil {
			t.Fatal(err)
		}
		assertTransferError(t, rep, msg.ScopeSource, msg.PhasePreparation, msg.CodeEIO, false, "checksum do not match")
		if rep.Outcome != nil {
			t.Fatal("copy ran")
		}
		if strings.Contains(rep.Error.Message, marker) {
			t.Fatalf("message contains token: %s", rep.Error.Message)
		}
		assertNoDelete(t, srv.Requests())
		if countMethod(srv.Requests(), fakestorage.MethodCopy) != 0 {
			t.Fatalf("requests %s", requestLine(srv.Requests()))
		}
	})

	t.Run("destination", func(t *testing.T) {
		alt := []byte("hello rtA")
		if len(alt) != len(body) {
			t.Fatal("length")
		}
		srv := filePair(t, body, alt)
		eng, _ := newEngine(t, quietTimeouts(), srv)
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumTarget, sum)
		job.CleanupOnFailure = true
		rep, err := eng.Transfer(t.Context(), job)
		if err != nil {
			t.Fatal(err)
		}
		assertTransferError(t, rep, msg.ScopeDestination, msg.PhaseFinalization, msg.CodeEIO, false, "checksum do not match")
		if rep.Outcome == nil || rep.Outcome.Error != nil {
			t.Fatalf("outcome %+v", rep.Outcome)
		}
		if countMethod(srv.Requests(), http.MethodDelete) != 1 {
			t.Fatalf("requests %s", requestLine(srv.Requests()))
		}
	})

	t.Run("end to end", func(t *testing.T) {
		srv := filePair(t, []byte("aaaa"), []byte("bbbb"))
		eng, _ := newEngine(t, quietTimeouts(), srv)
		job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", []byte("aaaa"), msg.ChecksumBoth, "")
		job.CleanupOnFailure = true
		rep, err := eng.Transfer(t.Context(), job)
		if err != nil {
			t.Fatal(err)
		}
		assertTransferError(t, rep, msg.ScopeDestination, msg.PhaseFinalization, msg.CodeEIO, false, "Source and destination")
		if !strings.Contains(rep.Error.Message, "checksum do not match") {
			t.Fatalf("message %q", rep.Error.Message)
		}
		if countMethod(srv.Requests(), http.MethodDelete) != 1 {
			t.Fatalf("requests %s", requestLine(srv.Requests()))
		}
	})
}

func TestEEXISTCarriesDstFile(t *testing.T) {
	body := []byte("already there")
	sum := adlerHex(body)
	srv := fakestorage.New(t, fakestorage.WithFile("/dst/f", body))
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Copy.Overwrite = false
	job.CleanupOnFailure = true
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	want := "DESTINATION [17] " + msg.FileExistsMessage
	assertTransferError(t, rep, msg.ScopeDestination, msg.PhasePreparation, msg.CodeEEXIST, false, "")
	if rep.Error.Message != want {
		t.Fatalf("message %q", rep.Error.Message)
	}
	if rep.DstFile == nil || rep.DstFile.Size != int64(len(body)) || rep.DstFile.ChecksumType != "adler32" || rep.DstFile.ChecksumValue != sum {
		t.Fatalf("dst_file %+v", rep.DstFile)
	}
	if countMethod(srv.Requests(), fakestorage.MethodCopy) != 0 || countMethod(srv.Requests(), http.MethodDelete) != 0 {
		t.Fatalf("requests %s", requestLine(srv.Requests()))
	}
}

func TestCleanupPolicy(t *testing.T) {
	body := []byte("hello-rta")
	sum := adlerHex(body)
	alt := []byte("hello-rtA")
	cases := []struct {
		name         string
		setup        func(t *testing.T) (*fakestorage.Server, tpc.Job)
		wantDelete   bool
		deleteStatus int
		scope        msg.Scope
		phase        msg.Phase
		code         string
		recover      bool
		text         string
		exact        string
	}{
		{
			name: "eexist skipped",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := fakestorage.New(t, fakestorage.WithFile("/dst/f", body))
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
				job.Copy.Overwrite = false
				job.CleanupOnFailure = true
				return srv, job
			},
			scope: msg.ScopeDestination, phase: msg.PhasePreparation, code: msg.CodeEEXIST,
			exact: "DESTINATION [17] " + msg.FileExistsMessage,
		},
		{
			name: "cleanup disabled skipped",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := fakestorage.New(t,
					fakestorage.WithDir("/dst"),
					fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Status(http.StatusInternalServerError, "copy failed")),
				)
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
				job.CleanupOnFailure = false
				return srv, job
			},
			scope: msg.ScopeTransfer, phase: msg.PhaseTransfer, code: msg.CodeEIO, recover: true,
		},
		{
			name: "copy failure cleaned up",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := fakestorage.New(t,
					fakestorage.WithDir("/dst"),
					fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Status(http.StatusInternalServerError, "copy failed")),
				)
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
				job.CleanupOnFailure = true
				return srv, job
			},
			wantDelete: true, deleteStatus: http.StatusNoContent,
			scope: msg.ScopeTransfer, phase: msg.PhaseTransfer, code: msg.CodeEIO, recover: true,
		},
		{
			name: "size mismatch cleaned up",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := filePair(t, body, []byte("short"))
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
				job.CleanupOnFailure = true
				return srv, job
			},
			wantDelete: true, deleteStatus: http.StatusNoContent,
			scope: msg.ScopeDestination, phase: msg.PhaseFinalization, code: msg.CodeEIO, recover: true,
			text: "Source and destination file size mismatch",
		},
		{
			name: "checksum mismatch cleaned up",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := filePair(t, body, alt)
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumTarget, sum)
				job.CleanupOnFailure = true
				return srv, job
			},
			wantDelete: true, deleteStatus: http.StatusNoContent,
			scope: msg.ScopeDestination, phase: msg.PhaseFinalization, code: msg.CodeEIO,
			text: "checksum do not match",
		},
		{
			name: "cleanup delete 404 is success",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := fakestorage.New(t,
					fakestorage.WithDir("/dst"),
					fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusInternalServerError, "copy failed")),
				)
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
				job.CleanupOnFailure = true
				return srv, job
			},
			wantDelete: true, deleteStatus: http.StatusNotFound,
			scope: msg.ScopeTransfer, phase: msg.PhaseTransfer, code: msg.CodeEIO, recover: true,
		},
		{
			name: "strict copy failure skips cleanup",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := fakestorage.New(t, fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusInternalServerError, "copy failed")))
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumBoth, "00000000")
				job.StrictCopy = true
				job.Copy.Overwrite = false
				job.CleanupOnFailure = true
				job.CreateParent = true
				return srv, job
			},
			scope: msg.ScopeTransfer, phase: msg.PhaseTransfer, code: msg.CodeEIO, recover: true,
		},
		{
			name: "source mismatch does not delete destination",
			setup: func(t *testing.T) (*fakestorage.Server, tpc.Job) {
				t.Helper()
				srv := fakestorage.New(t,
					fakestorage.WithFile("/src/f", body),
					fakestorage.WithFile("/dst/f", body),
				)
				job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumSource, "00000000")
				job.Copy.Overwrite = true
				job.CleanupOnFailure = true
				return srv, job
			},
			scope: msg.ScopeSource, phase: msg.PhasePreparation, code: msg.CodeEIO,
			text: "checksum do not match",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, job := tc.setup(t)
			eng, _ := newEngine(t, quietTimeouts(), srv)
			rep, err := eng.Transfer(t.Context(), job)
			if err != nil {
				t.Fatal(err)
			}
			assertTransferError(t, rep, tc.scope, tc.phase, tc.code, tc.recover, tc.text)
			if tc.exact != "" && rep.Error.Message != tc.exact {
				t.Fatalf("message %q", rep.Error.Message)
			}
			recs := srv.Requests()
			got := countMethod(recs, http.MethodDelete)
			if tc.wantDelete {
				if got != 1 {
					t.Fatalf("DELETE count %d in %s", got, requestLine(recs))
				}
				rec, ok := findMethod(recs, http.MethodDelete)
				if !ok || rec.Status != tc.deleteStatus {
					t.Fatalf("DELETE status %+v", rec)
				}
			} else if got != 0 {
				t.Fatalf("DELETE count %d in %s", got, requestLine(recs))
			}
			if tc.name == "eexist skipped" {
				if rep.DstFile == nil || rep.DstFile.Size != int64(len(body)) || rep.DstFile.ChecksumValue != sum {
					t.Fatalf("dst_file %+v", rep.DstFile)
				}
			}
			if tc.name == "strict copy failure skips cleanup" && len(recs) != 1 {
				t.Fatalf("strict copy requests %s", requestLine(recs))
			}
		})
	}
}

func TestStrictCopySkipsPreparation(t *testing.T) {
	body := []byte("hello rta")
	srv := fakestorage.New(t,
		fakestorage.WithFile("/dst/f", []byte("other-file")),
		fakestorage.Copy("/dst/f", fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumBoth, "00000000")
	job.StrictCopy = true
	job.Copy.Overwrite = false
	job.CreateParent = true
	job.CleanupOnFailure = true
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.DstFile != nil || rep.Checksum != nil {
		t.Fatalf("report %+v", rep)
	}
	recs := srv.Requests()
	if len(recs) != 1 || recs[0].Method != fakestorage.MethodCopy {
		t.Fatalf("requests %s", requestLine(recs))
	}
}

func TestCreateParentOnlyWhenMissing(t *testing.T) {
	body := []byte("hello rta")
	srv := fakestorage.New(t,
		fakestorage.WithDir("/a"),
		fakestorage.Copy("/a/b/file", fakestorage.Store("/a/b/file", body), fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/a/b/file", body, msg.ChecksumNone, "")
	job.CreateParent = true
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatal(rep.Error)
	}
	var mkcol []string
	for _, rec := range srv.Requests() {
		if rec.Method == fakestorage.MethodMkcol {
			mkcol = append(mkcol, rec.Path)
		}
	}
	if len(mkcol) != 1 || mkcol[0] != "/a/b" {
		t.Fatalf("MKCOL %v requests %s", mkcol, requestLine(srv.Requests()))
	}
}

func TestFinalizeCreditsVerifiedSizeWhenMarkersStopShort(t *testing.T) {
	body := bytes.Repeat([]byte("a"), 10_000)
	srv := fakestorage.New(t,
		fakestorage.WithFile("/src/f", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f",
			fakestorage.Store("/dst/f", body),
			fakestorage.Accepted(),
			fakestorage.Markers(0, fakestorage.Marker{Bytes: 9_800, Remote: "tcp:192.0.2.10:443"}),
			fakestorage.Success(),
		),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.Outcome == nil {
		t.Fatalf("report %+v", rep)
	}
	if rep.Outcome.Bytes != int64(len(body)) {
		t.Fatalf("outcome bytes %d, want verified size %d", rep.Outcome.Bytes, len(body))
	}
}

func TestOverwriteDeletesWithoutMKCOL(t *testing.T) {
	body := []byte("hello rta")
	srv := fakestorage.New(t,
		fakestorage.WithFile("/dst/f", []byte("old-contents")),
		fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Copy.Overwrite = true
	job.CreateParent = true
	job.CleanupOnFailure = true
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatal(rep.Error)
	}
	recs := srv.Requests()
	if countMethod(recs, http.MethodDelete) != 1 || countMethod(recs, fakestorage.MethodMkcol) != 0 {
		t.Fatalf("requests %s", requestLine(recs))
	}
}

func TestExistenceFallsBackToPropfind(t *testing.T) {
	const size = "4"
	srv := fakestorage.New(t,
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/dst/f",
			Steps: []fakestorage.Step{
				fakestorage.Status(http.StatusMethodNotAllowed, ""),
				fakestorage.Header("Content-Length", size),
				fakestorage.Status(http.StatusOK, ""),
			},
		}),
		fakestorage.Copy("/dst/f", fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", []byte("abcd"), msg.ChecksumNone, "")
	job.Copy.Overwrite = false
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatal(rep.Error)
	}
	var methods []string
	for _, rec := range srv.Requests() {
		methods = append(methods, rec.Method)
	}
	want := []string{http.MethodHead, fakestorage.MethodPropfind, fakestorage.MethodCopy, http.MethodHead}
	if strings.Join(methods, " ") != strings.Join(want, " ") {
		t.Fatalf("methods %v", methods)
	}
}

func TestPushChecksDestination(t *testing.T) {
	body := []byte("hello rta")
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/src/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Copy.Mode = msg.CopyPush
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatal(rep.Error)
	}
	recs := srv.Requests()
	if len(recs) != 3 || recs[1].Method != fakestorage.MethodCopy || recs[1].Path != "/src/f" {
		t.Fatalf("requests %s", requestLine(recs))
	}
	if recs[1].Header.Get("Authorization") != "Bearer source-token" {
		t.Fatalf("push authorization %q", recs[1].Header.Get("Authorization"))
	}
	if recs[0].Header.Get("Authorization") != "Bearer dest-token" || recs[2].Path != "/dst/f" {
		t.Fatalf("destination checks %s", requestLine(recs))
	}
}

func TestTokenRefreshBeforeFinalization(t *testing.T) {
	body := []byte("hello rta")
	now := time.Unix(1_700_000_000, 0)
	oldTok := testJWT(now.Add(10*time.Second).Unix(), "old-sig")
	newTok := testJWT(now.Add(2*time.Hour).Unix(), "new-sig")
	var calls int
	q := memq.New(memq.Options{})
	t.Cleanup(func() { _ = q.Close() })
	q.SetTokenHandler(func(_ context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
		calls++
		if req.Role != msg.RoleDestination || req.MinValidSeconds != 300 {
			t.Errorf("refresh role %s min %d", req.Role, req.MinValidSeconds)
		}
		return msg.NewTokenReply(newTok, now.Add(2*time.Hour).Unix())
	})
	client, err := token.New(q, token.Settings{
		Margin:  300 * time.Second,
		Timeout: time.Second,
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := filePair(t, body, body)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Copy.DestinationToken = msg.Secret(oldTok)
	job.Tokens = client
	job.Destination = token.Subject{
		VO: "atlas", TransferID: "job1",
		RequestID: "11111111-1111-4111-8111-111111111111",
		RSEID:     "22222222-2222-4222-8222-222222222222",
		Role:      msg.RoleDestination,
	}
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatal(rep.Error)
	}
	if calls != 1 {
		t.Fatalf("refreshes %d", calls)
	}
	recs := srv.Requests()
	if len(recs) != 3 {
		t.Fatalf("requests %s", requestLine(recs))
	}
	if !strings.Contains(recs[0].Header.Get("Authorization"), "old-sig") || !strings.Contains(recs[1].Header.Get("Authorization"), "old-sig") {
		t.Fatalf("early tokens changed: %s %s", recs[0].Header.Get("Authorization"), recs[1].Header.Get("Authorization"))
	}
	final := recs[2].Header.Get("Authorization")
	if !strings.Contains(final, "new-sig") || strings.Contains(final, "old-sig") {
		t.Fatalf("final authorization %q", final)
	}
}

func TestTokenRefreshFailureSkipsCleanup(t *testing.T) {
	body := []byte("hello rta")
	now := time.Unix(1_700_000_000, 0)
	oldTok := testJWT(now.Add(10*time.Second).Unix(), "old-sig")
	q := memq.New(memq.Options{})
	t.Cleanup(func() { _ = q.Close() })
	q.SetTokenHandler(func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error) {
		return msg.NewTokenReplyError("EXPIRED", "no token")
	})
	client, err := token.New(q, token.Settings{
		Margin:  300 * time.Second,
		Timeout: time.Second,
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := filePair(t, body, body)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Copy.DestinationToken = msg.Secret(oldTok)
	job.CleanupOnFailure = true
	job.Tokens = client
	job.Destination = token.Subject{
		VO: "atlas", TransferID: "job1",
		RequestID: "11111111-1111-4111-8111-111111111111",
		RSEID:     "22222222-2222-4222-8222-222222222222",
		Role:      msg.RoleDestination,
	}
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	assertTransferError(t, rep, msg.ScopeTransfer, msg.PhaseFinalization, msg.CodeTokenExpired, true, "token was too short")
	assertNoDelete(t, srv.Requests())
	if rep.Outcome == nil || rep.Outcome.Error != nil {
		t.Fatalf("outcome %+v", rep.Outcome)
	}
}

func TestTransferConcurrent(t *testing.T) {
	const (
		workers = 16
		rounds  = 2
	)
	body := []byte("race-body")
	sum := adlerHex(body)
	srv := fakestorage.New(t,
		fakestorage.WithFile("/src", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.StoreRequest(body), fakestorage.Created()},
		}),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if first == nil {
			first = err
		}
	}
	wg.Add(workers)
	for id := range workers {
		go func() {
			defer wg.Done()
			dest := srv.URL + "/dst/" + strconv.Itoa(id)
			for range rounds {
				job := readyJob(srv.URL+"/src", dest, body, msg.ChecksumBoth, sum)
				job.Copy.Overwrite = true
				job.CleanupOnFailure = true
				rep, err := eng.Transfer(t.Context(), job)
				if err != nil {
					fail(err)
					return
				}
				if rep.Error != nil {
					fail(errors.New(rep.Error.Message))
					return
				}
			}
		}()
	}
	wg.Wait()
	if first != nil {
		t.Fatal(first)
	}
}

func TestTransferRejectsBadInput(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("", fakestorage.Created()))
	eng, _ := newEngine(t, quietTimeouts(), srv)
	var nilEng *tpc.Engine
	if _, err := nilEng.Transfer(t.Context(), tpc.Job{}); err == nil {
		t.Fatal("nil engine")
	}
	if _, err := eng.Transfer(nil, tpc.Job{}); err == nil { //nolint:staticcheck // nil context is the case under test
		t.Fatal("nil context")
	}
	job := readyJob(srv.URL+"/src", srv.URL+"/dst", []byte("x"), "sometimes", "")
	if _, err := eng.Transfer(t.Context(), job); err == nil {
		t.Fatal("bad checksum mode")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if rep, err := eng.Transfer(ctx, readyJob(srv.URL+"/src", srv.URL+"/dst", []byte("x"), msg.ChecksumNone, "")); !errors.Is(err, context.Canceled) || rep != nil {
		t.Fatalf("rep %v err %v", rep, err)
	}
	if len(srv.Requests()) != 0 {
		t.Fatalf("requests %s", requestLine(srv.Requests()))
	}
}

func filePair(t *testing.T, srcBody, dstBody []byte) *fakestorage.Server {
	t.Helper()
	const dst = "/dst/f"
	opts := []fakestorage.Option{
		fakestorage.WithDir("/dst"),
		fakestorage.Copy(dst, fakestorage.Store(dst, dstBody), fakestorage.Created()),
	}
	if srcBody != nil {
		opts = append(opts, fakestorage.WithFile("/src/f", srcBody))
	}
	return fakestorage.New(t, opts...)
}

func readyJob(source, dest string, body []byte, mode msg.ChecksumMode, sum string) tpc.Job {
	return tpc.Job{
		Copy: tpc.Request{
			Mode:             msg.CopyPull,
			Source:           source,
			Destination:      dest,
			SourceToken:      "source-token",
			DestinationToken: "dest-token",
			Overwrite:        true,
			ChecksumMode:     mode,
			Size:             int64(len(body)),
		},
		ChecksumAlgo:     "adler32",
		ExpectedChecksum: sum,
		CleanupOnFailure: true,
	}
}

func mustTransfer(t *testing.T, eng *tpc.Engine, job tpc.Job) *tpc.Report {
	t.Helper()
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatalf("transfer: %v", err)
	}
	if rep == nil {
		t.Fatal("nil report")
	}
	return rep
}

func assertTransferError(t *testing.T, rep *tpc.Report, scope msg.Scope, phase msg.Phase, code string, recoverable bool, text string) {
	t.Helper()
	if rep == nil || rep.Error == nil {
		t.Fatal("missing transfer error")
	}
	err := rep.Error
	if err.Scope != scope || err.Phase != phase || err.Code != code || err.Recoverable != recoverable {
		t.Fatalf("error %+v", err)
	}
	if text != "" && !strings.Contains(err.Message, text) {
		t.Fatalf("message %q", err.Message)
	}
}

func assertDigests(t *testing.T, recs []fakestorage.Record, want []string) {
	t.Helper()
	heads := headRecords(recs)
	if len(heads) != len(want) {
		t.Fatalf("HEAD count %d want %d in %s", len(heads), len(want), requestLine(recs))
	}
	for i, digest := range want {
		got := heads[i].Header.Get("Want-Digest")
		if digest == "" {
			if got != "" {
				t.Fatalf("HEAD %d Want-Digest %q", i, got)
			}
			continue
		}
		if got != digest {
			t.Fatalf("HEAD %d Want-Digest %q want %q", i, got, digest)
		}
	}
}

func assertNoDelete(t *testing.T, recs []fakestorage.Record) {
	t.Helper()
	if n := countMethod(recs, http.MethodDelete); n != 0 {
		t.Fatalf("DELETE count %d in %s", n, requestLine(recs))
	}
}

func assertSkipped(t *testing.T, buf *bytes.Buffer, secret string) {
	t.Helper()
	text := buf.String()
	if !strings.Contains(text, "skipping checksum") {
		t.Fatalf("log %s", text)
	}
	if secret != "" && strings.Contains(text, secret) {
		t.Fatalf("log contains token: %s", text)
	}
}

func headRecords(recs []fakestorage.Record) []fakestorage.Record {
	var out []fakestorage.Record
	for _, rec := range recs {
		if rec.Method == http.MethodHead {
			out = append(out, rec)
		}
	}
	return out
}

func countMethod(recs []fakestorage.Record, method string) int {
	n := 0
	for _, rec := range recs {
		if rec.Method == method {
			n++
		}
	}
	return n
}

func findMethod(recs []fakestorage.Record, method string) (fakestorage.Record, bool) {
	for _, rec := range recs {
		if rec.Method == method {
			return rec, true
		}
	}
	return fakestorage.Record{}, false
}

func requestLine(recs []fakestorage.Record) string {
	var b strings.Builder
	for i, rec := range recs {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(rec.Method)
		b.WriteByte(' ')
		b.WriteString(rec.Path)
	}
	return b.String()
}

func newTestLog() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})), &buf
}

func adlerHex(body []byte) string {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], adler32.Checksum(body))
	return hex.EncodeToString(raw[:])
}

func md5Hex(body []byte) string {
	sum := md5.Sum(body) //nolint:gosec // G401: RFC 3230 content digest, not a password hash
	return hex.EncodeToString(sum[:])
}

func testJWT(exp int64, sig string) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`))
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"exp":` + strconv.FormatInt(exp, 10) + `}`))
	return header + "." + payload + "." + sig
}
