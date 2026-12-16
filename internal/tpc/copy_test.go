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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestCopySyncAndStreamSuccess(t *testing.T) {
	const remote = "tcp:[2001:db8::1]:8443"
	srv := fakestorage.New(t,
		fakestorage.Copy("/sync", fakestorage.Created()),
		fakestorage.Copy("/empty", fakestorage.NoContent()),
		fakestorage.Copy("/stream",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: time.Unix(100, 0), Bytes: 10, Remote: remote},
				fakestorage.Marker{Time: time.Unix(101, 0), Bytes: 25, Remote: remote},
			),
			fakestorage.Success(),
		),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)

	syncOut := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/sync"))
	if syncOut.Error != nil || syncOut.Bytes != 0 || syncOut.IP != "" || syncOut.ThroughputBps != 0 {
		t.Fatalf("201 outcome %+v", syncOut)
	}
	empty := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/empty"))
	if empty.Error != nil || empty.Bytes != 0 || empty.IP != "" {
		t.Fatalf("204 outcome %+v", empty)
	}

	var events []perfmarker.Progress
	req := baseReq(msg.CopyPull, "davs://src.example/f", srv.URL+"/stream")
	req.Size = 999
	req.OnProgress = func(p perfmarker.Progress) {
		events = append(events, p)
	}
	out := mustCopy(t.Context(), t, eng, req)
	if out.Error != nil {
		t.Fatalf("stream error %+v", out.Error)
	}
	if out.Bytes != 25 || out.IP != msg.ObservedV6 || out.ThroughputBps <= 0 {
		t.Fatalf("stream outcome %+v", out)
	}
	if len(events) != 2 || events[0].Bytes != 10 || events[1].Bytes != 25 {
		t.Fatalf("progress %+v", events)
	}
	got := srv.Requests()
	if len(got) != 3 || got[2].Header.Get("Source") != "https://src.example/f" {
		t.Fatalf("requests %+v", got)
	}
}

func TestCopyHeadersPullAndPush(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Route(fakestorage.Scenario{
		Method: fakestorage.MethodCopy,
		Loop:   true,
		Steps:  []fakestorage.Step{fakestorage.Created()},
	}))
	eng, wire := newEngine(t, quietTimeouts(), srv)

	pull := baseReq(msg.CopyPull, "davs://source.example/a", srv.URL+"/dst")
	pull.Streams = 4
	pull.ChecksumMode = msg.ChecksumSource
	pull.SciTag = 2753
	pull.Overwrite = true
	if out := mustCopy(t.Context(), t, eng, pull); out.Error != nil {
		t.Fatal(out.Error)
	}
	assertWire(t, wire.last(), []string{
		"COPY /dst HTTP/1.1",
		"Source: https://source.example/a",
		"Credential: none",
		"X-No-Delegate: true",
		"Authorization: Bearer dest-token",
		"TransferHeaderAuthorization: Bearer source-token",
		"X-Number-Of-Streams: 4",
		"Overwrite: T",
		"RequireChecksumVerification: true",
		"SciTag: 2753",
	}, []string{
		"\r\nDestination:",
		"Transferheaderauthorization:",
		"Requirechecksumverification:",
		"Scitag:",
	})

	push := baseReq(msg.CopyPush, srv.URL+"/src", "davs://dest.example/b")
	push.Streams = 2
	push.ChecksumMode = msg.ChecksumTarget
	push.SciTag = 9
	push.Overwrite = false
	if out := mustCopy(t.Context(), t, eng, push); out.Error != nil {
		t.Fatal(out.Error)
	}
	assertWire(t, wire.last(), []string{
		"COPY /src HTTP/1.1",
		"Destination: https://dest.example/b",
		"Credential: none",
		"X-No-Delegate: true",
		"Authorization: Bearer source-token",
		"TransferHeaderAuthorization: Bearer dest-token",
		"X-Number-Of-Streams: 2",
		"Overwrite: F",
		"RequireChecksumVerification: true",
		"SciTag: 9",
	}, []string{
		"\r\nSource:",
		"Transferheaderauthorization:",
		"Requirechecksumverification:",
		"Scitag:",
	})

	rec := srv.Requests()
	if len(rec) != 2 {
		t.Fatalf("requests %d", len(rec))
	}
	if rec[0].Header.Get("Source") != "https://source.example/a" || rec[0].Header.Get("Credential") != "none" || rec[0].Header.Get("X-No-Delegate") != "true" {
		t.Fatalf("pull record %+v", rec[0].Header)
	}
	if rec[0].Header.Get("Authorization") != "Bearer dest-token" || rec[0].Header.Get("Transferheaderauthorization") != "Bearer source-token" {
		t.Fatalf("pull bearer %+v", rec[0].Header)
	}
	if rec[1].Header.Get("Destination") != "https://dest.example/b" || rec[1].Header.Get("Overwrite") != "F" {
		t.Fatalf("push record %+v", rec[1].Header)
	}
	if rec[1].Header.Get("Authorization") != "Bearer source-token" || rec[1].Header.Get("Transferheaderauthorization") != "Bearer dest-token" {
		t.Fatalf("push bearer %+v", rec[1].Header)
	}
}

func TestCopyStreamHeaderAndChecksumRule(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Route(fakestorage.Scenario{
		Method: fakestorage.MethodCopy,
		Loop:   true,
		Steps:  []fakestorage.Step{fakestorage.Created()},
	}))
	eng, wire := newEngine(t, quietTimeouts(), srv)

	one := baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst")
	one.Streams = 1
	one.SciTag = 0
	mustCopy(t.Context(), t, eng, one)
	if strings.Contains(wire.last(), "X-Number-Of-Streams:") || strings.Contains(wire.last(), "SciTag:") {
		t.Fatalf("default streams or scitag leaked:\n%s", wire.last())
	}

	forced := one
	forced.SendStreams = true
	mustCopy(t.Context(), t, eng, forced)
	if !strings.Contains(wire.last(), "X-Number-Of-Streams: 1\r\n") {
		t.Fatalf("forced stream count missing:\n%s", wire.last())
	}

	cases := []struct {
		mode msg.CopyMode
		sum  msg.ChecksumMode
		want string
	}{
		{msg.CopyPull, msg.ChecksumNone, "false"},
		{msg.CopyPull, msg.ChecksumSource, "true"},
		{msg.CopyPull, msg.ChecksumTarget, "false"},
		{msg.CopyPull, msg.ChecksumBoth, "false"},
		{msg.CopyPush, msg.ChecksumNone, "false"},
		{msg.CopyPush, msg.ChecksumSource, "false"},
		{msg.CopyPush, msg.ChecksumTarget, "true"},
		{msg.CopyPush, msg.ChecksumBoth, "false"},
	}
	for _, tc := range cases {
		req := baseReq(tc.mode, "https://src.example/f", "https://dest.example/f")
		if tc.mode == msg.CopyPull {
			req.Destination = srv.URL + "/dst"
		} else {
			req.Source = srv.URL + "/dst"
		}
		req.ChecksumMode = tc.sum
		mustCopy(t.Context(), t, eng, req)
		line := "RequireChecksumVerification: " + tc.want + "\r\n"
		if !strings.Contains(wire.last(), line) {
			t.Fatalf("%s %s: dump missing %q:\n%s", tc.mode, tc.sum, line, wire.last())
		}
	}
}

func TestCopyCanonicalActiveURL(t *testing.T) {
	doer := &captureDoer{}
	eng, err := tpc.New(doer, quietTimeouts())
	if err != nil {
		t.Fatal(err)
	}
	req := baseReq(msg.CopyPull, "davs://src.example/a", "dav://dest.example/b")
	out := mustCopy(t.Context(), t, eng, req)
	if out.Error != nil {
		t.Fatal(out.Error)
	}
	if len(doer.dumps) != 1 {
		t.Fatalf("dumps %d", len(doer.dumps))
	}
	assertWire(t, doer.dumps[0], []string{
		"COPY /b HTTP/1.1",
		"Host: dest.example",
		"Source: https://src.example/a",
	}, nil)
	if doer.reqs[0].URL.Scheme != "http" || doer.reqs[0].URL.Host != "dest.example" {
		t.Fatalf("active url %s", doer.reqs[0].URL)
	}

	push := baseReq(msg.CopyPush, "dav://src.example/s", "davs://dest.example/d")
	mustCopy(t.Context(), t, eng, push)
	assertWire(t, doer.dumps[1], []string{
		"COPY /s HTTP/1.1",
		"Destination: https://dest.example/d",
	}, nil)
	if doer.reqs[1].URL.String() != "http://src.example/s" {
		t.Fatalf("push url %s", doer.reqs[1].URL)
	}
}

func TestCopyTerminalFailureAndAborted(t *testing.T) {
	srv := fakestorage.New(t,
		fakestorage.Copy("/fail",
			fakestorage.Accepted(),
			fakestorage.Markers(0, fakestorage.Marker{Bytes: 8, Remote: "tcp:192.0.2.1:1"}),
			fakestorage.Failure("disk full"),
		),
		fakestorage.Copy("/sum", fakestorage.Failure("checksum do not match")),
		fakestorage.Copy("/abort", fakestorage.Aborted("Transfer took too long.")),
		fakestorage.Copy("/dpm-ok",
			fakestorage.Accepted(),
			fakestorage.Markers(0, fakestorage.Marker{Bytes: 4, Remote: "tcp:192.0.2.1:9"}),
			fakestorage.DPMSuccess(),
		),
		fakestorage.Copy("/dpm-bad", fakestorage.DPMFailed("tape offline")),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)

	fail := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/fail"))
	assertClass(t, fail, msg.CodeEIO, true, "disk full")
	if fail.Bytes != 8 || fail.IP != msg.ObservedV4 {
		t.Fatalf("partial %+v", fail)
	}

	sum := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/sum"))
	assertClass(t, sum, msg.CodeEIO, false, "checksum do not match")

	aborted := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/abort"))
	assertClass(t, aborted, msg.CodeECANCELED, false, "Transfer took too long.")
	if aborted.Error.HTTPStatus != 0 {
		t.Fatalf("abort status %d", aborted.Error.HTTPStatus)
	}

	dpm := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dpm-ok"))
	if dpm.Error != nil || dpm.Bytes != 4 || dpm.IP != msg.ObservedV4 {
		t.Fatalf("dpm success %+v", dpm)
	}
	dpmBad := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dpm-bad"))
	assertClass(t, dpmBad, msg.CodeEIO, true, "tape offline")
}

func TestCopyStall(t *testing.T) {
	t.Run("marker idle", func(t *testing.T) {
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Accepted(),
			fakestorage.Delay(3*time.Second),
			fakestorage.Success(),
		))
		eng, _ := newEngine(t, timeouts(30*time.Second, 400*time.Millisecond, 30*time.Second, 0), srv)
		out := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst"))
		assertClass(t, out, msg.CodeStalled, true, "marker_idle")
		if out.Bytes != 0 {
			t.Fatalf("bytes %d", out.Bytes)
		}
	})

	t.Run("marker idle after progress", func(t *testing.T) {
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Accepted(),
			fakestorage.Markers(0, fakestorage.Marker{Bytes: 10, Remote: "tcp:192.0.2.2:1"}),
			fakestorage.Delay(3*time.Second),
			fakestorage.Success(),
		))
		eng, _ := newEngine(t, timeouts(30*time.Second, 400*time.Millisecond, 30*time.Second, 0), srv)
		out := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst"))
		assertClass(t, out, msg.CodeStalled, true, "marker_idle")
		if out.Bytes != 10 || out.IP != msg.ObservedV4 {
			t.Fatalf("partial %+v", out)
		}
	})

	t.Run("no progress", func(t *testing.T) {
		blocks := make([]fakestorage.Marker, 12)
		for i := range blocks {
			blocks[i] = fakestorage.Marker{Bytes: 10, Remote: "tcp:192.0.2.3:1"}
		}
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Accepted(),
			fakestorage.Markers(100*time.Millisecond, blocks...),
			fakestorage.Success(),
		))
		eng, _ := newEngine(t, timeouts(30*time.Second, 8*time.Second, 400*time.Millisecond, 0), srv)
		out := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst"))
		assertClass(t, out, msg.CodeStalled, true, "no_progress")
		if out.Bytes != 10 {
			t.Fatalf("bytes %d", out.Bytes)
		}
	})

	t.Run("moving bytes are not a stall", func(t *testing.T) {
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Accepted(),
			fakestorage.Markers(200*time.Millisecond,
				fakestorage.Marker{Bytes: 1, Remote: "tcp:192.0.2.4:1"},
				fakestorage.Marker{Bytes: 2, Remote: "tcp:192.0.2.4:1"},
				fakestorage.Marker{Bytes: 3, Remote: "tcp:192.0.2.4:1"},
				fakestorage.Marker{Bytes: 4, Remote: "tcp:192.0.2.4:1"},
				fakestorage.Marker{Bytes: 5, Remote: "tcp:192.0.2.4:1"},
				fakestorage.Marker{Bytes: 6, Remote: "tcp:192.0.2.4:1"},
			),
			fakestorage.Success(),
		))
		// The gaps stay under no_progress, and the whole stream is
		// longer than no_progress, so a byte count that is moving
		// must not be classified as a stall.
		eng, _ := newEngine(t, timeouts(30*time.Second, 8*time.Second, 500*time.Millisecond, 0), srv)
		out := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst"))
		if out.Error != nil || out.Bytes != 6 {
			t.Fatalf("outcome %+v err %+v", out, out.Error)
		}
	})
}

func TestCopyOverallTimeout(t *testing.T) {
	t.Run("size formula", func(t *testing.T) {
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Delay(400*time.Millisecond),
			fakestorage.Created(),
		))
		// Base alone would be 200ms. One mebibyte adds a second.
		eng, _ := newEngine(t, timeouts(200*time.Millisecond, 30*time.Second, 30*time.Second, 1), srv)
		req := baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst")
		req.Size = 1 << 20
		out := mustCopy(t.Context(), t, eng, req)
		if out.Error != nil {
			t.Fatalf("formula deadline fired early: %+v", out.Error)
		}
	})

	t.Run("base without size", func(t *testing.T) {
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Stall(),
			fakestorage.Created(),
		))
		eng, _ := newEngine(t, timeouts(300*time.Millisecond, 30*time.Second, 30*time.Second, 0), srv)
		req := baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst")
		req.Size = 8 << 20
		out := mustCopy(t.Context(), t, eng, req)
		assertClass(t, out, msg.CodeETIMEDOUT, true, "Connection timed out")
		waitClosed(t, srv)
	})

	t.Run("job timeout overrides the formula", func(t *testing.T) {
		srv := fakestorage.New(t, fakestorage.Copy("/dst",
			fakestorage.Stall(),
			fakestorage.Created(),
		))
		eng, _ := newEngine(t, timeouts(30*time.Second, 30*time.Second, 30*time.Second, 2), srv)
		req := baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst")
		req.Size = 64 << 20
		req.Timeout = 300 * time.Millisecond
		out := mustCopy(t.Context(), t, eng, req)
		assertClass(t, out, msg.CodeETIMEDOUT, true, "Connection timed out")
		waitClosed(t, srv)
	})
}

func TestCopyRedirectToDataServer(t *testing.T) {
	data := fakestorage.New(t, fakestorage.TLS(), fakestorage.Copy("/data", fakestorage.Created()))
	door := fakestorage.New(t, fakestorage.TLS(), fakestorage.Copy("/file", fakestorage.Redirect(data.URL+"/data")))
	eng, wire := newEngine(t, quietTimeouts(), door, data)

	req := baseReq(msg.CopyPull, "davs://source.example/a", door.URL+"/file")
	req.Streams = 3
	req.SciTag = 2753
	req.ChecksumMode = msg.ChecksumSource
	req.Overwrite = true
	out := mustCopy(t.Context(), t, eng, req)
	if out.Error != nil {
		t.Fatalf("redirected copy: %+v", out.Error)
	}
	if len(wire.dumps) != 2 {
		t.Fatalf("hops %d", len(wire.dumps))
	}
	for i, dump := range wire.dumps {
		assertWire(t, dump, []string{
			"Credential: none",
			"X-No-Delegate: true",
			"Authorization: Bearer dest-token",
			"TransferHeaderAuthorization: Bearer source-token",
			"Source: https://source.example/a",
			"X-Number-Of-Streams: 3",
			"Overwrite: T",
			"RequireChecksumVerification: true",
			"SciTag: 2753",
		}, []string{"Transferheaderauthorization:", "Scitag:"})
		if i == 1 && !strings.Contains(dump, "COPY /data HTTP/1.1") {
			t.Fatalf("data server request:\n%s", dump)
		}
	}
	if len(door.Requests()) != 1 || len(data.Requests()) != 1 {
		t.Fatalf("door %d data %d", len(door.Requests()), len(data.Requests()))
	}
	got := data.Requests()[0]
	if got.Header.Get("Authorization") != "Bearer dest-token" || got.Header.Get("Transferheaderauthorization") != "Bearer source-token" {
		t.Fatalf("data server dropped a bearer: %+v", got.Header)
	}
	if got.Header.Get("Source") != "https://source.example/a" || got.Header.Get("Credential") != "none" {
		t.Fatalf("data server headers %+v", got.Header)
	}
}

func TestCopyCancelClosesConnection(t *testing.T) {
	ready := make(chan struct{}, 1)
	srv := fakestorage.New(t, fakestorage.Copy("/dst",
		fakestorage.Accepted(),
		fakestorage.Signal(ready),
		fakestorage.Stall(),
	))
	eng, _ := newEngine(t, quietTimeouts(), srv)
	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() {
		_, err := eng.Copy(ctx, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/dst"))
		errCh <- err
	}()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not accept the COPY")
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("copy err %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not return")
	}
	rec := waitClosed(t, srv)
	if !rec.Closed || rec.Method != fakestorage.MethodCopy {
		t.Fatalf("closed record %+v", rec)
	}
}

func TestCopyHTTPAndTransportErrors(t *testing.T) {
	srv := fakestorage.New(t,
		fakestorage.Copy("/missing", fakestorage.Status(http.StatusNotFound, "gone\n")),
		fakestorage.Copy("/exists", fakestorage.Status(http.StatusPreconditionFailed, "")),
		fakestorage.Copy("/parent", fakestorage.Status(http.StatusConflict, "")),
		fakestorage.Copy("/down", fakestorage.Status(http.StatusInternalServerError, "backend down\n")),
		fakestorage.Copy("/full", fakestorage.Status(http.StatusInsufficientStorage, "")),
		fakestorage.Copy("/denied", fakestorage.Status(http.StatusForbidden, "")),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	cases := []struct {
		path        string
		code        string
		recoverable bool
		text        string
		status      int
	}{
		{path: "/missing", code: msg.CodeENOENT, recoverable: true, text: "gone", status: http.StatusNotFound},
		{path: "/exists", code: msg.CodeEEXIST, recoverable: false, text: msg.FileExistsMessage, status: http.StatusPreconditionFailed},
		// An empty 409 body is classified from the canonical ENOENT
		// sentence, and that sentence is one of FTS's do-not-retry
		// needles, so the failure is not recoverable.
		{path: "/parent", code: msg.CodeENOENT, recoverable: false, text: "parent collection is missing", status: http.StatusConflict},
		{path: "/down", code: msg.CodeEIO, recoverable: true, text: "backend down", status: http.StatusInternalServerError},
		{path: "/full", code: msg.CodeENOSPC, recoverable: false, text: "No space left on device", status: http.StatusInsufficientStorage},
		{path: "/denied", code: msg.CodeEACCES, recoverable: false, text: "Permission denied", status: http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			out := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+tc.path))
			assertClass(t, out, tc.code, tc.recoverable, tc.text)
			if out.Error.HTTPStatus != tc.status {
				t.Fatalf("status %d", out.Error.HTTPStatus)
			}
		})
	}

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	refused := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", "http://"+addr+"/dst"))
	assertClass(t, refused, msg.CodeECONNREFUSED, true, "Connection refused")
}

func TestCopyRejectsBadInput(t *testing.T) {
	doer := &captureDoer{}
	eng, err := tpc.New(doer, quietTimeouts())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := eng.Copy(ctx, baseReq(msg.CopyPull, "https://src.example/f", "https://dest.example/f")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx: %v", err)
	}
	if len(doer.dumps) != 0 {
		t.Fatal("canceled copy sent a request")
	}

	bad := []tpc.Request{
		{Mode: "stream", Source: "https://s/f", Destination: "https://d/f", SourceToken: "s", DestinationToken: "d"},
		baseReq(msg.CopyPull, "ftp://src.example/f", "https://dest.example/f"),
		func() tpc.Request {
			r := baseReq(msg.CopyPull, "https://src.example/f", "https://dest.example/f")
			r.SciTag = -1
			return r
		}(),
		func() tpc.Request {
			r := baseReq(msg.CopyPull, "https://src.example/f", "https://dest.example/f")
			r.Streams = 17
			return r
		}(),
		func() tpc.Request {
			r := baseReq(msg.CopyPull, "https://src.example/f", "https://dest.example/f")
			r.SourceToken = ""
			return r
		}(),
	}
	for _, req := range bad {
		if _, err := eng.Copy(t.Context(), req); err == nil {
			t.Fatalf("accepted %+v", req.Mode)
		}
	}
	if len(doer.dumps) != 0 {
		t.Fatalf("bad input sent %d requests", len(doer.dumps))
	}
	if _, err := tpc.New(doer, timeouts(time.Second, 0, time.Second, 0)); err == nil {
		t.Fatal("accepted a zero stall timeout")
	}
}

func quietTimeouts() config.Timeouts {
	return timeouts(30*time.Second, 30*time.Second, 30*time.Second, 2)
}

func timeouts(base, idle, progress time.Duration, perMiB int) config.Timeouts {
	return config.Timeouts{
		Base:       config.Duration(base),
		SecPerMiB:  perMiB,
		MarkerIdle: config.Duration(idle),
		NoProgress: config.Duration(progress),
	}
}

func baseReq(mode msg.CopyMode, source, dest string) tpc.Request {
	return tpc.Request{
		Mode:             mode,
		Source:           source,
		Destination:      dest,
		SourceToken:      "source-token",
		DestinationToken: "dest-token",
		Overwrite:        true,
		ChecksumMode:     msg.ChecksumBoth,
		Streams:          1,
	}
}

func mustCopy(ctx context.Context, t *testing.T, eng *tpc.Engine, req tpc.Request) *tpc.Outcome {
	t.Helper()
	out, err := awaitCopy(ctx, t, eng, req)
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	if out == nil {
		t.Fatal("nil outcome")
	}
	return out
}

func awaitCopy(ctx context.Context, t *testing.T, eng *tpc.Engine, req tpc.Request) (*tpc.Outcome, error) {
	t.Helper()
	type result struct {
		out *tpc.Outcome
		err error
	}
	ch := make(chan result, 1)
	go func() {
		out, err := eng.Copy(ctx, req)
		ch <- result{out, err}
	}()
	select {
	case res := <-ch:
		return res.out, res.err
	case <-time.After(8 * time.Second):
		t.Fatal("copy did not return")
		return nil, errors.New("copy did not return")
	}
}

func assertClass(t *testing.T, out *tpc.Outcome, code string, recoverable bool, text string) {
	t.Helper()
	if out == nil || out.Error == nil {
		t.Fatal("missing transfer error")
	}
	err := out.Error
	if err.Code != code || err.Recoverable != recoverable || err.Scope != msg.ScopeTransfer || err.Phase != msg.PhaseTransfer {
		t.Fatalf("class %+v", err)
	}
	if text != "" && !strings.Contains(err.Message, text) {
		t.Fatalf("message %q", err.Message)
	}
}

func assertWire(t *testing.T, dump string, want, reject []string) {
	t.Helper()
	for _, line := range want {
		if !strings.Contains(dump, line) {
			t.Fatalf("dump missing %q:\n%s", line, dump)
		}
	}
	for _, line := range reject {
		if strings.Contains(dump, line) {
			t.Fatalf("dump contains %q:\n%s", line, dump)
		}
	}
}

func waitClosed(t *testing.T, srv *fakestorage.Server) fakestorage.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rec, err := srv.WaitClosed(ctx)
	if err != nil {
		t.Fatalf("wait closed: %v", err)
	}
	return rec
}

type wireLog struct {
	mu    sync.Mutex
	dumps []string
	base  http.RoundTripper
}

func (w *wireLog) Do(r *http.Request) (*http.Response, error) {
	return w.RoundTrip(r)
}

func (w *wireLog) RoundTrip(r *http.Request) (*http.Response, error) {
	dump, err := httputil.DumpRequestOut(r, false)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	w.dumps = append(w.dumps, string(dump))
	w.mu.Unlock()
	return w.base.RoundTrip(r)
}

func (w *wireLog) last() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.dumps) == 0 {
		return ""
	}
	return w.dumps[len(w.dumps)-1]
}

func newEngine(t *testing.T, cfg config.Timeouts, servers ...*fakestorage.Server) (*tpc.Engine, *wireLog) {
	t.Helper()
	pool := x509.NewCertPool()
	for _, srv := range servers {
		if cert := srv.Certificate(); cert != nil {
			pool.AddCert(cert)
		}
	}
	base := &http.Transport{
		ForceAttemptHTTP2: false,
		TLSNextProto:      map[string]func(string, *tls.Conn) http.RoundTripper{},
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		},
	}
	wire := &wireLog{base: base}
	t.Cleanup(base.CloseIdleConnections)
	eng, err := tpc.New(wire, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return eng, wire
}

type captureDoer struct {
	mu    sync.Mutex
	reqs  []*http.Request
	dumps []string
}

func (d *captureDoer) Do(r *http.Request) (*http.Response, error) {
	dump, err := httputil.DumpRequestOut(r, false)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.reqs = append(d.reqs, r.Clone(r.Context()))
	d.dumps = append(d.dumps, string(dump))
	d.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusCreated,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    r,
	}, nil
}
