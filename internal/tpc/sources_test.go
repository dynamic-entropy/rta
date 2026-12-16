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
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

const (
	srcMarker = "src-bearer-9f3a"
	dstMarker = "dst-bearer-9f3a"
)

func TestSingleSourceReportsTheURLAndMode(t *testing.T) {
	body := []byte("hello rta")
	srv := filePair(t, body, body)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.SourceURLUsed != job.Copy.Source || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("report %+v error %v", rep, rep.Error)
	}
}

func TestFirstSource5xxUsesTheSecond(t *testing.T) {
	body := []byte("hello-rta-ok")
	partial := []byte("partial")
	const (
		src1 = "davs://se1.example/atlas/file?try=1#a"
		src2 = "davs://se2.example/atlas/file?try=2#b"
	)
	srv := fakestorage.New(t,
		fakestorage.Copy("/dst/f",
			fakestorage.Store("/dst/f", partial),
			fakestorage.Status(http.StatusInternalServerError, "unavailable"),
			fakestorage.Store("/dst/f", body),
			fakestorage.Created(),
		),
	)
	eng, wire := newEngine(t, quietTimeouts(), srv)
	log, buf := newTestLog()
	job := readyJob(src1, srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{
		{URL: src1, Token: srcMarker + "-1"},
		{URL: src2, Token: srcMarker + "-2"},
	}
	job.Copy.DestinationToken = dstMarker
	job.CreateParent = true
	job.CleanupOnFailure = true
	job.Log = log
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatalf("error %+v", rep.Error)
	}
	if rep.SourceURLUsed != src2 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s", rep.SourceURLUsed, rep.CopyModeUsed)
	}
	if seq := methodSeq(srv.Requests(), fakestorage.MethodMkcol, fakestorage.MethodCopy, http.MethodDelete); strings.Join(seq, " ") != "MKCOL COPY DELETE COPY" {
		t.Fatalf("sequence %s in %s", seq, requestLine(srv.Requests()))
	}
	copies := copyRecords(srv.Requests())
	if len(copies) != 2 || copies[0].Status != http.StatusInternalServerError || copies[1].Status != http.StatusCreated {
		t.Fatalf("copies %+v", copies)
	}
	dumps := copyDumps(wire)
	if len(dumps) != 2 {
		t.Fatalf("dumps %d", len(dumps))
	}
	assertWire(t, dumps[0], []string{
		"Source: https://se1.example/atlas/file?try=1",
		"Authorization: Bearer " + dstMarker,
		"TransferHeaderAuthorization: Bearer " + srcMarker + "-1",
	}, []string{"#a", "Transferheaderauthorization:"})
	assertWire(t, dumps[1], []string{
		"Source: https://se2.example/atlas/file?try=2",
		"Authorization: Bearer " + dstMarker,
		"TransferHeaderAuthorization: Bearer " + srcMarker + "-2",
	}, []string{"#b", srcMarker + "-1"})
	text := buf.String()
	if !strings.Contains(text, "trying the next source") || strings.Contains(text, srcMarker) || strings.Contains(text, dstMarker) {
		t.Fatalf("log %s", text)
	}
}

func TestFirstSourceENOENTTriesTheNext(t *testing.T) {
	body := []byte("present")
	const src1 = "https://se1.example/missing"
	const src2 = "https://se2.example/present"
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f",
			fakestorage.Status(http.StatusNotFound, "missing"),
			fakestorage.Store("/dst/f", body),
			fakestorage.Created(),
		),
	)
	eng, wire := newEngine(t, quietTimeouts(), srv)
	job := readyJob(src1, srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{{URL: src1, Token: "t1"}, {URL: src2, Token: "t2"}}
	job.FallbackPush = true
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.SourceURLUsed != src2 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s error %v", rep.SourceURLUsed, rep.CopyModeUsed, rep.Error)
	}
	copies := copyRecords(srv.Requests())
	if len(copies) != 2 || copies[0].Status != http.StatusNotFound || copies[1].Status != http.StatusCreated {
		t.Fatalf("copies %+v", copies)
	}
	for _, dump := range copyDumps(wire) {
		if strings.Contains(dump, "COPY /") && strings.Contains(dump, "Destination:") {
			t.Fatalf("push was attempted:\n%s", dump)
		}
	}
}

func TestDestinationEACCESDoesNotTryTheNextSource(t *testing.T) {
	body := []byte("denied")
	const src1 = "https://se1.example/a"
	const src2 = "https://se2.example/b"
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusForbidden, "denied")),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(src1, srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{{URL: src1, Token: "t1"}, {URL: src2, Token: "t2"}}
	job.FallbackPush = true
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	assertTransferError(t, rep, msg.ScopeDestination, msg.PhaseTransfer, msg.CodeEACCES, false, "Permission denied")
	if rep.SourceURLUsed != src1 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s", rep.SourceURLUsed, rep.CopyModeUsed)
	}
	if n := countMethod(srv.Requests(), fakestorage.MethodCopy); n != 1 {
		t.Fatalf("COPY count %d in %s", n, requestLine(srv.Requests()))
	}
	if strings.Contains(requestLine(srv.Requests()), src2) {
		t.Fatalf("second source was contacted: %s", requestLine(srv.Requests()))
	}
}

func TestDestinationEEXISTDoesNotTryTheNextSource(t *testing.T) {
	body := []byte("already")
	const src1 = "https://se1.example/a"
	const src2 = "https://se2.example/b"
	srv := fakestorage.New(t, fakestorage.WithFile("/dst/f", body))
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(src1, srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{{URL: src1, Token: "t1"}, {URL: src2, Token: "t2"}}
	job.Copy.Overwrite = false
	job.FallbackPush = true
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	assertTransferError(t, rep, msg.ScopeDestination, msg.PhasePreparation, msg.CodeEEXIST, false, msg.FileExistsMessage)
	if rep.SourceURLUsed != src1 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s", rep.SourceURLUsed, rep.CopyModeUsed)
	}
	if countMethod(srv.Requests(), fakestorage.MethodCopy) != 0 {
		t.Fatalf("requests %s", requestLine(srv.Requests()))
	}
}

func TestSourcesExhaustedReportsTheLastURL(t *testing.T) {
	const src1 = "https://se1.example/a"
	const src2 = "https://se2.example/b"
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f",
			fakestorage.Status(http.StatusInternalServerError, "one"),
			fakestorage.Status(http.StatusServiceUnavailable, "two"),
		),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(src1, srv.URL+"/dst/f", []byte("x"), msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{{URL: src1, Token: "t1"}, {URL: src2, Token: "t2"}}
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	assertTransferError(t, rep, msg.ScopeSource, msg.PhaseTransfer, msg.CodeEIO, true, "Input/output error")
	if rep.Error.HTTPStatus != http.StatusServiceUnavailable {
		t.Fatalf("status %d", rep.Error.HTTPStatus)
	}
	if rep.SourceURLUsed != src2 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s", rep.SourceURLUsed, rep.CopyModeUsed)
	}
	if n := countMethod(srv.Requests(), fakestorage.MethodCopy); n != 2 {
		t.Fatalf("COPY count %d", n)
	}
}

func TestCancelStopsBeforeTheNextSourceOrPush(t *testing.T) {
	started := make(chan struct{}, 1)
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Signal(started), fakestorage.Stall()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob("https://se1.example/a", srv.URL+"/dst/f", []byte("x"), msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{
		{URL: "https://se1.example/a", Token: "t1"},
		{URL: "https://se2.example/b", Token: "t2"},
	}
	job.FallbackPush = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		rep, err := eng.Transfer(ctx, job)
		if rep != nil {
			errCh <- errors.New("report returned after cancel")
			return
		}
		errCh <- err
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("copy did not start")
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("transfer did not stop")
	}
	if n := countMethod(srv.Requests(), fakestorage.MethodCopy); n != 1 {
		t.Fatalf("COPY count %d in %s", n, requestLine(srv.Requests()))
	}
}

func TestAbortedDoesNotFallBack(t *testing.T) {
	const src1 = "https://se1.example/a"
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Aborted("stopped")),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(src1, srv.URL+"/dst/f", []byte("x"), msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{{URL: src1, Token: "t1"}, {URL: "https://se2.example/b", Token: "t2"}}
	job.FallbackPush = true
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	assertTransferError(t, rep, msg.ScopeTransfer, msg.PhaseTransfer, msg.CodeECANCELED, false, "stopped")
	if rep.SourceURLUsed != src1 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s", rep.SourceURLUsed, rep.CopyModeUsed)
	}
	if n := countMethod(srv.Requests(), fakestorage.MethodCopy); n != 1 {
		t.Fatalf("COPY count %d", n)
	}
}

func TestFallbackPushUsesPushAfterARecoverablePullFailure(t *testing.T) {
	body := []byte("pushed")
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusInternalServerError, "pull failed")),
		fakestorage.Copy("/src/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	eng, wire := newEngine(t, quietTimeouts(), srv)
	log, buf := newTestLog()
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Copy.SourceToken = srcMarker
	job.Copy.DestinationToken = dstMarker
	job.FallbackPush = true
	job.Log = log
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.CopyModeUsed != msg.CopyPush || rep.SourceURLUsed != job.Copy.Source {
		t.Fatalf("used %s mode %s error %v", rep.SourceURLUsed, rep.CopyModeUsed, rep.Error)
	}
	dumps := copyDumps(wire)
	if len(dumps) != 2 {
		t.Fatalf("dumps %d", len(dumps))
	}
	assertWire(t, dumps[0], []string{
		"COPY /dst/f HTTP/1.1",
		"Authorization: Bearer " + dstMarker,
		"TransferHeaderAuthorization: Bearer " + srcMarker,
	}, []string{"\r\nDestination:"})
	assertWire(t, dumps[1], []string{
		"COPY /src/f HTTP/1.1",
		"Authorization: Bearer " + srcMarker,
		"TransferHeaderAuthorization: Bearer " + dstMarker,
	}, []string{"\r\nSource:"})
	if text := buf.String(); !strings.Contains(text, "trying push") || strings.Contains(text, srcMarker) || strings.Contains(text, dstMarker) {
		t.Fatalf("log %s", text)
	}
}

func TestFallbackPushSkipsExcludedPullErrors(t *testing.T) {
	cases := []struct {
		name   string
		status int
		code   string
		scope  msg.Scope
	}{
		{name: "eacces", status: http.StatusForbidden, code: msg.CodeEACCES, scope: msg.ScopeDestination},
		{name: "enoent", status: http.StatusNotFound, code: msg.CodeENOENT, scope: msg.ScopeSource},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := fakestorage.New(t,
				fakestorage.WithDir("/dst"),
				fakestorage.Copy("/dst/f", fakestorage.Status(tc.status, "no")),
				fakestorage.Copy("/src/f", fakestorage.Created()),
			)
			eng, _ := newEngine(t, quietTimeouts(), srv)
			job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", []byte("x"), msg.ChecksumNone, "")
			job.FallbackPush = true
			rep, err := eng.Transfer(t.Context(), job)
			if err != nil {
				t.Fatal(err)
			}
			assertTransferError(t, rep, tc.scope, msg.PhaseTransfer, tc.code, false, "")
			if rep.CopyModeUsed != msg.CopyPull {
				t.Fatalf("mode %s", rep.CopyModeUsed)
			}
			copies := copyRecords(srv.Requests())
			if len(copies) != 1 || copies[0].Path != "/dst/f" {
				t.Fatalf("copies %+v", copies)
			}
		})
	}
}

func TestFallbackPushDisabledStaysOnPull(t *testing.T) {
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusInternalServerError, "pull failed")),
		fakestorage.Copy("/src/f", fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", []byte("x"), msg.ChecksumNone, "")
	rep, err := eng.Transfer(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	assertTransferError(t, rep, msg.ScopeTransfer, msg.PhaseTransfer, msg.CodeEIO, true, "")
	if rep.CopyModeUsed != msg.CopyPull || rep.SourceURLUsed != job.Copy.Source {
		t.Fatalf("used %s mode %s", rep.SourceURLUsed, rep.CopyModeUsed)
	}
	copies := copyRecords(srv.Requests())
	if len(copies) != 1 || copies[0].Path != "/dst/f" {
		t.Fatalf("copies %+v", copies)
	}
}

func TestFallbackPushAfterUnsupportedStatus(t *testing.T) {
	body := []byte("other-mode")
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusBadRequest, "no pull")),
		fakestorage.Copy("/src/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.FallbackPush = true
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.CopyModeUsed != msg.CopyPush {
		t.Fatalf("mode %s error %v", rep.CopyModeUsed, rep.Error)
	}
}

func TestPushThenNextSource(t *testing.T) {
	body := []byte("second-source")
	const src2 = "https://se2.example/file"
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f",
			fakestorage.Status(http.StatusInternalServerError, "pull"),
			fakestorage.Store("/dst/f", body),
			fakestorage.Created(),
		),
		fakestorage.Copy("/src/a", fakestorage.Status(http.StatusBadGateway, "push")),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	job := readyJob(srv.URL+"/src/a", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	job.Sources = []msg.Endpoint{
		{URL: srv.URL + "/src/a", Token: "t1"},
		{URL: src2, Token: "t2"},
	}
	job.FallbackPush = true
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil || rep.SourceURLUsed != src2 || rep.CopyModeUsed != msg.CopyPull {
		t.Fatalf("used %s mode %s error %v", rep.SourceURLUsed, rep.CopyModeUsed, rep.Error)
	}
	copies := copyRecords(srv.Requests())
	if len(copies) != 3 || copies[0].Path != "/dst/f" || copies[1].Path != "/src/a" || copies[2].Path != "/dst/f" {
		t.Fatalf("copies %+v", copies)
	}
}

func TestMultiSourceConcurrent(t *testing.T) {
	const (
		workers = 8
		rounds  = 2
	)
	body := []byte("race-multi")
	sum := adlerHex(body)
	srv := fakestorage.New(t,
		fakestorage.WithDir("/dst"),
		fakestorage.WithFile("/src/good", body),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/src/bad",
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.Status(http.StatusInternalServerError, "down")},
		}),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.StoreRequest(body), fakestorage.Created()},
		}),
	)
	eng, _ := newEngine(t, quietTimeouts(), srv)
	bad := srv.URL + "/src/bad"
	good := srv.URL + "/src/good"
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
			job := readyJob(bad, dest, body, msg.ChecksumSource, sum)
			job.Sources = []msg.Endpoint{{URL: bad, Token: "bad-token"}, {URL: good, Token: "good-token"}}
			job.CleanupOnFailure = true
			for range rounds {
				rep, err := eng.Transfer(t.Context(), job)
				if err != nil {
					fail(err)
					return
				}
				if rep.Error != nil || rep.SourceURLUsed != good || rep.CopyModeUsed != msg.CopyPull {
					fail(errors.New("unexpected multi-source result"))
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

func methodSeq(recs []fakestorage.Record, methods ...string) []string {
	want := make(map[string]struct{}, len(methods))
	for _, method := range methods {
		want[method] = struct{}{}
	}
	var out []string
	for _, rec := range recs {
		if _, ok := want[rec.Method]; ok {
			out = append(out, rec.Method)
		}
	}
	return out
}

func copyRecords(recs []fakestorage.Record) []fakestorage.Record {
	var out []fakestorage.Record
	for _, rec := range recs {
		if rec.Method == fakestorage.MethodCopy {
			out = append(out, rec)
		}
	}
	return out
}

func copyDumps(w *wireLog) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []string
	for _, dump := range w.dumps {
		if strings.Contains(dump, "COPY ") {
			out = append(out, dump)
		}
	}
	return out
}
