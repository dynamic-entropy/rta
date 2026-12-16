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

package fakestorage_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestSyncCreated(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("", fakestorage.Created()))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/dst", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if len(body) != 0 {
		t.Fatalf("body %q", body)
	}
	if got := srv.Requests(); len(got) != 1 || got[0].Method != fakestorage.MethodCopy || got[0].Path != "/dst" || got[0].Status != http.StatusCreated || got[0].Closed {
		t.Fatalf("requests %+v", got)
	}
}

func TestNoContent(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("", fakestorage.NoContent()))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/dst", nil, nil)
	if resp.StatusCode != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
}

func TestXRootDMarkerStream(t *testing.T) {
	const remote = "tcp:129.93.3.4:1234"
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{
			Time:   time.Unix(1360578938, 0),
			Bytes:  49397760,
			Remote: remote,
		},
		fakestorage.Success(),
	))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/dst", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if !bytes.Equal(body, golden(t, "xrootd.stream")) {
		t.Fatalf("body:\n%s", body)
	}
	assertGolden(t, body, "xrootd.json")
}

func TestEOSAndDPMMarkerStreams(t *testing.T) {
	block := fakestorage.Marker{
		Time:   time.Unix(1537788010, 0),
		Bytes:  238745,
		Remote: "tcp:129.93.3.4:1234,tcp:[2600:900:6:1301:268a:7ff:fef6:a590]:2345",
	}
	eos := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		block,
		fakestorage.Success(),
	))
	resp, body := do(t, eos.Client, fakestorage.MethodCopy, eos.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, golden(t, "eos.stream")) {
		t.Fatalf("eos status %d body:\n%s", resp.StatusCode, body)
	}
	assertGolden(t, body, "eos.json")

	dpm := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		block,
		fakestorage.DPMSuccess(),
	))
	resp, body = do(t, dpm.Client, fakestorage.MethodCopy, dpm.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, golden(t, "dpm.stream")) {
		t.Fatalf("dpm status %d body:\n%s", resp.StatusCode, body)
	}
	assertGolden(t, body, "dpm.json")
}

func TestStormMarkerStream(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{
			Time:   time.Unix(1609459201, 0),
			Bytes:  900,
			Remote: "tcp:[fc00:0:0:0:0:0:0:2]:8443",
			Extra:  []string{"Connection: tcp:[fc00:0:0:0:0:0:0:2]:8443:[fc00:0:0:0:0:0:0:1]:12345"},
		},
		fakestorage.Success(),
	))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, golden(t, "storm.stream")) {
		t.Fatalf("status %d body:\n%s", resp.StatusCode, body)
	}
	assertGolden(t, body, "storm.json")
}

func TestDCacheLines(t *testing.T) {
	raw := golden(t, "dcache.stream")
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{Lines: keyLines(t, raw)},
		fakestorage.Success(),
	))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, raw) {
		t.Fatalf("status %d body:\n%s", resp.StatusCode, body)
	}
	assertGolden(t, body, "dcache.json")
}

func TestLinesReplaceGeneratedFields(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{
			Bytes: 999,
			Lines: []string{
				"Timestamp: 9",
				"Stripe Index: 0",
				"Stripe Bytes Transferred: 4",
				"Total Stripe Count: 1",
				"RemoteConnections: tcp:127.0.0.1:9",
			},
		},
		fakestorage.Success(),
	))
	_, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	out := parseStream(t, body)
	if out.outcome.Bytes != 4 || out.outcome.IP != perfmarker.IPv4 {
		t.Fatalf("outcome %+v", out.outcome)
	}
	if strings.Contains(string(body), "999") {
		t.Fatalf("generated bytes leaked into %s", body)
	}
}

func TestIndentAndCRLF(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{
			Time:   time.Unix(5, 0),
			Bytes:  1,
			Remote: "tcp:127.0.0.1:9",
			Indent: "    ",
			CRLF:   true,
		},
		fakestorage.Success(),
	))
	_, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	text := string(body)
	if !strings.Contains(text, "Perf Marker\r\n    Timestamp: 5\r\n") || !strings.Contains(text, "\r\nEnd\r\n") {
		t.Fatalf("body %q", text)
	}
	out := parseStream(t, body)
	if out.outcome.Status != perfmarker.StatusSuccess || out.outcome.Bytes != 1 || len(out.events) != 1 {
		t.Fatalf("outcome %+v events %+v", out.outcome, out.events)
	}
}

func TestMultiStripeSum(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{Time: time.Unix(1, 0), Index: 0, Bytes: 10, Count: 2},
		fakestorage.Marker{Time: time.Unix(2, 0), Index: 1, Bytes: 7, Count: 2},
		fakestorage.Success(),
	))
	_, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	out := parseStream(t, body)
	if len(out.events) != 2 || out.events[0].Bytes != 10 || out.events[1].Bytes != 17 || out.outcome.Bytes != 17 {
		t.Fatalf("outcome %+v events %+v", out.outcome, out.events)
	}
}

func TestMarkerIntervals(t *testing.T) {
	const gap = 80 * time.Millisecond
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Markers(gap,
			fakestorage.Marker{Time: time.Unix(1, 0), Bytes: 1, Remote: "tcp:127.0.0.1:9"},
			fakestorage.Marker{Time: time.Unix(2, 0), Bytes: 2, Remote: "tcp:127.0.0.1:9"},
		),
		fakestorage.Success(),
	))
	req, err := http.NewRequestWithContext(t.Context(), fakestorage.MethodCopy, srv.URL+"/f", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBody(t, resp.Body)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var times []time.Time
	out, err := perfmarker.Parse(resp.Body, func(perfmarker.Progress) {
		times = append(times, time.Now())
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Bytes != 2 || len(times) != 2 {
		t.Fatalf("outcome %+v times %d", out, len(times))
	}
	if times[1].Sub(times[0]) < gap {
		t.Fatalf("marker gap %s, want at least %s", times[1].Sub(times[0]), gap)
	}
}

func TestSlowAccepted(t *testing.T) {
	const wait = 150 * time.Millisecond
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Delay(wait),
		fakestorage.Accepted(),
		fakestorage.Success(),
	))
	start := time.Now()
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	elapsed := time.Since(start)
	if resp.StatusCode != http.StatusAccepted || string(body) != "success: Created\n" {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
	if elapsed < wait {
		t.Fatalf("headers in %s, want at least %s", elapsed, wait)
	}
}

func TestFailureAndAbortedLines(t *testing.T) {
	fail := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Failure("Network connection unexpectedly closed."),
	))
	resp, body := do(t, fail.Client, fakestorage.MethodCopy, fail.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, golden(t, "xrootd-failure.stream")) {
		t.Fatalf("failure status %d body %q", resp.StatusCode, body)
	}
	assertGolden(t, body, "xrootd-failure.json")

	abort := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Aborted("Transfer took too long."),
	))
	resp, body = do(t, abort.Client, fakestorage.MethodCopy, abort.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, golden(t, "xrootd-aborted.stream")) {
		t.Fatalf("aborted status %d body %q", resp.StatusCode, body)
	}
	assertGolden(t, body, "xrootd-aborted.json")

	dpm := fakestorage.New(t, fakestorage.Copy("", fakestorage.DPMFailed("disk full")))
	_, body = do(t, dpm.Client, fakestorage.MethodCopy, dpm.URL+"/f", nil, nil)
	if string(body) != "Failed: disk full\n" {
		t.Fatalf("body %q", body)
	}
	out := parseStream(t, body)
	if out.outcome.Status != perfmarker.StatusFailure || out.outcome.Message != "disk full" {
		t.Fatalf("outcome %+v", out.outcome)
	}
}

func TestFailureKeepsMarkerBytes(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Marker{Time: time.Unix(10, 0), Bytes: 5, Remote: "tcp:10.0.0.1:9"},
		fakestorage.Failure("disk full"),
	))
	_, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	out := parseStream(t, body)
	if out.outcome.Status != perfmarker.StatusFailure || out.outcome.Message != "disk full" || out.outcome.Bytes != 5 {
		t.Fatalf("outcome %+v", out.outcome)
	}
	if out.outcome.IP != perfmarker.IPv4 {
		t.Fatalf("ip %q", out.outcome.IP)
	}
}

func TestRedirectChain(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Redirect("/b"),
		fakestorage.Redirect("/c"),
		fakestorage.Created(),
	))
	var paths []string
	url := srv.URL + "/a"
	for range 3 {
		resp, _ := do(t, srv.Client, fakestorage.MethodCopy, url, nil, nil)
		paths = append(paths, resp.Path)
		if resp.StatusCode == http.StatusTemporaryRedirect {
			loc, err := resp.Location()
			if err != nil {
				t.Fatal(err)
			}
			if loc.Host == "" || loc.Scheme != "http" {
				t.Fatalf("location %s", loc)
			}
			url = loc.String()
			continue
		}
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
	if strings.Join(paths, ",") != "/a,/b,/c" {
		t.Fatalf("paths %v", paths)
	}
	got := srv.Requests()
	if len(got) != 3 || got[2].Status != http.StatusCreated {
		t.Fatalf("requests %+v", got)
	}
}

func TestExactPathBeatsFallback(t *testing.T) {
	srv := fakestorage.New(t,
		fakestorage.Copy("/exact", fakestorage.Status(http.StatusConflict, "")),
		fakestorage.Copy("", fakestorage.Created()),
	)
	resp, _ := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/exact", nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("exact %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/other", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("fallback %d", resp.StatusCode)
	}
}

func TestConflictAndPrecondition(t *testing.T) {
	srv := fakestorage.New(t,
		fakestorage.Copy("/missing-parent", fakestorage.Status(http.StatusConflict, "parent missing\n")),
		fakestorage.Copy("/exists", fakestorage.Status(http.StatusPreconditionFailed, "")),
	)
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/missing-parent", nil, nil)
	if resp.StatusCode != http.StatusConflict || string(body) != "parent missing\n" {
		t.Fatalf("conflict %d %q", resp.StatusCode, body)
	}
	resp, body = do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/exists", nil, nil)
	if resp.StatusCode != http.StatusPreconditionFailed || len(body) != 0 {
		t.Fatalf("precondition %d %q", resp.StatusCode, body)
	}
}

func TestHeaderAndRecordedCopyHeaders(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Header("X-Rta-Test", "yes"),
		fakestorage.Created(),
	))
	hdr := http.Header{}
	hdr.Set("Authorization", "Bearer dest-token")
	// Go canonicalises a header with no hyphens, so the interior
	// capitals in TransferHeaderAuthorization do not survive Header.Set.
	hdr.Set("Transferheaderauthorization", "Bearer src-token")
	hdr.Set("Source", "https://src.example/f")
	hdr.Set("Credential", "none")
	hdr.Set("Overwrite", "T")
	resp, _ := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/dst?x=1", nil, hdr)
	if resp.StatusCode != http.StatusCreated || resp.Header.Get("X-Rta-Test") != "yes" {
		t.Fatalf("status %d header %q", resp.StatusCode, resp.Header.Get("X-Rta-Test"))
	}
	got := srv.Requests()
	if len(got) != 1 {
		t.Fatalf("requests %d", len(got))
	}
	rec := got[0]
	if rec.RawQuery != "x=1" || rec.Header.Get("Authorization") != "Bearer dest-token" {
		t.Fatalf("record %+v", rec)
	}
	if rec.Header.Get("Source") != "https://src.example/f" || rec.Header.Get("Credential") != "none" || rec.Header.Get("Overwrite") != "T" {
		t.Fatalf("tpc headers %+v", rec.Header)
	}
	if rec.Header.Get("Transferheaderauthorization") != "Bearer src-token" {
		t.Fatalf("passive token %q", rec.Header.Get("Transferheaderauthorization"))
	}
}

func TestClientCloseDuringCopy(t *testing.T) {
	ready := make(chan struct{}, 1)
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Signal(ready),
		fakestorage.Stall(),
	))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, fakestorage.MethodCopy, srv.URL+"/dst", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer closeBody(t, resp.Body)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("stall was not reached")
	}
	cancel()
	_, _ = io.Copy(io.Discard, resp.Body)
	wait, wcancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer wcancel()
	rec, err := srv.WaitClosed(wait)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Closed || rec.Method != fakestorage.MethodCopy || rec.Path != "/dst" || rec.Status != http.StatusAccepted {
		t.Fatalf("closed record %+v", rec)
	}
}

func TestCloseBeforeHeadersAndCursorAdvances(t *testing.T) {
	ready := make(chan struct{}, 1)
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Signal(ready),
		fakestorage.Stall(),
		fakestorage.Created(),
	))
	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() {
		req, err := http.NewRequestWithContext(ctx, fakestorage.MethodCopy, srv.URL+"/dst", nil)
		if err != nil {
			errc <- err
			return
		}
		resp, err := srv.Client.Do(req)
		if resp != nil {
			if cerr := resp.Body.Close(); cerr != nil && err == nil {
				err = cerr
			}
		}
		errc <- err
	}()
	select {
	case <-ready:
	case err := <-errc:
		t.Fatalf("request ended early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("scenario did not reach the stall")
	}
	cancel()
	if err := <-errc; err == nil {
		t.Fatal("expected cancel")
	}
	wait, wcancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer wcancel()
	rec, err := srv.WaitClosed(wait)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Closed || rec.Status != 0 {
		t.Fatalf("closed record %+v", rec)
	}
	start := time.Now()
	resp, _ := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/dst", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("replayed stall after a client close, took %s", time.Since(start))
	}
}

func TestLoopRestartsScenario(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Route(fakestorage.Scenario{
		Method: fakestorage.MethodCopy,
		Loop:   true,
		Steps:  []fakestorage.Step{fakestorage.Created()},
	}))
	for range 2 {
		resp, _ := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
}

func TestScenarioExhaustedAndTruncated(t *testing.T) {
	exhausted := fakestorage.New(t, fakestorage.Copy("", fakestorage.Created()))
	resp, _ := do(t, exhausted.Client, fakestorage.MethodCopy, exhausted.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp, body := do(t, exhausted.Client, fakestorage.MethodCopy, exhausted.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(string(body), "exhausted") {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}

	truncated := fakestorage.New(t, fakestorage.Copy("", fakestorage.Accepted()))
	resp, body = do(t, truncated.Client, fakestorage.MethodCopy, truncated.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	_, err := perfmarker.Parse(bytes.NewReader(body), nil)
	if !errors.Is(err, perfmarker.ErrTruncated) {
		t.Fatalf("err %v", err)
	}
}

func TestMarkerBeforeStatus(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("", fakestorage.Marker{Bytes: 1}))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusInternalServerError || !strings.Contains(string(body), "status") {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
}

func TestNoScenario(t *testing.T) {
	srv := fakestorage.New(t)
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed || !strings.Contains(string(body), "scenario") {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
}

func TestTLS(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(), fakestorage.Copy("", fakestorage.Created()))
	if !strings.HasPrefix(srv.URL, "https://") {
		t.Fatalf("url %s", srv.URL)
	}
	if srv.Raw == nil || srv.Raw.EnableHTTP2 {
		t.Fatal("COPY server negotiated HTTP/2")
	}
	if srv.Certificate() == nil {
		t.Fatal("missing certificate")
	}
	resp, _ := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d", resp.StatusCode)
	}
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if u.Scheme != "https" {
		t.Fatalf("scheme %s", u.Scheme)
	}
}

func TestWriteRawBody(t *testing.T) {
	raw := golden(t, "xrootd-client-err.stream")
	srv := fakestorage.New(t, fakestorage.Copy("",
		fakestorage.Accepted(),
		fakestorage.Write(string(raw)),
	))
	resp, body := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusAccepted || !bytes.Equal(body, raw) {
		t.Fatalf("status %d body %q", resp.StatusCode, body)
	}
	assertGolden(t, body, "xrootd-client-err.json")
}

func TestStoreOnSuccess(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.Copy("/dst",
		fakestorage.Store("/dst", []byte("copied")),
		fakestorage.Created(),
	))
	resp, _ := do(t, srv.Client, fakestorage.MethodCopy, srv.URL+"/dst", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp, body := do(t, srv.Client, http.MethodGet, srv.URL+"/dst", nil, nil)
	if resp.StatusCode != http.StatusOK || string(body) != "copied" {
		t.Fatalf("get %d %q", resp.StatusCode, body)
	}
}

type parsed struct {
	outcome perfmarker.Outcome
	events  []perfmarker.Progress
}

// reply is the status and headers of a response whose body was already
// read and closed. It is not an *http.Response, so callers do not close
// it again.
type reply struct {
	StatusCode    int
	Header        http.Header
	ContentLength int64
	Path          string
	loc           *url.URL
	locErr        error
}

func (r reply) Location() (*url.URL, error) {
	if r.locErr != nil {
		return nil, r.locErr
	}
	if r.loc == nil {
		return nil, errors.New("no Location header")
	}
	return r.loc, nil
}

func do(t *testing.T, client *http.Client, method, rawURL string, body io.Reader, hdr http.Header) (reply, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, rawURL, body)
	if err != nil {
		t.Fatal(err)
	}
	for key, values := range hdr {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(resp.Body)
	loc, locErr := resp.Location()
	out := reply{
		StatusCode:    resp.StatusCode,
		Header:        resp.Header.Clone(),
		ContentLength: resp.ContentLength,
		Path:          resp.Request.URL.Path,
		loc:           loc,
		locErr:        locErr,
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close body: %v", err)
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
	return out, got
}

func closeBody(t *testing.T, body io.Closer) {
	t.Helper()
	if err := body.Close(); err != nil {
		t.Errorf("close body: %v", err)
	}
}

func golden(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join("..", "..", "internal", "tpc", "perfmarker", "testdata", name)
	body, err := os.ReadFile(path) //nolint:gosec // G304: repository golden file, not user input
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func keyLines(t *testing.T, body []byte) []string {
	t.Helper()
	var lines []string
	in := false
	for line := range strings.SplitSeq(strings.TrimSuffix(string(body), "\n"), "\n") {
		switch {
		case line == "Perf Marker":
			in = true
		case line == "End":
			return lines
		case in:
			lines = append(lines, line)
		}
	}
	t.Fatal("no marker block")
	return nil
}

func assertGolden(t *testing.T, body []byte, name string) {
	t.Helper()
	out := parseStream(t, body)
	raw := golden(t, name)
	if !bytes.Contains(raw, []byte(`"`+string(out.outcome.Status)+`"`)) && string(out.outcome.Status) != "" {
		t.Fatalf("status %s not in %s", out.outcome.Status, name)
	}
	var want struct {
		Status  string `json:"status"`
		Message string `json:"message"`
		Bytes   int64  `json:"bytes"`
		IP      string `json:"ip"`
	}
	if err := unmarshalGolden(raw, &want); err != nil {
		t.Fatal(err)
	}
	if string(out.outcome.Status) != want.Status || out.outcome.Message != want.Message || out.outcome.Bytes != want.Bytes || string(out.outcome.IP) != want.IP {
		t.Fatalf("outcome %+v want %+v", out.outcome, want)
	}
}

func unmarshalGolden(raw []byte, dest any) error {
	return json.Unmarshal(raw, dest)
}

func parseStream(t *testing.T, body []byte) parsed {
	t.Helper()
	var events []perfmarker.Progress
	out, err := perfmarker.Parse(bytes.NewReader(body), func(p perfmarker.Progress) {
		events = append(events, p)
	})
	if err != nil {
		t.Fatalf("parse: %v\n%s", err, body)
	}
	return parsed{outcome: out, events: events}
}
