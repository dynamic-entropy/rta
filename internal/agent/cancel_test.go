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

package agent

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue/memq"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestCancelBeforePickup(t *testing.T) {
	body := []byte("0123456789")
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f", fakestorage.Created()),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := cancelJob(t, "job-before", srv.URL+"/src/f", srv.URL+"/dst/f", body)
	putCancel(t, q, job.TransferID)

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	assertCanceled(t, got, job)
	st := run.state(t, job.TransferID)
	if st.State != stateCanceled || st.AgentID != "rta-test" || st.Attempt != job.Attempt {
		t.Fatalf("state %+v", st)
	}
	if reqs := srv.Requests(); len(reqs) != 0 {
		t.Fatalf("storage was touched: %s", methods(reqs))
	}
}

func TestCancelDuringPrecheck(t *testing.T) {
	body := []byte("0123456789")
	started := make(chan struct{})
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/dst/f",
			Steps:  []fakestorage.Step{fakestorage.Signal(started), fakestorage.Stall()},
		}),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := cancelJob(t, "job-precheck", srv.URL+"/src/f", srv.URL+"/dst/f", body)
	job.Options.StrictCopy = false
	job.Options.CleanupOnFailure = true

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	waitCh(t, started, "pre-check did not start")
	startedAt := time.Now()
	putCancel(t, q, job.TransferID)
	waitClosed(t, srv)
	if time.Since(startedAt) >= time.Second {
		t.Fatalf("cancel-to-abort %s", time.Since(startedAt))
	}
	got := run.waitResults(t, 1)[0]
	assertCanceled(t, got, job)
	if st := run.state(t, job.TransferID); st.State != stateCanceled {
		t.Fatalf("state %+v", st)
	}
	reqs := srv.Requests()
	if countMethod(reqs, fakestorage.MethodCopy) != 0 {
		t.Fatalf("COPY ran: %s", methods(reqs))
	}
	if countMethod(reqs, http.MethodDelete) != 0 {
		t.Fatalf("pre-check cancel deleted the destination: %s", methods(reqs))
	}
}

func TestCancelDuringCopy(t *testing.T) {
	for _, cleanup := range []bool{true, false} {
		name := "cleanup-off"
		if cleanup {
			name = "cleanup-on"
		}
		t.Run(name, func(t *testing.T) {
			body := []byte("0123456789")
			started := make(chan struct{})
			srv := fakestorage.New(t, fakestorage.TLS(),
				fakestorage.WithDir("/dst"),
				fakestorage.Copy("/dst/f",
					fakestorage.Store("/dst/f", body),
					fakestorage.Accepted(),
					fakestorage.Signal(started),
					fakestorage.Stall(),
				),
			)
			cfg := testConfig(t)
			q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
			job := cancelJob(t, "job-copy-"+name, srv.URL+"/src/f", srv.URL+"/dst/f", body)
			job.Options.CleanupOnFailure = cleanup

			run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
			run.publish(t, job)
			waitCh(t, started, "COPY did not start")
			startedAt := time.Now()
			putCancel(t, q, job.TransferID)
			waitClosed(t, srv)
			if elapsed := time.Since(startedAt); elapsed >= time.Second {
				t.Fatalf("cancel-to-abort %s", elapsed)
			}
			got := run.waitResults(t, 1)[0]
			assertCanceled(t, got, job)
			if st := run.state(t, job.TransferID); st.State != stateCanceled {
				t.Fatalf("state %+v", st)
			}
			deletes := countMethod(srv.Requests(), http.MethodDelete)
			if cleanup && deletes != 1 {
				t.Fatalf("DELETE count %d, requests %s", deletes, methods(srv.Requests()))
			}
			if !cleanup && deletes != 0 {
				t.Fatalf("cleanup off still deleted: %s", methods(srv.Requests()))
			}
		})
	}
}

func TestCancelAfterCopySuccessPublishesDone(t *testing.T) {
	body := []byte("0123456789")
	entered := make(chan struct{})
	release := make(chan struct{})
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.WithDir("/dst"),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/dst/f",
			Steps: []fakestorage.Step{
				fakestorage.Status(http.StatusNotFound, ""),
				fakestorage.Signal(entered),
				fakestorage.Wait(release),
				fakestorage.Header("Content-Length", "10"),
				fakestorage.Status(http.StatusOK, ""),
			},
		}),
		fakestorage.Copy("/dst/f",
			fakestorage.Store("/dst/f", body),
			fakestorage.Created(),
		),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := cancelJob(t, "job-won", srv.URL+"/src/f", srv.URL+"/dst/f", body)
	job.Options.StrictCopy = false
	job.Options.CleanupOnFailure = true
	job.Options.Overwrite = true

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	waitCh(t, entered, "finalization did not start")
	putCancel(t, q, job.TransferID)
	time.Sleep(200 * time.Millisecond)
	close(release)

	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusDone || got.Error != nil || got.TransferID != job.TransferID || got.Delivery != 1 {
		t.Fatalf("result %+v", got)
	}
	if extra := run.waitQuiet(t); extra {
		t.Fatalf("extra result %+v", run.q.Results())
	}
	if st := run.state(t, job.TransferID); st.State != stateDone {
		t.Fatalf("state %+v", st)
	}
	if deletes := countMethod(srv.Requests(), http.MethodDelete); deletes != 0 {
		t.Fatalf("success deleted the destination: %s", methods(srv.Requests()))
	}
}

func TestCancelAfterSuccessfulResponsePublishesDone(t *testing.T) {
	body := []byte("0123456789")
	tests := []struct {
		name  string
		steps []fakestorage.Step
	}{
		{name: "created", steps: []fakestorage.Step{fakestorage.Store("/dst/f", body), fakestorage.Created()}},
		{name: "marker success", steps: []fakestorage.Step{
			fakestorage.Store("/dst/f", body),
			fakestorage.Accepted(),
			fakestorage.Markers(0, fakestorage.Marker{Bytes: int64(len(body)), Remote: "tcp:192.0.2.10:8443"}),
			fakestorage.Success(),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := fakestorage.New(t, fakestorage.TLS(),
				fakestorage.WithDir("/dst"),
				fakestorage.Copy("/dst/f", tt.steps...),
			)
			cfg := testConfig(t)
			q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
			job := cancelJob(t, "job-success-wins-"+strings.ReplaceAll(tt.name, " ", "-"), srv.URL+"/src/f", srv.URL+"/dst/f", body)
			job.Options.CleanupOnFailure = true
			doer := cancelOnCopySuccess{inner: srv.Client}

			run := startAgent(t, cfg, newTPC(t, q, doer, cfg), q)
			run.publish(t, job)
			got := run.waitResults(t, 1)[0]
			if got.State != msg.StatusDone || got.Error != nil || got.Delivery != 1 {
				t.Fatalf("result %+v err %+v", got, got.Error)
			}
			if extra := run.waitQuiet(t); extra {
				t.Fatalf("extra result %+v", run.q.Results())
			}
			if st := run.state(t, job.TransferID); st.State != stateDone {
				t.Fatalf("state %+v", st)
			}
			if deletes := countMethod(srv.Requests(), http.MethodDelete); deletes != 0 {
				t.Fatalf("completed destination was deleted: %s", methods(srv.Requests()))
			}
		})
	}
}

// cancelOnCopySuccess fires the in-flight cancel once the COPY response
// is already a success. That is the gap between the server finishing
// and Copy returning: success has to win, including the destination.
type cancelOnCopySuccess struct {
	inner interface {
		Do(*http.Request) (*http.Response, error)
	}
}

func (c cancelOnCopySuccess) Do(req *http.Request) (*http.Response, error) {
	resp, err := c.inner.Do(req)
	if err != nil || resp == nil || !strings.EqualFold(req.Method, "COPY") {
		return resp, err
	}
	h := cancelHandleFrom(req.Context())
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		if h != nil {
			h.requestExternalCancel()
		}
	case http.StatusAccepted:
		resp.Body = &cancelOnSuccessLine{ReadCloser: resp.Body, h: h}
	}
	return resp, nil
}

type cancelOnSuccessLine struct {
	io.ReadCloser
	h    *cancelHandle
	once sync.Once
	buf  []byte
}

func (b *cancelOnSuccessLine) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 && b.h != nil {
		b.buf = append(b.buf, p[:n]...)
		if bytes.Contains(bytes.ToLower(b.buf), []byte("success:")) {
			b.once.Do(func() { b.h.requestExternalCancel() })
		}
	}
	return n, err
}

func TestCancelAfterCompletionIsIgnored(t *testing.T) {
	body := []byte("0123456789")
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := cancelJob(t, "job-done-then-cancel", srv.URL+"/src/f", srv.URL+"/dst/f", body)

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusDone {
		t.Fatalf("result %+v", got)
	}
	before := len(srv.Requests())
	putCancel(t, q, job.TransferID)
	if extra := run.waitQuiet(t); extra {
		t.Fatalf("cancel after completion published %+v", run.q.Results())
	}
	if st := run.state(t, job.TransferID); st.State != stateDone {
		t.Fatalf("state %+v", st)
	}
	if len(srv.Requests()) != before {
		t.Fatalf("requests changed after completion: %s", methods(srv.Requests()))
	}
}

func TestCancelDuringWatchDisconnect(t *testing.T) {
	body := []byte("0123456789")
	started := make(chan struct{})
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f",
			fakestorage.Store("/dst/f", body),
			fakestorage.Accepted(),
			fakestorage.Signal(started),
			fakestorage.Stall(),
		),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := cancelJob(t, "job-disconnect", srv.URL+"/src/f", srv.URL+"/dst/f", body)
	job.Options.CleanupOnFailure = true

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	waitCh(t, started, "COPY did not start")
	q.PauseCancels()
	putCancel(t, q, job.TransferID)
	time.Sleep(150 * time.Millisecond)
	if n := len(q.Results()); n != 0 {
		t.Fatalf("aborted while the watch was down: %d results", n)
	}
	startedAt := time.Now()
	q.ResumeCancels()
	waitClosed(t, srv)
	if elapsed := time.Since(startedAt); elapsed >= time.Second {
		t.Fatalf("reconnect sweep %s", elapsed)
	}
	got := run.waitResults(t, 1)[0]
	assertCanceled(t, got, job)
	if st := run.state(t, job.TransferID); st.State != stateCanceled {
		t.Fatalf("state %+v", st)
	}
	if deletes := countMethod(srv.Requests(), http.MethodDelete); deletes != 1 {
		t.Fatalf("DELETE count %d, requests %s", deletes, methods(srv.Requests()))
	}
}

func TestShutdownDoesNotPublishCanceled(t *testing.T) {
	body := []byte("0123456789")
	started := make(chan struct{})
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Signal(started),
			fakestorage.Stall(),
		),
	)
	cfg := testConfig(t)
	cfg.Agent.DrainTimeout = config.Duration(200 * time.Millisecond)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := cancelJob(t, "job-shutdown", srv.URL+"/src/f", srv.URL+"/dst/f", body)

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	waitCh(t, started, "COPY did not start")
	run.cancel()
	waitClosed(t, srv)
	time.Sleep(300 * time.Millisecond)
	if n := len(q.Results()); n != 0 {
		t.Fatalf("shutdown published %+v", q.Results())
	}
	st, _, err := q.GetState(context.Background(), job.TransferID)
	if err == nil && st.State == stateCanceled {
		t.Fatalf("shutdown wrote CANCELED: %+v", st)
	}
}

func TestCancelStress(t *testing.T) {
	const n = 16
	cfg := testConfig(t)
	cfg.Agent.MaxActive = n
	cfg.Agent.FetchBatch = n
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	entered := make(chan string, n)
	exec := &gateExec{entered: entered, release: make(map[string]chan struct{}, n)}
	var jobs []*msg.TransferJob
	for i := range n {
		id := "job-stress-" + string(rune('a'+i))
		job := testJob(t, id, msg.LaneNormal)
		exec.release[id] = make(chan struct{})
		jobs = append(jobs, job)
	}
	run := startAgent(t, cfg, exec, q)
	for _, job := range jobs {
		run.publish(t, job)
	}
	seen := map[string]struct{}{}
	deadline := time.Now().Add(10 * time.Second)
	for len(seen) < n && time.Now().Before(deadline) {
		select {
		case id := <-entered:
			seen[id] = struct{}{}
		case <-time.After(time.Until(deadline)):
		}
	}
	if len(seen) != n {
		t.Fatalf("started %d", len(seen))
	}
	for i, job := range jobs {
		if i%2 == 0 {
			putCancel(t, q, job.TransferID)
			continue
		}
		close(exec.release[job.TransferID])
	}
	got := run.waitResults(t, n)
	states := map[string]msg.Status{}
	for _, res := range got {
		states[res.TransferID] = res.State
		if res.Delivery != 1 {
			t.Fatalf("redelivered %+v", res)
		}
	}
	if len(states) != n {
		t.Fatalf("results %d", len(states))
	}
	for i, job := range jobs {
		want := msg.StatusDone
		if i%2 == 0 {
			want = msg.StatusCanceled
		}
		if states[job.TransferID] != want {
			t.Fatalf("%s state %s, want %s", job.TransferID, states[job.TransferID], want)
		}
		st := run.state(t, job.TransferID)
		if st.State != string(want) {
			t.Fatalf("%s rta_state %s", job.TransferID, st.State)
		}
	}
}

type gateExec struct {
	entered chan string
	mu      sync.Mutex
	release map[string]chan struct{}
}

func (g *gateExec) Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
	g.mu.Lock()
	ch := g.release[a.Job.TransferID]
	g.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case g.entered <- a.Job.TransferID:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ch:
		return successResult(a)
	}
}

func cancelJob(t *testing.T, id, src, dst string, body []byte) *msg.TransferJob {
	t.Helper()
	job := storageJob(t, id, msg.LaneNormal, src, dst, body, "")
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	job.Options.ChecksumMode = msg.ChecksumNone
	job.Options.CleanupOnFailure = true
	return job
}

func putCancel(t *testing.T, q *memq.Queue, id string) {
	t.Helper()
	c, err := msg.NewCancel(&msg.Cancel{
		TransferID: id,
		RequestID:  requestID,
		Reason:     "rule deleted",
		IssuedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.PutCancel(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}

func assertCanceled(t *testing.T, got *msg.TransferResult, job *msg.TransferJob) {
	t.Helper()
	if got.State != msg.StatusCanceled || got.Error != nil || got.DstFile != nil {
		t.Fatalf("result %+v", got)
	}
	if got.TransferID != job.TransferID || got.RequestID != job.RequestID || got.Attempt != job.Attempt {
		t.Fatalf("identity %+v", got)
	}
	if got.AgentID != "rta-test" || got.Delivery != 1 {
		t.Fatalf("agent %s delivery %d", got.AgentID, got.Delivery)
	}
	if got.FinishedAt.Before(got.StartedAt) || got.StartedAt.Before(got.SubmittedAt) {
		t.Fatalf("times %+v", got)
	}
}

func waitCh(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal(what)
	}
}

func waitClosed(t *testing.T, srv *fakestorage.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := srv.WaitClosed(ctx); err != nil {
		t.Fatal(err)
	}
}

// waitQuiet reports whether another result arrives after the ones already published.
func (r *agentRun) waitQuiet(t *testing.T) bool {
	t.Helper()
	n := len(r.q.Results())
	time.Sleep(200 * time.Millisecond)
	return len(r.q.Results()) != n
}
