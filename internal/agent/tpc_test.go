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
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/adler32"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
	"github.com/dynamic-entropy/rta/internal/queue/memq"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestNewTPCRejectsNil(t *testing.T) {
	cfg := config.Defaults()
	doer := http.DefaultClient
	eng, err := tpc.New(doer, cfg.Timeouts, tpc.WithMetadataTimeout(time.Duration(cfg.HTTP.MetadataTimeout)), tpc.WithChecksumTimeout(time.Duration(cfg.HTTP.ChecksumTimeout)))
	if err != nil {
		t.Fatal(err)
	}
	tokens := discardTokens(t)
	if _, err := NewTPC(nil, tokens, cfg, nil); err == nil {
		t.Fatal("nil engine accepted")
	}
	if _, err := NewTPC(eng, nil, cfg, nil); err == nil {
		t.Fatal("nil token client accepted")
	}
}

func TestLeaseFreshBoundary(t *testing.T) {
	now := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	lease := 120 * time.Second
	if !leaseFresh(now.Add(-lease+time.Nanosecond), now, lease) {
		t.Fatal("inside the lease was stale")
	}
	if leaseFresh(now.Add(-lease), now, lease) {
		t.Fatal("lease boundary was fresh")
	}
	if !leaseFresh(now.Add(time.Second), now, lease) {
		t.Fatal("future timestamp was stale")
	}
}

func TestTPCHappyPathPublishesDone(t *testing.T) {
	body := []byte("0123456789")
	sum := adlerHex(body)
	ping := make(chan struct{}, 1)
	block := make(chan struct{})
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.WithFile("/src/f", body),
		fakestorage.Copy("/dst/f",
			fakestorage.Store("/dst/f", body),
			fakestorage.Accepted(),
			fakestorage.Markers(0, fakestorage.Marker{
				Bytes:  int64(len(body)),
				Remote: "tcp:192.0.2.10:8443",
			}),
			fakestorage.Signal(ping),
			fakestorage.Signal(block),
			fakestorage.Success(),
		),
	)

	cfg := testConfig(t)
	cfg.Agent.HeartbeatInterval = config.Duration(30 * time.Millisecond)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	dup := &armDup{Queue: q}
	job := storageJob(t, "job-done", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", body, sum)
	job.Options.Streams = 2
	job.Options.SciTag = 2753
	job.Options.CreateParent = true
	job.Options.ChecksumMode = msg.ChecksumBoth
	dup.job = job

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), dup)
	run.publish(t, job)

	select {
	case <-ping:
	case <-time.After(10 * time.Second):
		t.Fatal("copy did not start")
	}
	active := run.state(t, job.TransferID)
	if active.State != stateActive || active.AgentID != "rta-test" || active.Lane != msg.LaneNormal || active.Attempt != 1 {
		t.Fatalf("active state %+v", active)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		again := run.state(t, job.TransferID)
		if again.UpdatedAt.After(active.UpdatedAt) && again.State == stateActive {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("lease was not refreshed: %+v then %+v", active, again)
		}
		time.Sleep(10 * time.Millisecond)
	}

	dup.armed.Store(true)
	waitNak(t, &dup.naks)
	select {
	case <-block:
	case <-time.After(10 * time.Second):
		t.Fatal("copy did not resume")
	}

	got := run.waitResults(t, 1)[0]
	if got.Version != 1 || got.State != msg.StatusDone || got.TransferID != job.TransferID {
		t.Fatalf("result %+v", got)
	}
	if got.RequestID != job.RequestID || got.Attempt != job.Attempt || got.AgentID != "rta-test" || got.Delivery != 1 {
		t.Fatalf("identity %+v", got)
	}
	if got.SourceURLUsed != job.Sources[0].URL || got.CopyModeUsed != msg.CopyPull || got.IPVersion != msg.ObservedV4 {
		t.Fatalf("route %+v", got)
	}
	if got.Bytes != int64(len(body)) || got.AvgThroughputBps <= 0 {
		t.Fatalf("bytes %d throughput %d", got.Bytes, got.AvgThroughputBps)
	}
	if got.Checksum == nil || got.Checksum.Algo != "adler32" || got.Checksum.Source != sum || got.Checksum.Destination != sum {
		t.Fatalf("checksum %+v", got.Checksum)
	}
	if got.Error != nil || got.DstFile != nil {
		t.Fatalf("error %+v dst %+v", got.Error, got.DstFile)
	}
	if got.StartedAt.Before(got.SubmittedAt) || got.FinishedAt.Before(got.StartedAt) {
		t.Fatalf("times submitted %s started %s finished %s", got.SubmittedAt, got.StartedAt, got.FinishedAt)
	}
	if string(got.Metadata) != string(job.Metadata) {
		t.Fatalf("metadata %s", got.Metadata)
	}
	done := run.state(t, job.TransferID)
	if done.State != stateDone || done.AgentID != "rta-test" || done.Attempt != job.Attempt {
		t.Fatalf("terminal state %+v", done)
	}
	if copies := countMethod(srv.Requests(), fakestorage.MethodCopy); copies != 1 {
		t.Fatalf("COPY count %d in %s", copies, methods(srv.Requests()))
	}
	if countMethod(srv.Requests(), fakestorage.MethodMkcol) < 1 {
		t.Fatalf("parent was not created: %s", methods(srv.Requests()))
	}
	rec, ok := findMethod(srv.Requests(), fakestorage.MethodCopy)
	if !ok {
		t.Fatal("missing COPY")
	}
	if rec.Header.Get("X-Number-Of-Streams") != "2" || rec.Header.Get("Source") == "" || rec.Header.Get("Scitag") != "2753" {
		t.Fatalf("COPY headers %v", rec.Header)
	}
	if dup.naks.Load() != 1 {
		t.Fatalf("duplicate naks %d", dup.naks.Load())
	}
}

func TestTPCFailurePublishesClass(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusForbidden, "")),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := storageJob(t, "job-fail", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", []byte("0123456789"), "")
	job.Options.ChecksumMode = msg.ChecksumNone
	job.Options.CreateParent = false
	job.Options.StrictCopy = false
	job.Options.CleanupOnFailure = true

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusFailed || got.Error == nil {
		t.Fatalf("result %+v", got)
	}
	err := got.Error
	if err.Scope != msg.ScopeTransfer || err.Phase != msg.PhaseTransfer || err.Code != msg.CodeEACCES || err.Recoverable || err.HTTPStatus != http.StatusForbidden {
		t.Fatalf("error %+v", err)
	}
	if err.Message == "" || !strings.Contains(err.Message, "Permission denied") {
		t.Fatalf("message %q", err.Message)
	}
	if got.SourceURLUsed != job.Sources[0].URL || got.CopyModeUsed != msg.CopyPull {
		t.Fatalf("route %+v", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	var st queue.State
	for {
		st = run.state(t, job.TransferID)
		if st.State == stateFailed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("terminal state %+v", st)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st.AgentID != "rta-test" || st.Attempt != job.Attempt || st.Lane != job.Lane {
		t.Fatalf("terminal state %+v", st)
	}
}

func TestTPCFreshLeaseSkipsCopy(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.Created()},
		}),
	)
	cfg := testConfig(t)
	exec := newTPC(t, discardBroker(t), srv.Client, cfg)
	h := newMem(t, nil, exec)
	h.trace.limitOneFetch()
	job := storageJob(t, "job-live", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", []byte("0123456789"), "")
	job.Options.ChecksumMode = msg.ChecksumNone
	job.Options.StrictCopy = true
	if _, err := h.q.CASState(context.Background(), job.TransferID, queue.State{
		AgentID:   "other-agent",
		Lane:      job.Lane,
		State:     stateActive,
		Attempt:   job.Attempt,
		UpdatedAt: time.Now().UTC(),
	}, 0); err != nil {
		t.Fatal(err)
	}
	h.publish(t, job)
	h.waitEvent(t, "nak:job-live")
	if n := countMethod(srv.Requests(), fakestorage.MethodCopy); n != 0 {
		t.Fatalf("COPY count %d", n)
	}
	st, _, err := h.q.GetState(context.Background(), job.TransferID)
	if err != nil {
		t.Fatal(err)
	}
	if st.AgentID != "other-agent" || st.State != stateActive {
		t.Fatalf("state changed %+v", st)
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("published %+v", h.q.Results())
	}
}

func TestTPCStaleLeaseIsTakenOver(t *testing.T) {
	body := []byte("0123456789")
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.Created()},
		}),
	)
	cfg := testConfig(t)
	exec := newTPC(t, discardBroker(t), srv.Client, cfg)
	h := newMem(t, nil, exec)
	job := storageJob(t, "job-stale", msg.LaneHigh, srv.URL+"/src/f", srv.URL+"/dst/f", body, "")
	job.Options.ChecksumMode = msg.ChecksumNone
	job.Options.StrictCopy = true
	if _, err := h.q.CASState(context.Background(), job.TransferID, queue.State{
		AgentID:   "dead-agent",
		Lane:      job.Lane,
		State:     stateActive,
		Attempt:   job.Attempt,
		UpdatedAt: createdAt.Add(-time.Hour),
	}, 0); err != nil {
		t.Fatal(err)
	}
	h.publish(t, job)
	h.waitResult(t, job.TransferID)
	if n := countMethod(srv.Requests(), fakestorage.MethodCopy); n != 1 {
		t.Fatalf("COPY count %d", n)
	}
	st, _, err := h.q.GetState(context.Background(), job.TransferID)
	if err != nil {
		t.Fatal(err)
	}
	if st.State != stateDone || st.AgentID != "rta-test" {
		t.Fatalf("state %+v", st)
	}
}

func TestTPCMultiSourceFallsForward(t *testing.T) {
	body := []byte("0123456789")
	sum := adlerHex(body)
	bad := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/src/f",
			Steps:  []fakestorage.Step{fakestorage.Status(http.StatusInternalServerError, "")},
		}),
	)
	good := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.WithFile("/src/f", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	doer := hostDoer{clients: map[string]*http.Client{
		hostOf(t, bad.URL):  bad.Client,
		hostOf(t, good.URL): good.Client,
	}}
	job := storageJob(t, "job-multi", msg.LaneLow, bad.URL+"/src/f", good.URL+"/dst/f", body, sum)
	job.Sources = append(job.Sources, msg.Endpoint{ //nolint:gosec // G101: fixture token, not a secret
		URL:   good.URL + "/src/f",
		RSE:   "SITE_C_DATADISK",
		RSEID: "33333333-3333-4333-8333-333333333333",
		Token: "src-token-b",
	})
	job.Options.ChecksumMode = msg.ChecksumSource
	job.Options.FallbackPush = false
	job.Options.CreateParent = false

	run := startAgent(t, cfg, newTPC(t, q, doer, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusDone || got.SourceURLUsed != good.URL+"/src/f" || got.CopyModeUsed != msg.CopyPull {
		t.Fatalf("result %+v", got)
	}
	if got.Checksum == nil || got.Checksum.Source != sum {
		t.Fatalf("checksum %+v", got.Checksum)
	}
	if n := countMethod(bad.Requests(), http.MethodHead); n < 1 {
		t.Fatalf("bad source was not tried: %s", methods(bad.Requests()))
	}
	if n := countMethod(bad.Requests(), fakestorage.MethodCopy); n != 0 {
		t.Fatalf("bad source COPY %d", n)
	}
	if n := countMethod(good.Requests(), fakestorage.MethodCopy); n != 1 {
		t.Fatalf("good COPY %d in %s", n, methods(good.Requests()))
	}
}

// A replica that is gone is not retried, but the next source may have it.
func TestTPCMissingReplicaTriesNextSource(t *testing.T) {
	body := []byte("0123456789")
	sum := adlerHex(body)
	gone := fakestorage.New(t, fakestorage.TLS(), fakestorage.WithDir("/src"))
	good := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.WithFile("/src/f", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	doer := hostDoer{clients: map[string]*http.Client{
		hostOf(t, gone.URL): gone.Client,
		hostOf(t, good.URL): good.Client,
	}}
	job := storageJob(t, "job-gone", msg.LaneNormal, gone.URL+"/src/f", good.URL+"/dst/f", body, sum)
	job.Sources = append(job.Sources, msg.Endpoint{ //nolint:gosec // G101: fixture token, not a secret
		URL:   good.URL + "/src/f",
		RSE:   "SITE_C_DATADISK",
		RSEID: "33333333-3333-4333-8333-333333333333",
		Token: "src-token-b",
	})
	job.Options.ChecksumMode = msg.ChecksumSource
	job.Options.CreateParent = false

	run := startAgent(t, cfg, newTPC(t, q, doer, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusDone || got.SourceURLUsed != good.URL+"/src/f" {
		t.Fatalf("result %+v error %+v", got, got.Error)
	}
}

func TestTPCExpiredJobIsNotStarted(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS())
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := storageJob(t, "job-expired", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", []byte("x"), "")
	job.CreatedAt = time.Now().UTC().Add(-2 * time.Hour)
	job.ExpiresAt = job.CreatedAt.Add(time.Hour)

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusFailed || got.Error == nil || got.Error.Code != msg.CodeETIMEDOUT || !got.Error.Recoverable {
		t.Fatalf("result %+v error %+v", got, got.Error)
	}
	if reqs := srv.Requests(); len(reqs) != 0 {
		t.Fatalf("storage was touched: %s", methods(reqs))
	}
}

func TestTPCPushFallback(t *testing.T) {
	body := []byte("0123456789")
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f", fakestorage.Status(http.StatusInternalServerError, "")),
		fakestorage.Copy("/src/f", fakestorage.Created()),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	job := storageJob(t, "job-push", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", body, "")
	job.Options.ChecksumMode = msg.ChecksumNone
	job.Options.StrictCopy = true
	job.Options.FallbackPush = true
	job.Options.CopyMode = msg.CopyPull
	job.Options.CreateParent = false

	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)
	run.publish(t, job)
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusDone || got.CopyModeUsed != msg.CopyPush || got.SourceURLUsed != job.Sources[0].URL {
		t.Fatalf("result %+v", got)
	}
	if got.Bytes != int64(len(body)) {
		t.Fatalf("bytes %d", got.Bytes)
	}
	recs := srv.Requests()
	if len(recs) < 2 || recs[0].Path != "/dst/f" || recs[0].Status != http.StatusInternalServerError || recs[1].Path != "/src/f" || recs[1].Status != http.StatusCreated {
		t.Fatalf("requests %s", methods(recs))
	}
}

func TestTPCConcurrentLanesAndLimits(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.Created()},
		}),
	)
	cfg := testConfig(t)
	cfg.Agent.MaxActive = 4
	cfg.Limits.PerLink = 2
	cfg.Limits.PerHost = 4
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	run := startAgent(t, cfg, newTPC(t, q, srv.Client, cfg), q)

	const n = 6
	lanes := []msg.Lane{msg.LaneHigh, msg.LaneHigh, msg.LaneNormal, msg.LaneNormal, msg.LaneLow, msg.LaneLow}
	body := []byte("0123456789")
	for i := range n {
		job := storageJob(t, fmt.Sprintf("job-con-%d", i), lanes[i], srv.URL+"/src/f", srv.URL+"/dst/f", body, "")
		job.Options.ChecksumMode = msg.ChecksumNone
		job.Options.StrictCopy = true
		job.Options.CreateParent = false
		run.publish(t, job)
	}
	got := run.waitResults(t, n)
	seen := map[string]msg.Status{}
	for _, res := range got {
		seen[res.TransferID] = res.State
		if res.State != msg.StatusDone || res.Error != nil || res.Bytes != int64(len(body)) {
			t.Fatalf("result %+v", res)
		}
		st := run.state(t, res.TransferID)
		if st.State != stateDone || st.AgentID != "rta-test" {
			t.Fatalf("state %s %+v", res.TransferID, st)
		}
	}
	if len(seen) != n {
		t.Fatalf("results %d", len(seen))
	}
	if copies := countMethod(srv.Requests(), fakestorage.MethodCopy); copies != n {
		t.Fatalf("COPY count %d", copies)
	}
}

type agentRun struct {
	t      *testing.T
	q      *memq.Queue
	cancel context.CancelFunc
	errCh  chan error
	once   sync.Once
}

func startAgent(t *testing.T, cfg *config.Config, exec Executor, broker queue.Broker) *agentRun {
	t.Helper()
	q, ok := broker.(*memq.Queue)
	if !ok {
		if wrapped, wrappedOK := broker.(*armDup); wrappedOK {
			q = wrapped.Queue
		}
	}
	if q == nil {
		t.Fatal("missing queue")
	}
	sup, err := New(*cfg, broker, exec)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	run := &agentRun{t: t, q: q, cancel: cancel, errCh: make(chan error, 1)}
	go func() { run.errCh <- sup.Run(ctx) }()
	t.Cleanup(func() { run.stop() })
	return run
}

func (r *agentRun) publish(t *testing.T, job *msg.TransferJob) {
	t.Helper()
	if err := r.q.PublishJob(context.Background(), job); err != nil {
		t.Fatalf("publish %s: %v", job.TransferID, err)
	}
}

func (r *agentRun) waitResults(t *testing.T, n int) []*msg.TransferResult {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		got := r.q.Results()
		if len(got) >= n {
			return got
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("results %d, want %d", len(r.q.Results()), n)
	return nil
}

func (r *agentRun) state(t *testing.T, id string) queue.State {
	t.Helper()
	st, _, err := r.q.GetState(context.Background(), id)
	if err != nil {
		t.Fatalf("state %s: %v", id, err)
	}
	return st
}

// waitCanceled waits for the CANCELED rta_state record. The agent
// publishes the result first and writes the record after it, so a test
// that has just seen the result can still read ACTIVE.
func (r *agentRun) waitCanceled(t *testing.T, id string) queue.State {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := r.state(t, id)
		if st.State == stateCanceled {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("state %+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (r *agentRun) stop() {
	r.once.Do(func() {
		r.cancel()
		select {
		case err := <-r.errCh:
			if err != nil {
				r.t.Errorf("run: %v", err)
			}
		case <-time.After(20 * time.Second):
			r.t.Error("supervisor did not stop")
		}
		if err := r.q.Close(); err != nil {
			r.t.Errorf("close: %v", err)
		}
	})
}

func newTPC(t *testing.T, broker queue.Broker, doer tpcDoer, cfg *config.Config) *TPC {
	t.Helper()
	eng, err := tpc.New(doer, cfg.Timeouts, tpc.WithMetadataTimeout(time.Duration(cfg.HTTP.MetadataTimeout)), tpc.WithChecksumTimeout(time.Duration(cfg.HTTP.ChecksumTimeout)))
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := token.New(broker, token.Settings{
		Margin:  time.Second,
		Timeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	exec, err := NewTPC(eng, tokens, *cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return exec
}

// tpcDoer is the HTTP client the copy engine shares. *http.Client and
// hostDoer both satisfy it. Declared here so the test does not import
// the webdav type into every assertion.
type tpcDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

type hostDoer struct {
	clients map[string]*http.Client
}

func (h hostDoer) Do(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("missing request")
	}
	client := h.clients[req.URL.Host]
	if client == nil {
		return nil, errors.New("no client for " + req.URL.Host)
	}
	return client.Do(req) //nolint:gosec // G704: the host map only contains fakestorage clients
}

func hostOf(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		t.Fatalf("url %s: %v", raw, err)
	}
	return u.Host
}

type armDup struct {
	*memq.Queue
	armed atomic.Bool
	sent  atomic.Bool
	job   *msg.TransferJob
	naks  atomic.Int32
}

func (a *armDup) Pending(ctx context.Context) (queue.LanePending, error) {
	if a.armed.Load() && !a.sent.Load() {
		return queue.LanePending{Normal: 1}, nil
	}
	return a.Queue.Pending(ctx)
}

func (a *armDup) Fetch(ctx context.Context, lane msg.Lane, n int) ([]queue.Delivery, error) {
	if a.armed.Load() && a.sent.CompareAndSwap(false, true) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return []queue.Delivery{&stubDel{job: a.job, n: 2, naks: &a.naks}}, nil
	}
	return a.Queue.Fetch(ctx, lane, n)
}

type stubDel struct {
	job  *msg.TransferJob
	n    uint64
	naks *atomic.Int32
}

func (d *stubDel) Job() *msg.TransferJob { return d.job }

func (d *stubDel) NumDelivered() uint64 { return d.n }

func (d *stubDel) InProgress(context.Context) error { return nil }

func (d *stubDel) Ack(context.Context) error { return nil }

func (d *stubDel) Nak(context.Context, time.Duration) error {
	d.naks.Add(1)
	return nil
}

func (d *stubDel) Term(context.Context) error { return nil }

func waitNak(t *testing.T, naks *atomic.Int32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for naks.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("duplicate delivery was not released")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func storageJob(t *testing.T, id string, lane msg.Lane, src, dst string, body []byte, sum string) *msg.TransferJob {
	t.Helper()
	job := testJob(t, id, lane)
	job.Sources[0].URL = src
	job.Destination.URL = dst
	job.File.Size = int64(len(body))
	if sum == "" {
		job.Options.ChecksumMode = msg.ChecksumNone
		return job
	}
	job.File.Checksums = map[string]string{"adler32": sum}
	job.Options.ChecksumAlgo = "adler32"
	return job
}

func discardTokens(t *testing.T) *token.Client {
	t.Helper()
	return mustTokens(t, discardBroker(t))
}

func discardBroker(t *testing.T) *memq.Queue {
	t.Helper()
	q := memq.New(memq.Options{})
	t.Cleanup(func() { _ = q.Close() })
	return q
}

func mustTokens(t *testing.T, q *memq.Queue) *token.Client {
	t.Helper()
	c, err := token.New(q, token.Settings{Margin: time.Second, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func adlerHex(body []byte) string {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], adler32.Checksum(body))
	return hex.EncodeToString(raw[:])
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

func methods(recs []fakestorage.Record) string {
	out := make([]string, len(recs))
	for i, rec := range recs {
		out[i] = rec.Method + " " + rec.Path
	}
	return fmt.Sprint(out)
}
