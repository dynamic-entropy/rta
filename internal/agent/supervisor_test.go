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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
	"github.com/dynamic-entropy/rta/internal/queue/memq"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const (
	sourceURL = "davs://se1.example:443/atlas/file"
	destURL   = "davs://se2.example:443/atlas/file"
	requestID = "b4d2e8f0a1c2436590ab12cd34ef5678"
)

// createdAt is recent, because a job past its expires_at does not run.
var createdAt = time.Now().UTC().Truncate(time.Second).Add(-time.Minute)

func TestNewRejectsBadInput(t *testing.T) {
	exec := Sleep{}
	q := memq.New(memq.Options{AckWait: 120 * time.Second})
	t.Cleanup(func() { _ = q.Close() })
	fresh := func() config.Config { return *testConfig(t) }

	if _, err := New(fresh(), nil, exec); err == nil {
		t.Fatal("nil broker accepted")
	}
	if _, err := New(fresh(), q, nil); err == nil {
		t.Fatal("nil executor accepted")
	}
	bad := fresh()
	bad.Agent.MaxActive = 0
	if _, err := New(bad, q, exec); err == nil {
		t.Fatal("max_active 0 accepted")
	}
	bad = fresh()
	bad.JetStream.Consumer.AckWait = config.Duration(config.LeaseAbortMargin)
	if _, err := New(bad, q, exec); err == nil {
		t.Fatal("ack_wait equal to the margin accepted")
	}
	bad = fresh()
	bad.Agent.HeartbeatInterval = config.Duration(46 * time.Second)
	if _, err := New(bad, q, exec); err == nil {
		t.Fatal("heartbeat longer than two slots in the fence window accepted")
	}
	bad = fresh()
	bad.Agent.LivenessFile = "relative"
	if _, err := New(bad, q, exec); err == nil {
		t.Fatal("relative liveness path accepted")
	}
	if _, err := New(fresh(), q, exec, WithLane("later")); err == nil {
		t.Fatal("unknown lane accepted")
	}
	bad = fresh()
	bad.Agent.ID = ".rta"
	if _, err := New(bad, q, exec); err == nil {
		t.Fatal("leading dot accepted")
	}
	named := fresh()
	named.Agent.ID = "rta-01.cern.ch"
	sup, err := New(named, q, exec)
	if err != nil {
		t.Fatalf("fqdn id: %v", err)
	}
	if sup.agentID != "rta-01.cern.ch" {
		t.Fatalf("id %q", sup.agentID)
	}
	if _, err := successResult(Assignment{
		Job:      testJob(t, "job-fqdn", msg.LaneNormal),
		Delivery: 1,
		AgentID:  sup.agentID,
	}); err != nil {
		t.Fatalf("result agent id: %v", err)
	}
	empty := fresh()
	empty.Agent.ID = ""
	generated, err := New(empty, q, exec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(generated.agentID, "rta-") || strings.Contains(generated.agentID, ".") {
		t.Fatalf("generated id %q", generated.agentID)
	}
	if _, err := New(fresh(), q, exec, nil); err != nil {
		t.Fatalf("nil option: %v", err)
	}
}

func TestSleepReturnsDone(t *testing.T) {
	job := testJob(t, "job-sleep", msg.LaneNormal)
	got, err := (Sleep{}).Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusDone || got.TransferID != job.TransferID || got.AgentID != "rta-test" {
		t.Fatalf("result %+v", got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (Sleep{Wait: time.Hour}).Execute(ctx, Assignment{Job: job, Delivery: 1, AgentID: "rta-test"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled sleep: %v", err)
	}
	if _, err := (Sleep{}).Execute(t.Context(), Assignment{}); err == nil {
		t.Fatal("nil job accepted")
	}
}

func TestResultIsPublishedBeforeAck(t *testing.T) {
	h := newMem(t, nil, Sleep{})
	h.publish(t, testJob(t, "job-order", msg.LaneNormal))
	h.waitResult(t, "job-order")
	events := h.trace.events()
	assertOrder(t, events, "publish:job-order", "ack:job-order")
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	h.fetchNone(t)
}

func TestAckRetriesDeadline(t *testing.T) {
	h := newMem(t, nil, Sleep{})
	h.trace.ackLeft.Store(1)
	h.publish(t, testJob(t, "job-retry-ack", msg.LaneNormal))
	h.waitResult(t, "job-retry-ack")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		n := 0
		for _, ev := range h.trace.events() {
			if ev == "ack:job-retry-ack" {
				n++
			}
		}
		if n >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	n := 0
	for _, ev := range h.trace.events() {
		if ev == "ack:job-retry-ack" {
			n++
		}
	}
	if n < 2 {
		t.Fatalf("ack attempts %d, events %v", n, h.trace.events())
	}
	h.fetchNone(t)
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestPublishRetriesTransientStall(t *testing.T) {
	h := newMem(t, nil, Sleep{})
	h.trace.publishLeft.Store(1)
	h.publish(t, testJob(t, "job-retry-pub", msg.LaneNormal))
	h.waitResult(t, "job-retry-pub")
	events := h.trace.events()
	assertOrder(t, events, "publish:job-retry-pub", "ack:job-retry-pub")
	n := 0
	for _, ev := range events {
		if ev == "publish:job-retry-pub" {
			n++
		}
	}
	if n < 2 {
		t.Fatalf("publish attempts %d, events %v", n, events)
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestPublishFailureDoesNotAck(t *testing.T) {
	h := newMem(t, nil, Sleep{})
	h.trace.failPublish.Store(true)
	h.trace.limitOneFetch()
	h.publish(t, testJob(t, "job-pub", msg.LaneNormal))
	h.waitEvent(t, "nak:job-pub")
	for _, ev := range h.trace.events() {
		if strings.HasPrefix(ev, "ack:") {
			t.Fatalf("acked after a failed publish: %v", h.trace.events())
		}
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("results %+v", h.q.Results())
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	got := h.fetch(t, msg.LaneNormal)
	if got.Job().TransferID != "job-pub" || got.NumDelivered() != 2 {
		t.Fatalf("redelivery %s #%d", got.Job().TransferID, got.NumDelivered())
	}
}

func TestLivenessFileUpdatesEveryLoop(t *testing.T) {
	h := newMem(t, nil, Sleep{})
	<-h.started
	first := livenessCount(t, h.live)
	if first < 1 {
		t.Fatalf("liveness counter %d", first)
	}
	h.advance(t, h.heartbeat)
	second := livenessCount(t, h.live)
	if second <= first {
		t.Fatalf("liveness %d then %d", first, second)
	}
	h.advance(t, h.heartbeat)
	third := livenessCount(t, h.live)
	if third <= second {
		t.Fatalf("liveness %d then %d", second, third)
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestMaxActiveBoundsFetch(t *testing.T) {
	hold := newHold(true)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Agent.MaxActive = 2
	}, hold)
	for _, id := range []string{"job-a", "job-b", "job-c"} {
		h.publish(t, testJob(t, id, msg.LaneNormal))
	}
	got := map[string]bool{}
	for range 2 {
		got[hold.waitStart(t)] = true
	}
	select {
	case id := <-hold.started:
		t.Fatalf("started %s with no free slot", id)
	case <-time.After(150 * time.Millisecond):
	}
	hold.release <- struct{}{}
	got[hold.waitStart(t)] = true
	if len(got) != 3 || !got["job-a"] || !got["job-b"] || !got["job-c"] {
		t.Fatalf("starts %v", got)
	}
	close(hold.release)
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestWeightedFetchServesEveryLane(t *testing.T) {
	h := newMem(t, nil, Sleep{})
	h.publish(t, testJob(t, "job-high", msg.LaneHigh))
	h.publish(t, testJob(t, "job-normal", msg.LaneNormal))
	h.publish(t, testJob(t, "job-low", msg.LaneLow))
	h.waitResult(t, "job-high")
	h.waitResult(t, "job-normal")
	h.waitResult(t, "job-low")
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 3 {
		t.Fatalf("results %+v", h.q.Results())
	}
	h.fetchNone(t)
}

func TestPinnedLaneLeavesTheOthers(t *testing.T) {
	h := newMem(t, nil, Sleep{}, WithLane(msg.LaneNormal))
	h.publish(t, testJob(t, "job-high", msg.LaneHigh))
	h.publish(t, testJob(t, "job-normal", msg.LaneNormal))
	h.waitResult(t, "job-normal")
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 1 || h.q.Results()[0].TransferID != "job-normal" {
		t.Fatalf("results %+v", h.q.Results())
	}
	got := h.fetch(t, msg.LaneHigh)
	if got.Job().TransferID != "job-high" || got.NumDelivered() != 1 {
		t.Fatalf("high lane %s #%d", got.Job().TransferID, got.NumDelivered())
	}
	h.fetchNone(t)
}

func TestPendingIsNotPolledPerCompletion(t *testing.T) {
	const jobs = 20
	h := newMem(t, func(cfg *config.Config) {
		cfg.Agent.MaxActive = 4
		cfg.Agent.FetchBatch = 1
	}, Sleep{}, withPendingEvery(2*time.Second))
	for i := range jobs {
		h.publish(t, testJob(t, "job-"+strconv.Itoa(i), msg.LaneNormal))
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) && len(h.q.Results()) < jobs {
		time.Sleep(5 * time.Millisecond)
	}
	calls := h.trace.pending.Load()
	if len(h.q.Results()) != jobs {
		t.Fatalf("results %d, pending calls %d", len(h.q.Results()), calls)
	}
	if calls < 1 || int(calls) >= jobs {
		t.Fatalf("pending calls %d for %d jobs", calls, jobs)
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestHeartbeatExtendsLease(t *testing.T) {
	hold := newHold(false)
	h := newMem(t, nil, hold)
	h.publish(t, testJob(t, "job-beat", msg.LaneNormal))
	hold.waitStart(t)
	h.advance(t, h.heartbeat)
	h.advance(t, h.heartbeat)
	if hold.wasCanceled() {
		t.Fatal("fenced while heartbeats were accepted")
	}
	events := h.trace.events()
	oks := 0
	for _, ev := range events {
		if ev == "heartbeat-ok:job-beat" {
			oks++
		}
	}
	if oks < 2 {
		t.Fatalf("heartbeats %d, events %v", oks, events)
	}
	// One second inside the lease that the second heartbeat just extended.
	h.advance(t, h.ackWait-time.Second)
	if hold.wasCanceled() {
		t.Fatal("fenced inside the extended lease")
	}
	if err := h.finish(t); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseLostFencesWithoutResult(t *testing.T) {
	hold := newHold(false)
	h := newMem(t, nil, hold)
	h.trace.limitOneFetch()
	h.publish(t, testJob(t, "job-lost", msg.LaneNormal))
	hold.waitStart(t)
	// Jump past AckWait in one step so no heartbeat lands while the lease
	// is still held. memq then reports the lease lost.
	h.advance(t, h.ackWait+time.Millisecond)
	hold.waitCancel(t)
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("fenced job published %+v", h.q.Results())
	}
	for _, ev := range h.trace.events() {
		if strings.HasPrefix(ev, "publish:") || strings.HasPrefix(ev, "ack:") {
			t.Fatalf("settled a fenced job: %v", h.trace.events())
		}
	}
	got := h.fetch(t, msg.LaneNormal)
	if got.Job().TransferID != "job-lost" || got.NumDelivered() != 2 {
		t.Fatalf("redelivery %s #%d", got.Job().TransferID, got.NumDelivered())
	}
}

func TestHeartbeatFailureFencesBeforeExpiry(t *testing.T) {
	hold := newHold(false)
	h := newMem(t, nil, hold)
	h.trace.failHB.Store(true)
	h.trace.limitOneFetch()
	h.publish(t, testJob(t, "job-gap", msg.LaneNormal))
	hold.waitStart(t)
	// Two intervals stay inside AckWait-30s. The third lands on it.
	window := h.ackWait - config.LeaseAbortMargin
	h.advance(t, h.heartbeat)
	if hold.wasCanceled() {
		t.Fatal("fenced on the first missed heartbeat")
	}
	h.advance(t, h.heartbeat)
	if hold.wasCanceled() {
		t.Fatal("fenced before the fence window")
	}
	if h.clk.Now().Sub(createdAt) < window {
		h.advance(t, window-h.clk.Now().Sub(createdAt))
	}
	hold.waitCancel(t)
	if len(h.q.Results()) != 0 {
		t.Fatalf("results before stop %+v", h.q.Results())
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("fenced job published %+v", h.q.Results())
	}
	// The broker lease is still held: fencing at AckWait-30s did not ack
	// or nak. One millisecond short of the original deadline it is not
	// eligible; the next step hands it out again.
	h.mqClock.Advance(config.LeaseAbortMargin - time.Millisecond)
	h.fetchNone(t)
	h.mqClock.Advance(2 * time.Millisecond)
	got := h.fetch(t, msg.LaneNormal)
	if got.Job().TransferID != "job-gap" || got.NumDelivered() != 2 {
		t.Fatalf("redelivery %s #%d", got.Job().TransferID, got.NumDelivered())
	}
}

func TestFencedResultIsDropped(t *testing.T) {
	late := &lateResult{
		started: make(chan struct{}),
		gone:    make(chan struct{}, 1),
		finish:  make(chan struct{}, 1),
	}
	h := newMem(t, nil, late)
	t.Cleanup(func() {
		select {
		case late.finish <- struct{}{}:
		default:
		}
	})
	h.trace.limitOneFetch()
	h.publish(t, testJob(t, "job-late", msg.LaneNormal))
	late.waitStart(t)
	h.advance(t, h.ackWait+time.Millisecond)
	late.waitStartGone(t)
	late.finish <- struct{}{}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("published after fence %+v", h.q.Results())
	}
}

func TestDrainFinishesInFlightWork(t *testing.T) {
	hold := newHold(true)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Agent.DrainTimeout = config.Duration(2 * time.Minute)
	}, hold)
	h.publish(t, testJob(t, "job-drain", msg.LaneNormal))
	hold.waitStart(t)
	h.cancel()
	h.waitDrain(t)
	if hold.wasCanceled() {
		t.Fatal("drain aborted the job before the deadline")
	}
	hold.release <- struct{}{}
	if err := h.wait(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 1 || h.q.Results()[0].TransferID != "job-drain" {
		t.Fatalf("results %+v", h.q.Results())
	}
	assertOrder(t, h.trace.events(), "publish:job-drain", "ack:job-drain")
	for _, ev := range h.trace.events() {
		if strings.HasPrefix(ev, "nak:") {
			t.Fatalf("naked a finished drain: %v", h.trace.events())
		}
	}
	h.fetchNone(t)
}

func TestDrainStopsFetching(t *testing.T) {
	hold := newHold(true)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Agent.MaxActive = 2
		cfg.Agent.FetchBatch = 1
		cfg.Agent.DrainTimeout = config.Duration(2 * time.Minute)
	}, hold)
	h.publish(t, testJob(t, "job-held", msg.LaneNormal))
	if got := hold.waitStart(t); got != "job-held" {
		t.Fatalf("started %s", got)
	}
	h.cancel()
	h.waitDrain(t)
	h.publish(t, testJob(t, "job-late", msg.LaneNormal))
	select {
	case id := <-hold.started:
		t.Fatalf("fetched %s during drain", id)
	case <-time.After(150 * time.Millisecond):
	}
	hold.release <- struct{}{}
	if err := h.wait(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 1 || h.q.Results()[0].TransferID != "job-held" {
		t.Fatalf("results %+v", h.q.Results())
	}
	got := h.fetch(t, msg.LaneNormal)
	if got.Job().TransferID != "job-late" || got.NumDelivered() != 1 {
		t.Fatalf("late job %s #%d", got.Job().TransferID, got.NumDelivered())
	}
}

func TestDrainHeartbeatsUntilDeadline(t *testing.T) {
	hold := newHold(false)
	h := newMem(t, func(cfg *config.Config) {
		// Shorter than AckWait, so the deadline tick still holds the lease
		// the drain heartbeat just extended.
		cfg.Agent.DrainTimeout = config.Duration(time.Minute)
	}, hold)
	h.publish(t, testJob(t, "job-live", msg.LaneNormal))
	hold.waitStart(t)
	h.cancel()
	h.waitDrain(t)
	h.advance(t, h.heartbeat)
	if hold.wasCanceled() {
		t.Fatal("aborted on the first drain heartbeat")
	}
	if !h.trace.hasPrefix("heartbeat-ok:") {
		t.Fatalf("no heartbeat during drain: %v", h.trace.events())
	}
	before := livenessCount(t, h.live)
	h.advance(t, h.heartbeat)
	hold.waitCancel(t)
	if livenessCount(t, h.live) <= before {
		t.Fatal("liveness did not move during drain")
	}
	if err := h.wait(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("published an aborted job %+v", h.q.Results())
	}
	if !h.trace.hasPrefix("nak:job-live") {
		t.Fatalf("not released: %v", h.trace.events())
	}
	got := h.fetch(t, msg.LaneNormal)
	if got.Job().TransferID != "job-live" || got.NumDelivered() != 2 {
		t.Fatalf("handoff %s #%d", got.Job().TransferID, got.NumDelivered())
	}
}

func TestHandoffOnDrainDeadline(t *testing.T) {
	hold := newHold(false)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Agent.MaxActive = 1
		cfg.Agent.DrainTimeout = config.Duration(time.Minute)
	}, hold)
	h.publish(t, testJob(t, "job-hand", msg.LaneNormal))
	h.publish(t, testJob(t, "job-queued", msg.LaneNormal))
	hold.waitStart(t)
	h.cancel()
	h.waitDrain(t)
	h.advance(t, time.Minute)
	hold.waitCancel(t)
	if err := h.wait(t); err != nil {
		t.Fatal(err)
	}
	if len(h.q.Results()) != 0 {
		t.Fatalf("results %+v", h.q.Results())
	}
	if !h.trace.hasPrefix("nak:job-hand") {
		t.Fatalf("events %v", h.trace.events())
	}
	// Nak(0) is ahead of work that was never delivered.
	first := h.fetch(t, msg.LaneNormal)
	second := h.fetch(t, msg.LaneNormal)
	if first.Job().TransferID != "job-hand" || first.NumDelivered() != 2 {
		t.Fatalf("first %s #%d", first.Job().TransferID, first.NumDelivered())
	}
	if second.Job().TransferID != "job-queued" || second.NumDelivered() != 1 {
		t.Fatalf("second %s #%d", second.Job().TransferID, second.NumDelivered())
	}
}

func TestHeldJobKeepsLease(t *testing.T) {
	hold := newHold(true)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Limits.PerLink = 1
		cfg.Limits.HoldingQueue = 4
		cfg.Agent.FetchBatch = 1
	}, hold)
	h.publish(t, testJob(t, "job-run", msg.LaneNormal))
	if got := hold.waitStart(t); got != "job-run" {
		t.Fatalf("started %s", got)
	}
	h.publish(t, testJob(t, "job-wait", msg.LaneNormal))
	waitCond(t, func() bool { return h.sup.limits.Waiting() == 1 })
	select {
	case id := <-hold.started:
		t.Fatalf("held job %s entered the executor", id)
	case <-time.After(150 * time.Millisecond):
	}
	h.advance(t, h.heartbeat)
	h.advance(t, h.heartbeat)
	oks := 0
	for _, ev := range h.trace.events() {
		if ev == "heartbeat-ok:job-wait" {
			oks++
		}
	}
	if oks < 2 {
		t.Fatalf("held heartbeats %d, events %v", oks, h.trace.events())
	}
	hold.release <- struct{}{}
	if got := hold.waitStart(t); got != "job-wait" {
		t.Fatalf("after the slot freed, started %s", got)
	}
	close(hold.release)
}

func TestSaturatedLinkDoesNotBlockOtherLink(t *testing.T) {
	hold := newHold(true)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Limits.PerLink = 1
		cfg.Limits.HoldingQueue = 4
		cfg.Agent.MaxActive = 4
		cfg.Agent.FetchBatch = 1
	}, hold)
	h.publish(t, testJob(t, "job-a", msg.LaneNormal))
	if got := hold.waitStart(t); got != "job-a" {
		t.Fatalf("started %s", got)
	}
	h.publish(t, testJob(t, "job-a2", msg.LaneNormal))
	waitCond(t, func() bool { return h.sup.limits.Waiting() == 1 })
	h.publish(t, testJobAt(t, "job-b", msg.LaneNormal, "davs://se3.example/atlas/file", "davs://se4.example/atlas/file"))
	if got := hold.waitStart(t); got != "job-b" {
		t.Fatalf("started %s, want job-b ahead of the saturated link", got)
	}
	select {
	case id := <-hold.started:
		t.Fatalf("started %s while link A was still full", id)
	case <-time.After(150 * time.Millisecond):
	}
	close(hold.release)
}

func TestFullHoldingQueueStopsFetch(t *testing.T) {
	hold := newHold(false)
	h := newMem(t, func(cfg *config.Config) {
		cfg.Limits.PerLink = 1
		cfg.Limits.HoldingQueue = 1
		cfg.Agent.MaxActive = 4
		cfg.Agent.FetchBatch = 8
		cfg.Agent.DrainTimeout = config.Duration(time.Minute)
	}, hold)
	h.publish(t, testJob(t, "job-a", msg.LaneNormal))
	if got := hold.waitStart(t); got != "job-a" {
		t.Fatalf("started %s", got)
	}
	h.publish(t, testJob(t, "job-a2", msg.LaneNormal))
	waitCond(t, func() bool { return h.sup.limits.Full() })
	h.publish(t, testJob(t, "job-a3", msg.LaneNormal))
	// Two ticks force the fetch loop to run again after the publish.
	h.advance(t, h.heartbeat)
	h.advance(t, h.heartbeat)
	time.Sleep(150 * time.Millisecond)
	h.sup.mu.Lock()
	n := len(h.sup.jobs)
	h.sup.mu.Unlock()
	if n != 2 {
		t.Fatalf("in flight %d, want 2 while the holding queue is full", n)
	}
	if err := h.finish(t); err != nil {
		t.Fatal(err)
	}
	var third queue.Delivery
	for range 3 {
		got := h.fetch(t, msg.LaneNormal)
		if got.Job().TransferID == "job-a3" {
			third = got
		}
	}
	if third == nil || third.NumDelivered() != 1 {
		if third == nil {
			t.Fatal("job-a3 was not left on the broker")
		}
		t.Fatalf("job-a3 delivery %d, want 1", third.NumDelivered())
	}
}

func waitCond(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

type holdExec struct {
	started  chan string
	canceled chan string
	release  chan struct{}
	flag     atomic.Bool
}

func newHold(releasable bool) *holdExec {
	h := &holdExec{
		started:  make(chan string, 8),
		canceled: make(chan string, 8),
	}
	if releasable {
		h.release = make(chan struct{})
	}
	return h
}

func (h *holdExec) Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
	select {
	case h.started <- a.Job.TransferID:
	case <-ctx.Done():
		h.markCanceled(a.Job.TransferID)
		return nil, ctx.Err()
	}
	select {
	case <-ctx.Done():
		h.markCanceled(a.Job.TransferID)
		return nil, ctx.Err()
	case <-h.release:
		return successResult(a)
	}
}

func (h *holdExec) markCanceled(id string) {
	h.flag.Store(true)
	select {
	case h.canceled <- id:
	default:
	}
}

func (h *holdExec) waitStart(t *testing.T) string {
	t.Helper()
	select {
	case id := <-h.started:
		return id
	case <-time.After(5 * time.Second):
		t.Fatal("executor did not start")
	}
	return ""
}

func (h *holdExec) waitCancel(t *testing.T) {
	t.Helper()
	select {
	case <-h.canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("executor was not cancelled")
	}
}

func (h *holdExec) wasCanceled() bool {
	return h.flag.Load()
}

// lateResult waits until the test releases it, then returns DONE even
// when the context is already cancelled.
type lateResult struct {
	started chan struct{}
	gone    chan struct{}
	finish  chan struct{}
	once    sync.Once
}

func (l *lateResult) waitStart(t *testing.T) {
	t.Helper()
	select {
	case <-l.started:
	case <-time.After(5 * time.Second):
		t.Fatal("late executor did not start")
	}
}

func (l *lateResult) waitStartGone(t *testing.T) {
	t.Helper()
	select {
	case <-l.gone:
	case <-time.After(5 * time.Second):
		t.Fatal("late executor did not observe cancel")
	}
}

func (l *lateResult) Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
	l.once.Do(func() { close(l.started) })
	<-ctx.Done()
	select {
	case l.gone <- struct{}{}:
	default:
	}
	<-l.finish
	return successResult(a)
}

type memHarness struct {
	t         *testing.T
	q         *memq.Queue
	mqClock   *memq.Clock
	clk       *manualClock
	trace     *traceBroker
	sup       *Supervisor
	live      string
	heartbeat time.Duration
	ackWait   time.Duration
	drainFor  time.Duration
	started   chan struct{}
	beats     chan struct{}
	drained   chan struct{}
	cancel    context.CancelFunc
	errCh     chan error
	once      sync.Once
	err       error
}

func newMem(t *testing.T, edit func(*config.Config), exec Executor, opts ...Option) *memHarness {
	t.Helper()
	cfg := testConfig(t)
	if edit != nil {
		edit(cfg)
	}
	start := createdAt
	mqClock := memq.NewClock(start)
	clk := newManualClock(start)
	ackWait := time.Duration(cfg.JetStream.Consumer.AckWait)
	q := memq.New(memq.Options{Clock: mqClock, AckWait: ackWait, MaxDeliver: 5})
	trace := &traceBroker{Broker: q}
	started := make(chan struct{})
	beats := make(chan struct{}, 8)
	drained := make(chan struct{}, 1)
	options := []Option{withClock(clk), withStarted(started), withBeat(beats), withDrain(drained)}
	options = append(options, opts...)
	sup, err := New(*cfg, trace, exec, options...)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &memHarness{
		t:         t,
		q:         q,
		mqClock:   mqClock,
		clk:       clk,
		trace:     trace,
		sup:       sup,
		live:      cfg.Agent.LivenessFile,
		heartbeat: time.Duration(cfg.Agent.HeartbeatInterval),
		ackWait:   ackWait,
		drainFor:  time.Duration(cfg.Agent.DrainTimeout),
		started:   started,
		beats:     beats,
		drained:   drained,
		cancel:    cancel,
		errCh:     make(chan error, 1),
	}
	go func() { h.errCh <- sup.Run(ctx) }()
	t.Cleanup(func() {
		if err := h.stop(t); err != nil {
			t.Errorf("stop: %v", err)
		}
		if err := q.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	return h
}

func (h *memHarness) publish(t *testing.T, job *msg.TransferJob) {
	t.Helper()
	if err := h.q.PublishJob(context.Background(), job); err != nil {
		t.Fatalf("publish %s: %v", job.TransferID, err)
	}
}

func (h *memHarness) advance(t *testing.T, d time.Duration) {
	t.Helper()
	h.mqClock.Advance(d)
	h.clk.Advance(d)
	select {
	case <-h.beats:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat did not finish")
	}
}

func (h *memHarness) waitDrain(t *testing.T) {
	t.Helper()
	select {
	case <-h.drained:
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not start")
	}
}

func (h *memHarness) wait(t *testing.T) error {
	t.Helper()
	h.once.Do(func() {
		select {
		case h.err = <-h.errCh:
		case <-time.After(5 * time.Second):
			h.err = errors.New("agent test: supervisor did not return")
		}
	})
	if h.err != nil && h.err.Error() == "agent test: supervisor did not return" {
		t.Fatal(h.err)
	}
	return h.err
}

func (h *memHarness) stop(t *testing.T) error {
	t.Helper()
	h.cancel()
	return h.wait(t)
}

// finish cancels Run and moves the manual clock to the drain deadline so a
// job still in flight is aborted. stop is enough when nothing is running:
// the loop returns as soon as it notices the cancellation.
func (h *memHarness) finish(t *testing.T) error {
	t.Helper()
	h.cancel()
	h.waitDrain(t)
	h.advance(t, h.drainFor)
	return h.wait(t)
}

func (h *memHarness) waitResult(t *testing.T, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range h.q.Results() {
			if r.TransferID == id {
				return
			}
		}
		if h.trace.hasPrefix("ack:" + id) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("result %s missing, events %v", id, h.trace.events())
}

func (h *memHarness) waitEvent(t *testing.T, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(h.trace.events(), want) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("event %s missing, events %v", want, h.trace.events())
}

func (h *memHarness) fetch(t *testing.T, lane msg.Lane) queue.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := h.q.Fetch(ctx, lane, 1)
	if err != nil {
		t.Fatalf("fetch %s: %v", lane, err)
	}
	if len(got) != 1 {
		t.Fatalf("fetch %s: %d jobs", lane, len(got))
	}
	return got[0]
}

func (h *memHarness) fetchNone(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	got, err := h.q.Fetch(ctx, msg.LaneNormal, 1)
	if err == nil && len(got) > 0 {
		t.Fatalf("fetch: got %s", got[0].Job().TransferID)
	}
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("fetch: %v", err)
	}
}

type traceBroker struct {
	queue.Broker
	mu          sync.Mutex
	order       []string
	failHB      atomic.Bool
	failPublish atomic.Bool
	publishLeft atomic.Int32
	ackLeft     atomic.Int32
	limited     atomic.Bool
	left        atomic.Int32
	pending     atomic.Int32
}

func (b *traceBroker) limitOneFetch() {
	b.left.Store(1)
	b.limited.Store(true)
}

func (b *traceBroker) Pending(ctx context.Context) (queue.LanePending, error) {
	b.pending.Add(1)
	return b.Broker.Pending(ctx)
}

func (b *traceBroker) Fetch(ctx context.Context, lane msg.Lane, n int) ([]queue.Delivery, error) {
	if b.limited.Load() && b.left.Add(-1) < 0 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	got, err := b.Broker.Fetch(ctx, lane, n)
	if b.limited.Load() && len(got) == 0 && err != nil {
		// An idle probe of an empty lane must not consume the one
		// fetch this test allows for the job under test.
		b.left.Add(1)
	}
	if err != nil {
		return nil, err
	}
	out := make([]queue.Delivery, len(got))
	for i, d := range got {
		out[i] = &traceDel{Delivery: d, b: b}
	}
	return out, nil
}

func (b *traceBroker) PublishResult(ctx context.Context, result *msg.TransferResult) error {
	id := ""
	if result != nil {
		id = result.TransferID
	}
	b.record("publish:" + id)
	if b.failPublish.Load() {
		return errors.New("agent test: publish failed")
	}
	if b.publishLeft.Load() > 0 {
		b.publishLeft.Add(-1)
		return errors.New("nats: stalled with too many outstanding async published messages")
	}
	return b.Broker.PublishResult(ctx, result)
}

func (b *traceBroker) record(ev string) {
	b.mu.Lock()
	b.order = append(b.order, ev)
	b.mu.Unlock()
}

func (b *traceBroker) events() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.order...)
}

func (b *traceBroker) hasPrefix(prefix string) bool {
	for _, ev := range b.events() {
		if strings.HasPrefix(ev, prefix) {
			return true
		}
	}
	return false
}

type traceDel struct {
	queue.Delivery
	b *traceBroker
}

func (d *traceDel) InProgress(ctx context.Context) error {
	id := d.Job().TransferID
	if d.b.failHB.Load() {
		d.b.record("heartbeat-fail:" + id)
		return errors.New("agent test: heartbeat failed")
	}
	err := d.Delivery.InProgress(ctx)
	if err != nil {
		d.b.record("heartbeat-err:" + id)
		return err
	}
	d.b.record("heartbeat-ok:" + id)
	return nil
}

func (d *traceDel) Ack(ctx context.Context) error {
	d.b.record("ack:" + d.Job().TransferID)
	if d.b.ackLeft.Load() > 0 {
		d.b.ackLeft.Add(-1)
		return context.DeadlineExceeded
	}
	return d.Delivery.Ack(ctx)
}

func (d *traceDel) Nak(ctx context.Context, delay time.Duration) error {
	d.b.record("nak:" + d.Job().TransferID)
	return d.Delivery.Nak(ctx, delay)
}

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.Agent.ID = "rta-test"
	cfg.Agent.MaxActive = 4
	cfg.Agent.FetchBatch = 8
	cfg.Agent.HeartbeatInterval = config.Duration(30 * time.Second)
	cfg.Agent.DrainTimeout = config.Duration(time.Hour)
	cfg.Agent.LivenessFile = filepath.Join(t.TempDir(), "live")
	cfg.JetStream.Consumer.AckWait = config.Duration(120 * time.Second)
	return &cfg
}

func testJobAt(t *testing.T, id string, lane msg.Lane, src, dst string) *msg.TransferJob {
	t.Helper()
	job := testJob(t, id, lane)
	job.Sources[0].URL = src
	job.Destination.URL = dst
	return job
}

func testJob(t *testing.T, id string, lane msg.Lane) *msg.TransferJob {
	t.Helper()
	priority := int64(3)
	if lane == msg.LaneHigh {
		priority = 5
	}
	if lane == msg.LaneLow {
		priority = 1
	}
	job, err := msg.NewTransferJob(&msg.TransferJob{
		TransferID: id,
		RequestID:  requestID,
		Attempt:    1,
		VO:         "atlas",
		Activity:   "Production Input",
		Priority:   priority,
		Lane:       lane,
		CreatedAt:  createdAt,
		ExpiresAt:  createdAt.Add(12 * time.Hour),
		Sources: []msg.Endpoint{{
			URL:   sourceURL,
			RSE:   "SITE_A_DATADISK",
			RSEID: "11111111-1111-4111-8111-111111111111",
			Token: "src-token",
		}},
		Destination: msg.Endpoint{
			URL:   destURL,
			RSE:   "SITE_B_DATADISK",
			RSEID: "22222222-2222-4222-8222-222222222222",
			Token: "dst-token",
		},
		File: msg.File{
			Scope:     "mc23",
			Name:      "file.root",
			Size:      10,
			Checksums: map[string]string{"adler32": "0a1b2c3d"},
		},
		Options: msg.Options{
			ChecksumMode:     msg.ChecksumBoth,
			ChecksumAlgo:     "adler32",
			Overwrite:        true,
			CreateParent:     true,
			CleanupOnFailure: true,
			CopyMode:         msg.CopyPull,
			Streams:          1,
			IPPreference:     msg.PreferAny,
		},
		Metadata: json.RawMessage(`{"q":"a"}`),
	})
	if err != nil {
		t.Fatalf("job %s: %v", id, err)
	}
	return job
}

func successResult(a Assignment) (*msg.TransferResult, error) {
	started := a.Job.CreatedAt.Add(time.Second)
	meta := append(json.RawMessage(nil), a.Job.Metadata...)
	if len(meta) == 0 {
		meta = json.RawMessage(`{}`)
	}
	return msg.NewTransferResult(&msg.TransferResult{
		TransferID:    a.Job.TransferID,
		RequestID:     a.Job.RequestID,
		Attempt:       a.Job.Attempt,
		AgentID:       a.AgentID,
		Delivery:      1,
		State:         msg.StatusDone,
		SourceURLUsed: a.Job.Sources[0].URL,
		CopyModeUsed:  a.Job.Options.CopyMode,
		SubmittedAt:   a.Job.CreatedAt,
		StartedAt:     started,
		FinishedAt:    started.Add(time.Second),
		Bytes:         a.Job.File.Size,
		Metadata:      meta,
	}, []string{a.Job.Sources[0].URL})
}

func livenessCount(t *testing.T, path string) uint64 {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: path is the test's temp liveness file
	if err != nil {
		t.Fatalf("liveness: %v", err)
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		t.Fatalf("liveness %q", data)
	}
	n, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		t.Fatalf("liveness %q: %v", data, err)
	}
	return n
}

func assertOrder(t *testing.T, events []string, first, second string) {
	t.Helper()
	i, j := -1, -1
	for n, ev := range events {
		if i < 0 && ev == first {
			i = n
		}
		if ev == second {
			j = n
		}
	}
	if i < 0 || j < 0 || i > j {
		t.Fatalf("%s before %s, events %v", first, second, events)
	}
}
