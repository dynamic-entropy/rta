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

package queuetest

import (
	"context"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// Env is one broker plus the producer-side operations the contract needs.
// Each subtest gets a fresh Env from the factory passed to Run.
type Env struct {
	// Broker is the implementation under test.
	Broker queue.Broker

	// AckWait is the lease used when BackOff is empty. When BackOff is
	// set it equals BackOff[0], because nats-server checkConfig forces
	// that and pedantic mode rejects anything else. Advance must move
	// broker time by d, not by less.
	AckWait time.Duration

	// BackOff is the automatic redelivery schedule. Index n-1 is the
	// lease for delivery n. Nil means every automatic lease is AckWait.
	// The design schedule is 30s, 2m, 5m.
	BackOff []time.Duration

	// MaxDeliver is the delivery cap the broker was configured with.
	MaxDeliver int

	// CancelTTL is how long a cancel tombstone lives. Advance(CancelTTL)
	// must surface a purge.
	CancelTTL time.Duration

	// EarlyMargin is how far before a deadline the contract still expects
	// the lease to be held. A fake clock can use a few milliseconds. A
	// real clock needs more, because Advance sleeps for at least that
	// long and can return late under parallel tests. A quarter of the
	// shortest window, and at least 250ms, is enough for a loaded runner.
	EarlyMargin time.Duration

	// PublishJob enqueues a job on the lane stored in the message.
	PublishJob func(ctx context.Context, job *msg.TransferJob) error

	// PutCancel stores a cancel tombstone. Watches already running must
	// observe it, and a watch started afterwards must observe it too.
	PutCancel func(ctx context.Context, cancel *msg.Cancel) error

	// Advance moves the broker's clock forward by d. A fake clock jumps.
	// A real broker sleeps for d. d is never negative.
	Advance func(d time.Duration)

	// Results returns results accepted by PublishResult, in publish order.
	Results func() []*msg.TransferResult

	// SetTokenHandler installs the token responder. A nil handler means
	// RequestToken returns ErrNoResponders.
	SetTokenHandler func(func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error))

	// WaitBlocked returns once a Fetch is parked with nothing ready.
	// It must not return before that Fetch has checked the lane. The
	// success path does not sleep.
	WaitBlocked func() error

	// Close releases the broker. Run calls it when the subtest finishes.
	Close func()
}

// AttemptWait is the lease for a job that has been handed out delivered
// times. It is BackOff[delivered-1] (checkPending's BackOff[rdc]), clamped
// to the last entry, or AckWait when BackOff is empty.
func (e *Env) AttemptWait(delivered uint64) time.Duration {
	if e == nil || len(e.BackOff) == 0 {
		if e == nil {
			return 0
		}
		return e.AckWait
	}
	idx := 0
	var n uint64 = 1
	for n < delivered && idx < len(e.BackOff)-1 {
		n++
		idx++
	}
	return e.BackOff[idx]
}

// NakWait is how long a positive Nak on that attempt stays ineligible.
// It is delay on the first delivery. On a later delivery it is
// delay+BackOff[rdc]-BackOff[0], which cannot be shorter than
// BackOff[rdc]-BackOff[0]. A zero delay is immediate and is not this
// formula. With no BackOff the wait is delay.
func (e *Env) NakWait(delay time.Duration, delivered uint64) time.Duration {
	if delay <= 0 {
		return 0
	}
	if e == nil || len(e.BackOff) == 0 {
		return delay
	}
	wait := delay + e.AttemptWait(delivered) - e.BackOff[0]
	if wait < 0 {
		return 0
	}
	return wait
}

// Run executes the broker contract. newEnv is called for each behaviour
// so tests do not share jobs, leases, or cancels.
func Run(t *testing.T, newEnv func(t *testing.T) *Env) {
	t.Helper()
	if newEnv == nil {
		t.Fatal("queuetest: nil env factory")
	}
	tests := []struct {
		name string
		fn   func(*testing.T, *Env)
	}{
		{name: "Ack", fn: testAck},
		{name: "NakDelay", fn: testNakDelay},
		{name: "DelayedNakOrder", fn: testDelayedNakOrder},
		{name: "RedeliveryOrder", fn: testRedeliveryOrder},
		{name: "LeaseExpiry", fn: testLeaseExpiry},
		{name: "Heartbeat", fn: testHeartbeat},
		{name: "Term", fn: testTerm},
		{name: "MaxDeliver", fn: testMaxDeliver},
		{name: "Lanes", fn: testLanes},
		{name: "CancelWatch", fn: testCancelWatch},
		{name: "CAS", fn: testCAS},
		{name: "RequestToken", fn: testRequestToken},
		{name: "ConcurrentConsumers", fn: testConcurrentConsumers},
		{name: "Publish", fn: testPublish},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			env := newEnv(t)
			requireEnv(t, env)
			t.Cleanup(env.Close)
			tt.fn(t, env)
		})
	}
}

func requireEnv(t *testing.T, env *Env) {
	t.Helper()
	if env == nil || env.Broker == nil || env.PublishJob == nil || env.PutCancel == nil ||
		env.Advance == nil || env.Results == nil || env.SetTokenHandler == nil ||
		env.WaitBlocked == nil || env.Close == nil {
		t.Fatal("queuetest: incomplete env")
	}
	if env.AckWait <= 0 || env.MaxDeliver < 1 || env.CancelTTL <= 0 || env.EarlyMargin <= 0 {
		t.Fatalf("queuetest: AckWait %s MaxDeliver %d CancelTTL %s EarlyMargin %s",
			env.AckWait, env.MaxDeliver, env.CancelTTL, env.EarlyMargin)
	}
	if env.EarlyMargin >= env.AckWait {
		t.Fatalf("queuetest: EarlyMargin %s must be inside AckWait %s", env.EarlyMargin, env.AckWait)
	}
	for _, step := range env.BackOff {
		if env.EarlyMargin >= step {
			t.Fatalf("queuetest: EarlyMargin %s must be inside backoff %s", env.EarlyMargin, step)
		}
	}
}
