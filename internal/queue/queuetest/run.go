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

	// AckWait is the lease the broker was configured with.
	// Advance must move broker time by d, not by less.
	AckWait time.Duration

	// MaxDeliver is the delivery cap the broker was configured with.
	MaxDeliver int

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
	// RequestToken waits until ctx ends.
	SetTokenHandler func(func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error))

	// Close releases the broker. Run calls it when the subtest finishes.
	Close func()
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
		env.Advance == nil || env.Results == nil || env.SetTokenHandler == nil || env.Close == nil {
		t.Fatal("queuetest: incomplete env")
	}
	if env.AckWait <= 0 || env.MaxDeliver < 1 {
		t.Fatalf("queuetest: AckWait %s MaxDeliver %d", env.AckWait, env.MaxDeliver)
	}
}
