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
	"errors"
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

func testAck(t *testing.T, env *Env) {
	job := sampleJob(t, "job-ack", msg.LaneNormal, 3)
	publish(t, env, job)
	d := fetchOne(t, env.Broker, msg.LaneNormal)
	if d.NumDelivered() != 1 {
		t.Fatalf("delivered %d, want 1", d.NumDelivered())
	}
	if d.Job().TransferID != job.TransferID || string(d.Job().Sources[0].Token) != sourceToken {
		t.Fatalf("job %s token %q", d.Job().TransferID, string(d.Job().Sources[0].Token))
	}
	if string(d.Job().Metadata) != `{"q":"a<b&c"}` {
		t.Fatalf("metadata %s", d.Job().Metadata)
	}
	if string(d.Job().Destination.Token) != destToken {
		t.Fatalf("destination token %q", string(d.Job().Destination.Token))
	}
	ack(t, d)
	if err := d.Ack(context.Background()); !errors.Is(err, queue.ErrSettled) {
		t.Fatalf("second ack: %v, want settled", err)
	}
	env.Advance(env.AckWait * 2)
	fetchNone(t, env, msg.LaneNormal)
}

func testNakDelay(t *testing.T, env *Env) {
	ctx := context.Background()
	publish(t, env, sampleJob(t, "job-nak", msg.LaneNormal, 3))
	d := fetchOne(t, env.Broker, msg.LaneNormal)
	// A positive delay on attempts 1, 2, and 3. Attempt 1 waits exactly
	// delay. Later attempts wait delay+BackOff[rdc]-BackOff[0].
	delay := env.AckWait
	for attempt := uint64(1); attempt <= 3; attempt++ {
		if d.NumDelivered() != attempt {
			t.Fatalf("attempt %d delivered %d", attempt, d.NumDelivered())
		}
		if err := d.Nak(ctx, delay); err != nil {
			t.Fatalf("nak %d: %v", attempt, err)
		}
		if err := d.Ack(ctx); !errors.Is(err, queue.ErrSettled) {
			t.Fatalf("ack after nak %d: %v", attempt, err)
		}
		wait := env.NakWait(delay, attempt)
		if wait <= leaseSlack {
			t.Fatalf("nak wait %s is inside the slack", wait)
		}
		env.Advance(wait - leaseSlack)
		fetchNone(t, env, msg.LaneNormal)
		env.Advance(2 * leaseSlack)
		d = fetchOne(t, env.Broker, msg.LaneNormal)
		if d.Job().TransferID != "job-nak" {
			t.Fatalf("redelivery %s", d.Job().TransferID)
		}
	}
	if d.NumDelivered() != 4 {
		t.Fatalf("after three naks delivered %d", d.NumDelivered())
	}
	ack(t, d)
}

func testRedeliveryOrder(t *testing.T, env *Env) {
	ctx := context.Background()
	publish(t, env, sampleJob(t, "job-retry-a", msg.LaneNormal, 3))
	publish(t, env, sampleJob(t, "job-retry-b", msg.LaneNormal, 3))
	publish(t, env, sampleJob(t, "job-retry-c", msg.LaneNormal, 3))
	publish(t, env, sampleJob(t, "job-retry-d", msg.LaneNormal, 3))
	a := fetchOne(t, env.Broker, msg.LaneNormal)
	b := fetchOne(t, env.Broker, msg.LaneNormal)
	c := fetchOne(t, env.Broker, msg.LaneNormal)
	if a.Job().TransferID != "job-retry-a" || b.Job().TransferID != "job-retry-b" || c.Job().TransferID != "job-retry-c" {
		t.Fatalf("fetched %s %s %s", a.Job().TransferID, b.Job().TransferID, c.Job().TransferID)
	}
	// Plain NAKs append. The oldest due retry is served first, and the
	// job that was never delivered stays behind all three.
	if err := a.Nak(ctx, 0); err != nil {
		t.Fatalf("nak a: %v", err)
	}
	if err := b.Nak(ctx, 0); err != nil {
		t.Fatalf("nak b: %v", err)
	}
	if err := c.Nak(ctx, 0); err != nil {
		t.Fatalf("nak c: %v", err)
	}
	for _, id := range []string{"job-retry-a", "job-retry-b", "job-retry-c"} {
		got := fetchOne(t, env.Broker, msg.LaneNormal)
		if got.Job().TransferID != id || got.NumDelivered() != 2 {
			t.Fatalf("due retry %s #%d, want %s #2", got.Job().TransferID, got.NumDelivered(), id)
		}
		ack(t, got)
	}
	fresh := fetchOne(t, env.Broker, msg.LaneNormal)
	if fresh.Job().TransferID != "job-retry-d" || fresh.NumDelivered() != 1 {
		t.Fatalf("fresh after retries %s #%d", fresh.Job().TransferID, fresh.NumDelivered())
	}
	ack(t, fresh)

	publish(t, env, sampleJob(t, "job-retry-e", msg.LaneNormal, 3))
	publish(t, env, sampleJob(t, "job-retry-f", msg.LaneNormal, 3))
	expired := fetchOne(t, env.Broker, msg.LaneNormal)
	if expired.Job().TransferID != "job-retry-e" {
		t.Fatalf("expiry first %s", expired.Job().TransferID)
	}
	env.Advance(env.AttemptWait(1) + leaseSlack)
	redelivered := fetchOne(t, env.Broker, msg.LaneNormal)
	if redelivered.Job().TransferID != "job-retry-e" || redelivered.NumDelivered() != 2 {
		t.Fatalf("expiry redelivery %s #%d", redelivered.Job().TransferID, redelivered.NumDelivered())
	}
	fresh = fetchOne(t, env.Broker, msg.LaneNormal)
	if fresh.Job().TransferID != "job-retry-f" {
		t.Fatalf("fresh after expiry %s", fresh.Job().TransferID)
	}
	ack(t, redelivered)
	ack(t, fresh)
}

func testLeaseExpiry(t *testing.T, env *Env) {
	publish(t, env, sampleJob(t, "job-expire", msg.LaneHigh, 3))
	first := fetchOne(t, env.Broker, msg.LaneHigh)
	if first.NumDelivered() != 1 {
		t.Fatalf("delivered %d, want 1", first.NumDelivered())
	}
	env.Advance(env.AttemptWait(1) - leaseSlack)
	fetchNone(t, env, msg.LaneHigh)
	env.Advance(2 * leaseSlack)
	if err := first.InProgress(context.Background()); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("heartbeat after expiry: %v, want lease lost", err)
	}
	second := fetchOne(t, env.Broker, msg.LaneHigh)
	if second.Job().TransferID != "job-expire" || second.NumDelivered() != 2 {
		t.Fatalf("redelivery %s #%d", second.Job().TransferID, second.NumDelivered())
	}
	if err := first.Ack(context.Background()); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale ack: %v, want lease lost", err)
	}
	ack(t, second)
	env.Advance(env.AttemptWait(2))
	fetchNone(t, env, msg.LaneHigh)
}

func testHeartbeat(t *testing.T, env *Env) {
	ctx := context.Background()
	publish(t, env, sampleJob(t, "job-beat", msg.LaneNormal, 3))
	d := fetchOne(t, env.Broker, msg.LaneNormal)
	// Still leased just before the boundary, then the heartbeat refreshes
	// this attempt's window (BackOff[rdc], not a longer AckWait).
	for attempt := uint64(1); attempt <= 2; attempt++ {
		if d.NumDelivered() != attempt {
			t.Fatalf("heartbeat attempt %d delivered %d", attempt, d.NumDelivered())
		}
		window := env.AttemptWait(attempt)
		if window <= leaseSlack {
			t.Fatalf("window %s is inside the slack", window)
		}
		env.Advance(window - leaseSlack)
		if err := d.InProgress(ctx); err != nil {
			t.Fatalf("heartbeat %d: %v", attempt, err)
		}
		env.Advance(window - leaseSlack)
		fetchNone(t, env, msg.LaneNormal)
		env.Advance(2 * leaseSlack)
		next := fetchOne(t, env.Broker, msg.LaneNormal)
		if next.Job().TransferID != "job-beat" || next.NumDelivered() != attempt+1 {
			t.Fatalf("after heartbeat %s #%d", next.Job().TransferID, next.NumDelivered())
		}
		if err := d.Ack(ctx); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("old ack %d: %v", attempt, err)
		}
		d = next
	}
	ack(t, d)
}

func testTerm(t *testing.T, env *Env) {
	publish(t, env, sampleJob(t, "job-term", msg.LaneLow, 3))
	d := fetchOne(t, env.Broker, msg.LaneLow)
	if err := d.Term(context.Background()); err != nil {
		t.Fatalf("term: %v", err)
	}
	if err := d.InProgress(context.Background()); !errors.Is(err, queue.ErrSettled) {
		t.Fatalf("heartbeat after term: %v, want settled", err)
	}
	env.Advance(env.AckWait * 3)
	fetchNone(t, env, msg.LaneLow)
}

func testMaxDeliver(t *testing.T, env *Env) {
	ctx := context.Background()
	publish(t, env, sampleJob(t, "job-max-nak", msg.LaneNormal, 3))
	var last queue.Delivery
	for i := 1; i <= env.MaxDeliver; i++ {
		d := fetchOne(t, env.Broker, msg.LaneNormal)
		if d.NumDelivered() != uint64(i) {
			t.Fatalf("nak path delivery %d, want %d", d.NumDelivered(), i)
		}
		last = d
		if i < env.MaxDeliver {
			if err := d.Nak(ctx, 0); err != nil {
				t.Fatalf("nak %d: %v", i, err)
			}
		}
	}
	if err := last.Nak(ctx, 0); err != nil {
		t.Fatalf("nak at cap: %v", err)
	}
	fetchNone(t, env, msg.LaneNormal)

	publish(t, env, sampleJob(t, "job-max-expire", msg.LaneNormal, 3))
	for i := 1; i <= env.MaxDeliver; i++ {
		d := fetchOne(t, env.Broker, msg.LaneNormal)
		if d.Job().TransferID != "job-max-expire" || d.NumDelivered() != uint64(i) {
			t.Fatalf("expiry path %s #%d, want job-max-expire #%d", d.Job().TransferID, d.NumDelivered(), i)
		}
		env.Advance(env.AttemptWait(uint64(i)) + leaseSlack)
	}
	fetchNone(t, env, msg.LaneNormal)
}
