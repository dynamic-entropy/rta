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
	fetchNone(t, env.Broker, msg.LaneNormal)
}

func testNakDelay(t *testing.T, env *Env) {
	publish(t, env, sampleJob(t, "job-nak", msg.LaneNormal, 3))
	d := fetchOne(t, env.Broker, msg.LaneNormal)
	if d.NumDelivered() != 1 {
		t.Fatalf("delivered %d, want 1", d.NumDelivered())
	}
	if err := d.Nak(context.Background(), env.AckWait); err != nil {
		t.Fatalf("nak: %v", err)
	}
	if err := d.Ack(context.Background()); !errors.Is(err, queue.ErrSettled) {
		t.Fatalf("ack after nak: %v, want settled", err)
	}
	fetchNone(t, env.Broker, msg.LaneNormal)
	env.Advance(env.AckWait / 2)
	fetchNone(t, env.Broker, msg.LaneNormal)
	env.Advance(env.AckWait / 2)
	again := fetchOne(t, env.Broker, msg.LaneNormal)
	if again.Job().TransferID != "job-nak" || again.NumDelivered() != 2 {
		t.Fatalf("redelivery %s #%d", again.Job().TransferID, again.NumDelivered())
	}
	ack(t, again)
}

func testLeaseExpiry(t *testing.T, env *Env) {
	publish(t, env, sampleJob(t, "job-expire", msg.LaneHigh, 3))
	first := fetchOne(t, env.Broker, msg.LaneHigh)
	if first.NumDelivered() != 1 {
		t.Fatalf("delivered %d, want 1", first.NumDelivered())
	}
	env.Advance(env.AckWait)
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
	env.Advance(env.AckWait)
	fetchNone(t, env.Broker, msg.LaneHigh)
}

func testHeartbeat(t *testing.T, env *Env) {
	publish(t, env, sampleJob(t, "job-beat", msg.LaneNormal, 3))
	d := fetchOne(t, env.Broker, msg.LaneNormal)
	env.Advance(env.AckWait / 2)
	if err := d.InProgress(context.Background()); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	env.Advance(env.AckWait / 2)
	fetchNone(t, env.Broker, msg.LaneNormal)
	env.Advance(env.AckWait)
	again := fetchOne(t, env.Broker, msg.LaneNormal)
	if again.NumDelivered() != 2 || again.Job().TransferID != "job-beat" {
		t.Fatalf("redelivery %s #%d", again.Job().TransferID, again.NumDelivered())
	}
	if err := d.Ack(context.Background()); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("old ack: %v, want lease lost", err)
	}
	ack(t, again)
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
	fetchNone(t, env.Broker, msg.LaneLow)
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
	fetchNone(t, env.Broker, msg.LaneNormal)

	publish(t, env, sampleJob(t, "job-max-expire", msg.LaneNormal, 3))
	for i := 1; i <= env.MaxDeliver; i++ {
		d := fetchOne(t, env.Broker, msg.LaneNormal)
		if d.Job().TransferID != "job-max-expire" || d.NumDelivered() != uint64(i) {
			t.Fatalf("expiry path %s #%d, want job-max-expire #%d", d.Job().TransferID, d.NumDelivered(), i)
		}
		env.Advance(env.AckWait)
	}
	fetchNone(t, env.Broker, msg.LaneNormal)
}
