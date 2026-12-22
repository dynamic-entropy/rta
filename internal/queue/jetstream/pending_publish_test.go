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

package jetstream

import (
	"context"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestPublishPendingFollowsMaxActive(t *testing.T) {
	if got := publishPending(1); got != publishPendingFloor {
		t.Fatalf("small max_active: %d", got)
	}
	if got := publishPending(20000); got != 20000 {
		t.Fatalf("ladder ceiling: %d", got)
	}
	if got := publishPending(publishPendingCap + 10); got != publishPendingCap {
		t.Fatalf("cap: %d", got)
	}
}

func TestJobRecordClearsOnAckAndSurvivesRedelivery(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	provisionLayout(t, js, []time.Duration{200 * time.Millisecond, 400 * time.Millisecond}, time.Hour)
	ctx := t.Context()
	b, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	job := testJob(t, "job-forget", msg.LaneNormal)
	if err := b.PublishJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	got, err := b.Fetch(ctx, msg.LaneNormal, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("fetch: %v %d", err, len(got))
	}
	if b.jobCount() != 1 {
		t.Fatalf("jobs after fetch %d", b.jobCount())
	}
	if err := got[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if b.jobCount() != 0 {
		t.Fatalf("jobs after ack %d", b.jobCount())
	}

	again := testJob(t, "job-redeliver", msg.LaneHigh)
	if err := b.PublishJob(ctx, again); err != nil {
		t.Fatal(err)
	}
	first, err := b.Fetch(ctx, msg.LaneHigh, 1)
	if err != nil || len(first) != 1 {
		t.Fatalf("first fetch: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	next, err := b.Fetch(waitCtx, msg.LaneHigh, 1)
	if err != nil || len(next) != 1 || next[0].NumDelivered() != 2 {
		t.Fatalf("redelivery: %v", err)
	}
	if err := first[0].Ack(ctx); err == nil {
		t.Fatal("stale ack succeeded")
	}
	if b.jobCount() != 1 {
		t.Fatalf("stale ack dropped the live job record: %d", b.jobCount())
	}
	if err := next[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if b.jobCount() != 0 {
		t.Fatalf("jobs after redelivery ack %d", b.jobCount())
	}
}
