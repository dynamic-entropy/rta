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
	"errors"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

func TestProgressDoesNotExtendLeaseUntilConfirm(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	provisionLayout(t, js, []time.Duration{time.Second, 2 * time.Second}, time.Hour)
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
	job := testJob(t, "job-progress", msg.LaneNormal)
	if err := b.PublishJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	got, err := b.Fetch(ctx, msg.LaneNormal, 1)
	if err != nil || len(got) != 1 {
		t.Fatalf("fetch: %v", err)
	}
	d, ok := got[0].(*delivery)
	if !ok {
		t.Fatalf("delivery %T", got[0])
	}
	before := d.deadline
	time.Sleep(600 * time.Millisecond)
	if err := d.Progress(ctx); err != nil {
		t.Fatal(err)
	}
	if !d.deadline.Equal(before) {
		t.Fatal("Progress extended the local lease before the flush")
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Confirm(); err != nil {
		t.Fatal(err)
	}
	if !d.deadline.After(before) {
		t.Fatal("Confirm did not extend the local lease")
	}
	// Past the original 1s lease, still inside the refreshed one.
	time.Sleep(600 * time.Millisecond)
	if err := d.Ack(ctx); err != nil {
		t.Fatalf("ack after confirmed heartbeat: %v", err)
	}
	if err := d.InProgress(ctx); !errors.Is(err, queue.ErrSettled) {
		t.Fatalf("heartbeat after ack: %v", err)
	}
}
