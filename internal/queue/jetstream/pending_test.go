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
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

func TestLanePendingUsesNumPending(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	provisionLayout(t, js, []time.Duration{time.Second, 2 * time.Second}, time.Second)
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	ctx := t.Context()
	publish := func(id string, lane msg.Lane) {
		t.Helper()
		if err := b.PublishJob(ctx, testJob(t, id, lane)); err != nil {
			t.Fatal(err)
		}
	}
	publish("h1", msg.LaneHigh)
	publish("h2", msg.LaneHigh)
	publish("n1", msg.LaneNormal)
	publish("l1", msg.LaneLow)

	var got queue.LanePending
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err = b.Pending(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got == (queue.LanePending{High: 2, Normal: 1, Low: 1}) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pending %+v", got)
		}
		time.Sleep(20 * time.Millisecond)
	}
	batch, err := b.Fetch(ctx, msg.LaneHigh, 1)
	if err != nil || len(batch) != 1 {
		t.Fatalf("fetch %v len %d", err, len(batch))
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		got, err = b.Pending(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got.High == 1 && got.Normal == 1 && got.Low == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after fetch %+v", got)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := batch[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}
}
