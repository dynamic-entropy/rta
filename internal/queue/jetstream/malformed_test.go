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

	"github.com/nats-io/nats.go"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// A message that is not a job is removed, and the jobs pulled in the
// same batch still run on their first delivery.
func TestMalformedJobDoesNotHoldItsBatch(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	provisionLayout(t, js, []time.Duration{time.Second, 2 * time.Second}, time.Second)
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
	good := testJob(t, "good-1", msg.LaneNormal)
	if err := b.PublishJob(ctx, good); err != nil {
		t.Fatal(err)
	}
	stored := storedMsgs(t, js, streamJobs)
	bad := nats.NewMsg(stored[0].Subject)
	bad.Data = []byte("{not json")
	bad.Header.Set(nats.MsgIdHdr, "bad-1")
	if _, err := js.PublishMsg(ctx, bad); err != nil {
		t.Fatal(err)
	}
	if err := b.PublishJob(ctx, testJob(t, "good-2", msg.LaneNormal)); err != nil {
		t.Fatal(err)
	}

	got := map[string]uint64{}
	var malformed error
	deadline := time.Now().Add(5 * time.Second)
	for len(got) < 2 && time.Now().Before(deadline) {
		batch, err := b.Fetch(ctx, msg.LaneNormal, 10)
		if err != nil {
			malformed = err
		}
		for _, d := range batch {
			got[d.Job().TransferID] = d.NumDelivered()
			if err := d.Ack(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got["good-1"] != 1 || got["good-2"] != 1 {
		t.Fatalf("deliveries %v", got)
	}
	if !errors.Is(malformed, queue.ErrMalformed) {
		t.Fatalf("err %v, want ErrMalformed", malformed)
	}
	for len(storedMsgs(t, js, streamJobs)) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the malformed message is still stored")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
