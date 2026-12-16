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

	"github.com/dynamic-entropy/rta/internal/queue"
)

func testCancelWatch(t *testing.T, env *Env) {
	ctx := context.Background()
	emptyCtx, cancelEmpty := context.WithCancel(ctx)
	empty, err := env.Broker.WatchCancels(emptyCtx)
	if err != nil {
		t.Fatalf("empty watch: %v", err)
	}
	if ev := nextEvent(t, empty); ev.Op != queue.CancelSnapshotDone {
		t.Fatalf("empty snapshot %+v", ev)
	}
	cancelEmpty()
	waitWatchClose(t, empty)

	if cancelled, err := env.Broker.IsCancelled(ctx, "job-a"); err != nil || cancelled {
		t.Fatalf("before put: cancelled %v err %v", cancelled, err)
	}
	if err := env.PutCancel(ctx, sampleCancel(t, "job-a", "rule deleted")); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if cancelled, err := env.Broker.IsCancelled(ctx, "job-a"); err != nil || !cancelled {
		t.Fatalf("after put: cancelled %v err %v", cancelled, err)
	}

	watchCtx, cancelWatch := context.WithCancel(ctx)
	ch, err := env.Broker.WatchCancels(watchCtx)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	snap := readSnapshot(t, ch)
	if len(snap) != 1 || snap["job-a"].Value == nil || snap["job-a"].Value.Reason != "rule deleted" {
		t.Fatalf("replay %+v", snap)
	}
	revA := snap["job-a"].Revision
	if revA == 0 {
		t.Fatal("put revision is 0")
	}

	if err := env.PutCancel(ctx, sampleCancel(t, "job-b", "user abort")); err != nil {
		t.Fatalf("put b: %v", err)
	}
	gotB := nextEvent(t, ch)
	if gotB.Op != queue.CancelPut || gotB.Key != "job-b" || gotB.Value == nil || gotB.Value.Reason != "user abort" {
		t.Fatalf("live b %+v", gotB)
	}
	if err := env.PutCancel(ctx, sampleCancel(t, "job-a", "superseded")); err != nil {
		t.Fatalf("put a2: %v", err)
	}
	gotA := nextEvent(t, ch)
	if gotA.Op != queue.CancelPut || gotA.Key != "job-a" || gotA.Value == nil || gotA.Value.Reason != "superseded" {
		t.Fatalf("update %+v", gotA)
	}
	if gotA.Revision <= revA {
		t.Fatalf("key revision %d then %d", revA, gotA.Revision)
	}

	watch2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	ch2, err := env.Broker.WatchCancels(watch2)
	if err != nil {
		t.Fatalf("second watch: %v", err)
	}
	again := readSnapshot(t, ch2)
	if again["job-a"].Value == nil || again["job-a"].Value.Reason != "superseded" || again["job-b"].Value == nil || again["job-b"].Value.Reason != "user abort" {
		t.Fatalf("snapshot %+v", again)
	}
	if len(again) != 2 {
		t.Fatalf("snapshot keys %d", len(again))
	}

	env.Advance(env.CancelTTL)
	purged := map[string]queue.CancelEvent{}
	for len(purged) < 2 {
		ev := nextEvent(t, ch)
		if ev.Op != queue.CancelPurge {
			t.Fatalf("after ttl %+v", ev)
		}
		if _, dup := purged[ev.Key]; dup {
			t.Fatalf("purged %s twice", ev.Key)
		}
		purged[ev.Key] = ev
	}
	if purged["job-a"].Revision <= gotA.Revision {
		t.Fatalf("purge revision %d, put %d", purged["job-a"].Revision, gotA.Revision)
	}
	if purged["job-a"].Value != nil || purged["job-b"].Value != nil {
		t.Fatal("purge carried a value")
	}
	if cancelled, err := env.Broker.IsCancelled(ctx, "job-a"); err != nil || cancelled {
		t.Fatalf("a after purge: %v %v", cancelled, err)
	}
	if cancelled, err := env.Broker.IsCancelled(ctx, "job-b"); err != nil || cancelled {
		t.Fatalf("b after purge: %v %v", cancelled, err)
	}
	if cancelled, err := env.Broker.IsCancelled(ctx, "job-missing"); err != nil || cancelled {
		t.Fatalf("missing: cancelled %v err %v", cancelled, err)
	}

	cancelWatch()
	waitWatchClose(t, ch)
}

func readSnapshot(t *testing.T, ch <-chan queue.CancelEvent) map[string]queue.CancelEvent {
	t.Helper()
	snap := map[string]queue.CancelEvent{}
	for {
		ev := nextEvent(t, ch)
		if ev.Op == queue.CancelSnapshotDone {
			if ev.Key != "" || ev.Revision != 0 || ev.Value != nil {
				t.Fatalf("snapshot marker %+v", ev)
			}
			return snap
		}
		if ev.Op != queue.CancelPut {
			t.Fatalf("snapshot op %v", ev.Op)
		}
		if _, ok := snap[ev.Key]; ok {
			t.Fatalf("snapshot repeated %s", ev.Key)
		}
		snap[ev.Key] = ev
	}
}

func nextEvent(t *testing.T, ch <-chan queue.CancelEvent) queue.CancelEvent {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("watch closed")
		}
		return ev
	case <-timer.C:
		t.Fatal("timed out waiting for a cancel event")
		return queue.CancelEvent{}
	}
}

func waitWatchClose(t *testing.T, ch <-chan queue.CancelEvent) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("watch did not close")
		}
	}
}
