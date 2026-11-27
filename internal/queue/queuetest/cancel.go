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
)

func testCancelWatch(t *testing.T, env *Env) {
	ctx := context.Background()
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
	got := nextCancel(t, ch)
	if got.TransferID != "job-a" || got.Reason != "rule deleted" {
		t.Fatalf("replay %+v", got)
	}

	if err := env.PutCancel(ctx, sampleCancel(t, "job-b", "user abort")); err != nil {
		t.Fatalf("put b: %v", err)
	}
	got = nextCancel(t, ch)
	if got.TransferID != "job-b" || got.Reason != "user abort" {
		t.Fatalf("live %+v", got)
	}
	if err := env.PutCancel(ctx, sampleCancel(t, "job-a", "superseded")); err != nil {
		t.Fatalf("put a2: %v", err)
	}
	got = nextCancel(t, ch)
	if got.TransferID != "job-a" || got.Reason != "superseded" {
		t.Fatalf("update %+v", got)
	}

	watch2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	ch2, err := env.Broker.WatchCancels(watch2)
	if err != nil {
		t.Fatalf("second watch: %v", err)
	}
	first := nextCancel(t, ch2)
	second := nextCancel(t, ch2)
	if first.TransferID != "job-a" || first.Reason != "superseded" || second.TransferID != "job-b" {
		t.Fatalf("snapshot %s %q then %s %q", first.TransferID, first.Reason, second.TransferID, second.Reason)
	}

	cancelWatch()
	waitWatchClose(t, ch)

	if cancelled, err := env.Broker.IsCancelled(ctx, "job-b"); err != nil || !cancelled {
		t.Fatalf("b still cancelled: %v %v", cancelled, err)
	}
	if cancelled, err := env.Broker.IsCancelled(ctx, "job-missing"); err != nil || cancelled {
		t.Fatalf("missing: cancelled %v err %v", cancelled, err)
	}
}

func nextCancel(t *testing.T, ch <-chan msg.Cancel) msg.Cancel {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case cancel, ok := <-ch:
		if !ok {
			t.Fatal("watch closed")
		}
		return cancel
	case <-timer.C:
		t.Fatal("timed out waiting for a cancel")
		return msg.Cancel{}
	}
}

func waitWatchClose(t *testing.T, ch <-chan msg.Cancel) {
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
