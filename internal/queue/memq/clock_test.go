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

package memq

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

func TestLeaseBoundaryIsExact(t *testing.T) {
	t.Parallel()
	clk := NewClock(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
	const ackWait = time.Minute
	q := New(Options{Clock: clk, AckWait: ackWait, MaxDeliver: 5})
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	ctx := context.Background()
	if err := q.PublishJob(ctx, clockJob(t, "job-edge")); err != nil {
		t.Fatal(err)
	}
	if err := q.PublishJob(ctx, clockJob(t, "job-held")); err != nil {
		t.Fatal(err)
	}
	edge := mustFetch(t, q)
	held := mustFetch(t, q)
	clk.Advance(ackWait - time.Nanosecond)
	holdCtx, holdCancel := context.WithCancel(context.Background())
	holdErr := make(chan error, 1)
	go func() {
		_, err := q.Fetch(holdCtx, msg.LaneNormal, 1)
		holdErr <- err
	}()
	if err := q.waitBlocked(); err != nil {
		t.Fatal(err)
	}
	holdCancel()
	if err := <-holdErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("AckWait-1ns redelivered: %v", err)
	}
	if err := held.InProgress(ctx); err != nil {
		t.Fatalf("heartbeat at AckWait-1ns: %v", err)
	}
	clk.Advance(time.Nanosecond)
	redelivered := mustFetch(t, q)
	if redelivered.Job().TransferID != "job-edge" || redelivered.NumDelivered() != 2 {
		t.Fatalf("at AckWait got %s #%d", redelivered.Job().TransferID, redelivered.NumDelivered())
	}
	if err := edge.Ack(ctx); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale ack: %v", err)
	}
	if err := held.InProgress(ctx); err != nil {
		t.Fatalf("extended lease: %v", err)
	}
}

func TestBlockedFetchWakesOnAdvance(t *testing.T) {
	t.Parallel()
	clk := NewClock(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
	const ackWait = time.Minute
	q := New(Options{Clock: clk, AckWait: ackWait, MaxDeliver: 5})
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	ctx := context.Background()
	if err := q.PublishJob(ctx, clockJob(t, "job-wake")); err != nil {
		t.Fatal(err)
	}
	first := mustFetch(t, q)

	type fetched struct {
		n   uint64
		err error
	}
	done := make(chan fetched, 1)
	go func() {
		d, err := fetchFor(q, 2*time.Second)
		if err != nil {
			done <- fetched{err: err}
			return
		}
		done <- fetched{n: d.NumDelivered()}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for q.fetchWaiters() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("fetch did not block")
		}
		runtime.Gosched()
	}
	clk.Advance(ackWait)
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("woken fetch: %v", got.err)
		}
		if got.n != 2 {
			t.Fatalf("woken delivery %d, want 2", got.n)
		}
	case <-timer.C:
		t.Fatal("advance did not wake the blocked fetch")
	}
	if err := first.Ack(ctx); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale ack: %v", err)
	}
}

func TestCloseStopsWatch(t *testing.T) {
	t.Parallel()
	q := New(Options{AckWait: time.Second, MaxDeliver: 2})
	ctx := context.Background()
	cancel, err := msg.NewCancel(&msg.Cancel{
		TransferID: "job-close",
		RequestID:  "b4d2e8f0a1c2436590ab12cd34ef5678",
		Reason:     "shutdown",
		IssuedAt:   time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.PutCancel(ctx, cancel); err != nil {
		t.Fatal(err)
	}
	ch, err := q.WatchCancels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	waitClosed(t, ch)
	if _, err := q.Fetch(ctx, msg.LaneNormal, 1); !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("fetch after close: %v", err)
	}
	if _, err := q.Fetch(ctx, "nope", 1); !errors.Is(err, queue.ErrBadLane) {
		t.Fatalf("bad lane after close: %v", err)
	}
}

func TestRealClockLeaseWakesFetch(t *testing.T) {
	t.Parallel()
	const ackWait = 100 * time.Millisecond
	q := New(Options{AckWait: ackWait, MaxDeliver: 3})
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	ctx := context.Background()
	if err := q.PublishJob(ctx, clockJob(t, "job-wall")); err != nil {
		t.Fatal(err)
	}
	first := mustFetch(t, q)
	again := mustFetch(t, q)
	if again.Job().TransferID != "job-wall" || again.NumDelivered() != 2 {
		t.Fatalf("wall redelivery %s #%d", again.Job().TransferID, again.NumDelivered())
	}
	if err := first.Ack(ctx); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale ack: %v", err)
	}
	if err := again.Ack(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCloseDropsClockListener(t *testing.T) {
	t.Parallel()
	clk := NewClock(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
	q := New(Options{Clock: clk, AckWait: time.Second})
	if clk.listeners() != 1 {
		t.Fatalf("listeners %d", clk.listeners())
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if clk.listeners() != 0 {
		t.Fatalf("listeners after close %d", clk.listeners())
	}
	clk.Advance(time.Minute)
	ctx := context.Background()
	if _, err := q.Fetch(ctx, msg.LaneNormal, 1); !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("fetch after close: %v", err)
	}
	other := New(Options{Clock: clk, AckWait: time.Second})
	t.Cleanup(func() {
		if err := other.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	if clk.listeners() != 1 {
		t.Fatalf("listeners for the live queue %d", clk.listeners())
	}
}

func TestRejectsInvalidState(t *testing.T) {
	t.Parallel()
	q := New(Options{})
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	ctx := context.Background()
	_, err := q.SetState(ctx, "job-1", queue.State{})
	if err == nil {
		t.Fatal("empty state was stored")
	}
	_, err = q.SetState(ctx, "", queue.State{
		AgentID:   "agent",
		Lane:      msg.LaneNormal,
		State:     "copying",
		UpdatedAt: time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC),
	})
	if err == nil {
		t.Fatal("empty transfer id was stored")
	}
}

func clockJob(t *testing.T, id string) *msg.TransferJob {
	t.Helper()
	created := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	job, err := msg.NewTransferJob(&msg.TransferJob{
		TransferID: id,
		RequestID:  "b4d2e8f0a1c2436590ab12cd34ef5678",
		Attempt:    1,
		VO:         "atlas",
		Activity:   "Production Input",
		Priority:   3,
		Lane:       msg.LaneNormal,
		CreatedAt:  created,
		ExpiresAt:  created.Add(12 * time.Hour),
		Sources: []msg.Endpoint{{
			URL:   "davs://se1.example:443/atlas/file",
			RSE:   "SITE_A_DATADISK",
			RSEID: "11111111-1111-4111-8111-111111111111",
			Token: "src-token",
		}},
		Destination: msg.Endpoint{
			URL:   "davs://se2.example:443/atlas/file",
			RSE:   "SITE_B_DATADISK",
			RSEID: "22222222-2222-4222-8222-222222222222",
			Token: "dst-token",
		},
		File: msg.File{
			Scope:     "mc23",
			Name:      "file.root",
			Size:      10,
			Checksums: map[string]string{"adler32": "0a1b2c3d"},
		},
		Options: msg.Options{
			ChecksumMode:     msg.ChecksumBoth,
			ChecksumAlgo:     "adler32",
			Overwrite:        true,
			CreateParent:     true,
			CleanupOnFailure: true,
			CopyMode:         msg.CopyPull,
			Streams:          1,
			IPPreference:     msg.PreferAny,
		},
		Metadata: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func mustFetch(t *testing.T, q *Queue) queue.Delivery {
	t.Helper()
	d, err := fetchFor(q, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func fetchFor(q *Queue, d time.Duration) (queue.Delivery, error) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	got, err := q.Fetch(ctx, msg.LaneNormal, 1)
	if err != nil {
		return nil, err
	}
	if len(got) != 1 {
		return nil, errors.New("queue: fetch returned no job")
	}
	return got[0], nil
}

func waitClosed(t *testing.T, ch <-chan queue.CancelEvent) {
	t.Helper()
	timer := time.NewTimer(time.Second)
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
