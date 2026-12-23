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

package limits

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestFleetCapIsShared(t *testing.T) {
	fleet := NewMemoryFleet(0, 2, time.Minute)
	t.Cleanup(func() { _ = fleet.Close() })
	a := fleetGate(t, fleet, "a", 2)
	b := fleetGate(t, fleet, "b", 2)
	target := Target{Link: "a -> b", Lane: msg.LaneNormal}

	pa, err := a.Acquire(t.Context(), target, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := b.Acquire(t.Context(), target, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fleet.Count("a -> b") != 2 {
		t.Fatalf("fleet count %d", fleet.Count("a -> b"))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if _, err := a.Acquire(ctx, target, nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("third claim: %v", err)
	}
	pa.Release(context.Background())
	pc, err := b.Acquire(t.Context(), target, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	pb.Release(context.Background())
	pc.Release(context.Background())
	if fleet.Count("a -> b") != 0 {
		t.Fatalf("after release %d", fleet.Count("a -> b"))
	}
}

func TestFleetExpiryReclaimsSlot(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	fleet := NewMemoryFleet(0, 1, time.Second)
	fleet.SetClock(func() time.Time { return time.Unix(0, now.Load()) })
	t.Cleanup(func() { _ = fleet.Close() })

	target := Target{Link: "src -> dst"}
	if err := fleet.TryAcquire(t.Context(), "job-1", "dead", target); err != nil {
		t.Fatal(err)
	}
	if err := fleet.TryAcquire(t.Context(), "job-2", "live", target); !errors.Is(err, ErrFleetFull) {
		t.Fatalf("live claim while held: %v", err)
	}
	now.Add(int64(2 * time.Second))
	if err := fleet.TryAcquire(t.Context(), "job-2", "live", target); err != nil {
		t.Fatal(err)
	}
	if fleet.Count("src -> dst") != 1 {
		t.Fatalf("count %d", fleet.Count("src -> dst"))
	}
}

func TestFleetReleaseIgnoresTakeover(t *testing.T) {
	fleet := NewMemoryFleet(0, 1, time.Minute)
	t.Cleanup(func() { _ = fleet.Close() })
	target := Target{Link: "src -> dst"}
	if err := fleet.TryAcquire(t.Context(), "job-1", "old", target); err != nil {
		t.Fatal(err)
	}
	if err := fleet.TryAcquire(t.Context(), "job-1", "new", target); err != nil {
		t.Fatal(err)
	}
	if err := fleet.Release(t.Context(), "job-1", "old", target); err != nil {
		t.Fatal(err)
	}
	if fleet.Count("src -> dst") != 1 {
		t.Fatalf("takeover lost the slot: %d", fleet.Count("src -> dst"))
	}
	if err := fleet.Refresh(t.Context(), "job-1", "new", target); err != nil {
		t.Fatal(err)
	}
}

func TestFleetHoldingQueueWaits(t *testing.T) {
	fleet := NewMemoryFleet(0, 1, time.Minute)
	t.Cleanup(func() { _ = fleet.Close() })
	k := fleetGate(t, fleet, "solo", 1)
	target := Target{Link: "a -> b", Lane: msg.LaneNormal}
	held, err := k.Acquire(t.Context(), target, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var beat atomic.Int32
	queued := make(chan struct{})
	done := make(chan *Permit, 1)
	go func() {
		p, err := k.Acquire(context.Background(), target, beatLease{n: &beat}, func() { close(queued) })
		if err != nil {
			t.Errorf("wait: %v", err)
			done <- nil
			return
		}
		done <- p
	}()
	select {
	case <-queued:
	case <-time.After(2 * time.Second):
		t.Fatal("waiter did not queue")
	}
	if k.Waiting() != 1 {
		t.Fatalf("waiting %d", k.Waiting())
	}
	if err := k.Beat(t.Context()); err != nil {
		t.Fatal(err)
	}
	if beat.Load() != 1 {
		t.Fatalf("heartbeats %d", beat.Load())
	}
	held.Release(context.Background())
	select {
	case p := <-done:
		if p == nil {
			t.Fatal("waiter failed")
		}
		p.Release(context.Background())
	case <-time.After(2 * time.Second):
		t.Fatal("waiter was not granted")
	}
}

func TestFleetConcurrentCap(t *testing.T) {
	const capN = 4
	fleet := NewMemoryFleet(0, capN, time.Minute)
	t.Cleanup(func() { _ = fleet.Close() })
	gates := []*Keyed{
		fleetGate(t, fleet, "a", capN),
		fleetGate(t, fleet, "b", capN),
	}
	var peak atomic.Int64
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			k := gates[i%len(gates)]
			p, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			n := int64(fleet.Count("a -> b"))
			if n > int64(capN) {
				t.Errorf("count %d exceeds cap %d", n, capN)
			}
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			p.Release(context.Background())
		}(i)
	}
	wg.Wait()
	if peak.Load() > int64(capN) {
		t.Fatalf("peak %d exceeds cap %d", peak.Load(), capN)
	}
}

func fleetGate(t *testing.T, fleet Fleet, agent string, hold int) *Keyed {
	t.Helper()
	k, err := New(config.Limits{PerLink: 1, HoldingQueue: hold + 8})
	if err != nil {
		t.Fatal(err)
	}
	k.SetFleet(fleet, agent)
	return k
}

type beatLease struct{ n *atomic.Int32 }

func (b beatLease) Heartbeat(context.Context) error {
	b.n.Add(1)
	return nil
}
