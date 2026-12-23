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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/lanes"
	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestNewRejectsBadLimits(t *testing.T) {
	if _, err := New(config.Limits{PerHost: -1, HoldingQueue: 1}); err == nil {
		t.Fatal("negative per_host accepted")
	}
	if _, err := New(config.Limits{PerLink: -1, HoldingQueue: 1}); err == nil {
		t.Fatal("negative per_link accepted")
	}
	if _, err := New(config.Limits{}); err == nil {
		t.Fatal("zero holding queue accepted")
	}
	k, err := New(config.Limits{HoldingQueue: 1})
	if err != nil {
		t.Fatal(err)
	}
	if k.Full() {
		t.Fatal("empty gate reported full")
	}
}

func TestUnlimitedNeverQueues(t *testing.T) {
	k := newKeyed(t, config.Limits{HoldingQueue: 2})
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			p, err := k.Acquire(t.Context(), Target{Hosts: []string{"h"}, Link: "a -> b"}, nil, nil)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			p.Release(context.Background())
		})
	}
	wg.Wait()
	if k.Waiting() != 0 || k.Full() {
		t.Fatalf("waiting %d full %v", k.Waiting(), k.Full())
	}
}

func TestLinkCapIsNeverExceeded(t *testing.T) {
	const capN = 3
	const total = 40
	k := newKeyed(t, config.Limits{PerLink: capN, HoldingQueue: total})
	peak := holdPeak(t, k, total, func(int) Target {
		return Target{Link: "se1 -> se2"}
	})
	if peak != capN {
		t.Fatalf("peak concurrency %d, want %d", peak, capN)
	}
	if k.LinkInUse("se1 -> se2") != 0 || k.Waiting() != 0 {
		t.Fatalf("in use %d waiting %d", k.LinkInUse("se1 -> se2"), k.Waiting())
	}
}

func TestHostCapIsNeverExceeded(t *testing.T) {
	const capN = 2
	const total = 30
	// Each job has its own link, so only the shared destination host binds.
	k := newKeyed(t, config.Limits{PerHost: capN, HoldingQueue: total})
	peak := holdPeak(t, k, total, func(i int) Target {
		return Target{Hosts: []string{"src", "dst"}, Link: "src -> dst-" + strconv.Itoa(i)}
	})
	if peak != capN {
		t.Fatalf("peak host concurrency %d, want %d", peak, capN)
	}
	if k.HostInUse("dst") != 0 {
		t.Fatalf("host still in use %d", k.HostInUse("dst"))
	}
}

func TestBothCapsBindTogether(t *testing.T) {
	// Link cap 1 is tighter than the host cap, so one link stays at 1
	// even though the host would allow 4.
	k := newKeyed(t, config.Limits{PerHost: 4, PerLink: 1, HoldingQueue: 16})
	peak := holdPeak(t, k, 12, func(int) Target {
		return Target{Hosts: []string{"src", "dst"}, Link: "src -> dst"}
	})
	if peak != 1 {
		t.Fatalf("peak %d, want 1", peak)
	}
}

func TestHeldJobIsHeartbeated(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 4})
	held, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release(context.Background())
	lease := &countingLease{}
	got := make(chan *Permit, 1)
	errc := make(chan error, 1)
	go func() {
		p, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, lease, nil)
		if err != nil {
			errc <- err
			return
		}
		got <- p
	}()
	waitUntil(t, func() bool { return k.Waiting() == 1 })
	for range 3 {
		if err := k.Beat(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if n := lease.n.Load(); n != 3 {
		t.Fatalf("heartbeats %d, want 3 while still waiting", n)
	}
	select {
	case <-got:
		t.Fatal("waiter was granted while the link was full")
	default:
	}
	held.Release(context.Background())
	var permit *Permit
	select {
	case permit = <-got:
	case err := <-errc:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("waiter was not granted")
	}
	if err := k.Beat(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := lease.n.Load(); n != 3 {
		t.Fatalf("heartbeats %d after grant, want 3", n)
	}
	permit.Release(context.Background())
}

func TestSaturatedLinkDoesNotBlockAnother(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 4})
	holdA, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holdA.Release(context.Background())

	started := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		p, err := k.Acquire(context.Background(), Target{Link: "a -> b"}, nil, nil)
		if err != nil {
			return
		}
		defer p.Release(context.Background())
		close(started)
	})
	t.Cleanup(wg.Wait)
	waitUntil(t, func() bool { return k.Waiting() == 1 })

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	holdB, err := k.Acquire(ctx, Target{Link: "c -> d"}, nil, nil)
	if err != nil {
		t.Fatalf("link B waited behind saturated link A: %v", err)
	}
	holdB.Release(context.Background())
	select {
	case <-started:
		t.Fatal("link A waiter ran while A was still held")
	default:
	}
	if k.Waiting() != 1 {
		t.Fatalf("waiting %d, want the link A job still queued", k.Waiting())
	}
}

func TestSaturatedHostDoesNotBlockAnother(t *testing.T) {
	k := newKeyed(t, config.Limits{PerHost: 1, PerLink: 4, HoldingQueue: 4})
	hold, err := k.Acquire(t.Context(), Target{Hosts: []string{"dst-a"}, Link: "src -> dst-a"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())

	var wg sync.WaitGroup
	wg.Go(func() {
		p, err := k.Acquire(context.Background(), Target{Hosts: []string{"dst-a"}, Link: "other -> dst-a"}, nil, nil)
		if err != nil {
			return
		}
		p.Release(context.Background())
	})
	t.Cleanup(wg.Wait)
	waitUntil(t, func() bool { return k.Waiting() == 1 })

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other, err := k.Acquire(ctx, Target{Hosts: []string{"dst-b"}, Link: "src -> dst-b"}, nil, nil)
	if err != nil {
		t.Fatalf("free host waited behind a saturated host: %v", err)
	}
	other.Release(context.Background())
}

func TestHoldingQueueFull(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 2})
	hold, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			p, err := k.Acquire(context.Background(), Target{Link: "a -> b"}, nil, nil)
			if err != nil {
				return
			}
			p.Release(context.Background())
		})
	}
	t.Cleanup(wg.Wait)
	waitUntil(t, func() bool { return k.Waiting() == 2 && k.Full() })

	start := time.Now()
	_, err = k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if !errors.Is(err, ErrFull) {
		t.Fatalf("third waiter: %v", err)
	}
	if k.Vacant() != 0 {
		t.Fatalf("vacant %d, want 0", k.Vacant())
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatal("ErrFull blocked")
	}
	// A link that fits is not rejected just because the queue is full.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other, err := k.Acquire(ctx, Target{Link: "c -> d"}, nil, nil)
	if err != nil {
		t.Fatalf("free link rejected while the queue was full: %v", err)
	}
	other.Release(context.Background())

	roomCtx, roomCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer roomCancel()
	if err := k.Room(roomCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Room on a full queue: %v", err)
	}
}

func TestRoomWaitsUntilASlotFrees(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 1})
	hold, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())
	queued := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		p, err := k.Acquire(context.Background(), Target{Link: "a -> b"}, nil, func() { close(queued) })
		if err != nil {
			return
		}
		p.Release(context.Background())
	})
	t.Cleanup(wg.Wait)
	select {
	case <-queued:
	case <-time.After(2 * time.Second):
		t.Fatal("job was not queued")
	}
	roomCtx, roomCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer roomCancel()
	if err := k.Room(roomCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Room on a full queue: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- k.Room(context.Background())
	}()
	hold.Release(context.Background())
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Room did not return after the queue opened")
	}
	if k.Full() {
		t.Fatal("queue still full")
	}
}

func TestAcquireRespectsCancel(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 2})
	hold, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := k.Acquire(ctx, Target{Link: "a -> b"}, nil, nil)
		errc <- err
	}()
	waitUntil(t, func() bool { return k.Waiting() == 1 })
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not unblock Acquire")
	}
	if k.Waiting() != 0 || k.Full() {
		t.Fatalf("waiting %d full %v after cancel", k.Waiting(), k.Full())
	}
	if k.LinkInUse("a -> b") != 1 {
		t.Fatalf("in use %d, cancel took a slot", k.LinkInUse("a -> b"))
	}

	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	if _, err := k.Acquire(done, Target{Link: "c -> d"}, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("already cancelled: %v", err)
	}
	if _, err := k.Acquire(nilContext(), Target{}, nil, nil); err == nil {
		t.Fatal("nil context accepted")
	}
	if err := k.Room(nilContext()); err == nil {
		t.Fatal("Room accepted a nil context")
	}
	roomCtx, roomCancel := context.WithCancel(context.Background())
	roomCancel()
	if err := k.Room(roomCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Room: %v", err)
	}
}

func TestRoomRespectsCancel(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 1})
	hold, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		p, err := k.Acquire(context.Background(), Target{Link: "a -> b"}, nil, nil)
		if err != nil {
			return
		}
		p.Release(context.Background())
	})
	t.Cleanup(wg.Wait)
	waitUntil(t, func() bool { return k.Full() })

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- k.Room(ctx) }()
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Room cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not unblock Room")
	}
}

func TestSameLinkIsFIFO(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 4})
	hold, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())
	const n = 3
	got := make(chan int, n)
	for i := range n {
		waitUntil(t, func() bool { return k.Waiting() == i })
		go func(id int) {
			p, err := k.Acquire(context.Background(), Target{Link: "a -> b"}, nil, nil)
			if err != nil {
				return
			}
			got <- id
			p.Release(context.Background())
		}(i)
	}
	waitUntil(t, func() bool { return k.Waiting() == n })
	hold.Release(context.Background())
	var order []int
	for range n {
		select {
		case id := <-got:
			order = append(order, id)
		case <-time.After(2 * time.Second):
			t.Fatalf("order so far %v", order)
		}
	}
	for i, id := range order {
		if id != i {
			t.Fatalf("order %v, want FIFO", order)
		}
	}
}

func TestDoubleReleaseDropsTheSlotOnce(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 2})
	p, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p.Release(context.Background())
	p.Release(context.Background())
	if k.LinkInUse("a -> b") != 0 {
		t.Fatalf("in use %d", k.LinkInUse("a -> b"))
	}
	var nilPermit *Permit
	nilPermit.Release(context.Background())
}

func TestBeatJoinsHeartbeatErrors(t *testing.T) {
	k := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 2})
	hold, err := k.Acquire(t.Context(), Target{Link: "a -> b"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		_, err := k.Acquire(context.Background(), Target{Link: "a -> b"}, errLease{}, nil)
		if err != nil && !errors.Is(err, context.Canceled) {
			return
		}
	})
	t.Cleanup(wg.Wait)
	waitUntil(t, func() bool { return k.Waiting() == 1 })
	err = k.Beat(t.Context())
	if err == nil || err.Error() != "limits test: heartbeat failed" {
		t.Fatalf("Beat: %v", err)
	}
	// The waiter stays queued. Beat does not drop it.
	if k.Waiting() != 1 {
		t.Fatalf("waiting %d", k.Waiting())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := k.Beat(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Beat: %v", err)
	}
	if err := k.Beat(nilContext()); err == nil {
		t.Fatal("nil context accepted")
	}
}

func TestDuplicateHostTakesOneSlot(t *testing.T) {
	k := newKeyed(t, config.Limits{PerHost: 1, HoldingQueue: 2})
	p, err := k.Acquire(t.Context(), Target{Hosts: []string{"h", "h", ""}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if k.HostInUse("h") != 1 {
		t.Fatalf("in use %d, want one slot for a repeated host", k.HostInUse("h"))
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := k.Acquire(ctx, Target{Hosts: []string{"h"}}, nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second claim: %v", err)
	}
	p.Release(context.Background())
	if k.HostInUse("h") != 0 {
		t.Fatalf("in use %d after release", k.HostInUse("h"))
	}
}

func TestCapsArePerGate(t *testing.T) {
	// Without a Fleet, each gate keeps its own semaphore. Production
	// installs a Fleet so the configured cap is shared.
	a := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 2})
	b := newKeyed(t, config.Limits{PerLink: 1, HoldingQueue: 2})
	target := Target{Link: "a -> b", Lane: msg.LaneNormal}
	pa, err := a.Acquire(t.Context(), target, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := b.Acquire(t.Context(), target, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if a.LinkInUse("a -> b") != 1 || b.LinkInUse("a -> b") != 1 {
		t.Fatalf("in use a=%d b=%d, want 1 and 1", a.LinkInUse("a -> b"), b.LinkInUse("a -> b"))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := a.Acquire(ctx, target, nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second claim on a: %v", err)
	}
	pa.Release(context.Background())
	pb.Release(context.Background())
}

func TestLaneAwareDrain(t *testing.T) {
	const capN = 100
	floor := capN * 10 / 100
	k := newKeyed(t, config.Limits{PerLink: capN, HoldingQueue: capN * 4})
	holds := make([]*Permit, 0, capN)
	for range capN {
		p, err := k.Acquire(t.Context(), Target{Link: "a -> b", Lane: msg.LaneHigh}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		holds = append(holds, p)
	}
	waiters := make([]*Waiter, 0, capN*3)
	for _, lane := range []msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow} {
		for range capN {
			_, w, err := k.Begin(t.Context(), Target{Link: "a -> b", Lane: lane}, nil)
			if err != nil || w == nil {
				t.Fatalf("begin %s: %v", lane, err)
			}
			waiters = append(waiters, w)
		}
	}
	// A saturated link must not head-of-line block a different link,
	// even when the oldest waiter on the saturated link is high and a
	// low waiter is queued behind it.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other, err := k.Acquire(ctx, Target{Link: "c -> d", Lane: msg.LaneLow}, nil, nil)
	if err != nil {
		t.Fatalf("other link waited behind a full link: %v", err)
	}
	other.Release(context.Background())

	seen := make(map[*Waiter]struct{}, len(waiters))
	active := [3]int{capN, 0, 0}
	got := [3]int{}
	for _, p := range holds {
		lowQueued := false
		for _, w := range waiters {
			if _, ok := seen[w]; ok {
				continue
			}
			if w.target.Lane == msg.LaneLow {
				lowQueued = true
				break
			}
		}
		beforeLow := active[2]
		p.Release(context.Background())
		w := newlyGranted(waiters, seen)
		if w == nil {
			t.Fatalf("release granted nobody at %v", active)
		}
		seen[w] = struct{}{}
		idx := lanes.Index(w.target.Lane)
		active[0]--
		active[idx]++
		got[idx]++
		if lowQueued && beforeLow < floor && w.target.Lane != msg.LaneLow {
			t.Fatalf("granted %s while low %d is below floor %d", w.target.Lane, beforeLow, floor)
		}
	}
	if len(seen) != capN {
		t.Fatalf("granted %d, want %d", len(seen), capN)
	}
	// 60/30/10 of 100, within ±5 percentage points (5 slots).
	want := [3]int{60, 30, 10}
	for i, n := range got {
		if n < want[i]-5 || n > want[i]+5 {
			t.Fatalf("drained %v, want %v ±5", got, want)
		}
	}
	if got[2] < floor {
		t.Fatalf("low %d below floor %d", got[2], floor)
	}
	for _, w := range waiters {
		if w.granted {
			w.permit.Release(context.Background())
		}
	}
}

func newlyGranted(all []*Waiter, seen map[*Waiter]struct{}) *Waiter {
	for _, w := range all {
		if !w.granted {
			continue
		}
		if _, ok := seen[w]; ok {
			continue
		}
		return w
	}
	return nil
}

type countingLease struct {
	n atomic.Int32
}

func (c *countingLease) Heartbeat(context.Context) error {
	c.n.Add(1)
	return nil
}

type errLease struct{}

func (errLease) Heartbeat(context.Context) error {
	return errors.New("limits test: heartbeat failed")
}

func newKeyed(t *testing.T, lim config.Limits) *Keyed {
	t.Helper()
	k, err := New(lim)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// holdPeak runs total claims of the same shape and returns the highest
// number that held a permit at once. The extras stay queued until the
// cap is observed, then everyone is released.
func holdPeak(t *testing.T, k *Keyed, total int, target func(int) Target) int32 {
	t.Helper()
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })

	var running atomic.Int32
	var peak atomic.Int32
	var wg sync.WaitGroup
	for i := range total {
		wg.Go(func() {
			p, err := k.Acquire(context.Background(), target(i), nil, nil)
			if err != nil {
				t.Errorf("acquire: %v", err)
				return
			}
			n := running.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			<-release
			running.Add(-1)
			p.Release(context.Background())
		})
	}
	waitUntil(t, func() bool {
		return k.Waiting() == total-int(peak.Load()) && peak.Load() > 0 && running.Load() == peak.Load()
	})
	got := peak.Load()
	once.Do(func() { close(release) })
	wg.Wait()
	return got
}

// nilContext is a nil context for the rejection checks. The nil is
// returned from here so the call site is not a nil literal.
func nilContext() context.Context { return nil }

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met")
}
