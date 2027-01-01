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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/lanes"
	"github.com/dynamic-entropy/rta/internal/msg"
)

type fakeRates struct {
	mu    sync.Mutex
	links []LinkRate
}

func (f *fakeRates) LinkRates() []LinkRate {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]LinkRate(nil), f.links...)
}

func (f *fakeRates) set(links ...LinkRate) {
	f.mu.Lock()
	f.links = append([]LinkRate(nil), links...)
	f.mu.Unlock()
}

func siteTarget(src, dst string) Target {
	return Target{
		Hosts:  []string{src, dst},
		Link:   src + " -> " + dst,
		SrcRSE: src,
		DstRSE: dst,
		Lane:   msg.LaneNormal,
	}
}

func rateGate(t *testing.T, lim config.Limits, rates RateSource) *Keyed {
	t.Helper()
	if lim.HoldingQueue == 0 {
		lim.HoldingQueue = 8
	}
	k := newKeyed(t, lim)
	k.SetRates(rates)
	return k
}

func TestMaxInBpsHoldsTheSecondJob(t *testing.T) {
	rates := &fakeRates{}
	k := rateGate(t, config.Limits{MaxInBps: 1000, HoldingQueue: 4}, rates)
	first, err := k.Acquire(t.Context(), siteTarget("SRC", "DST"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release(context.Background())
	rates.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 1500})

	held := make(chan *Permit, 1)
	go func() {
		p, err := k.Acquire(context.Background(), siteTarget("SRC2", "DST"), nil, nil)
		if err != nil {
			return
		}
		held <- p
	}()
	waitUntil(t, func() bool { return k.Waiting() == 1 })
	select {
	case <-held:
		t.Fatal("second incoming job was admitted over max_in_bps")
	default:
	}
	rates.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 100, Measured: 1, Speed: 100})
	if err := k.RefreshRates(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-held:
		p.Release(context.Background())
	case <-time.After(2 * time.Second):
		t.Fatal("held incoming job was not admitted after throughput dropped")
	}
}

func TestMaxOutBpsHoldsTheSecondJob(t *testing.T) {
	rates := &fakeRates{}
	k := rateGate(t, config.Limits{MaxOutBps: 1000, HoldingQueue: 4}, rates)
	first, err := k.Acquire(t.Context(), siteTarget("SRC", "DST"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release(context.Background())
	rates.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 1500})

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if _, err := k.Acquire(ctx, siteTarget("SRC", "DST2"), nil, nil); err == nil {
		t.Fatal("second outgoing job was admitted over max_out_bps")
	}
	if k.Waiting() != 0 {
		t.Fatalf("waiting %d after cancel", k.Waiting())
	}
}

func TestMaxTotalBpsHoldsTheSecondJob(t *testing.T) {
	rates := &fakeRates{}
	k := rateGate(t, config.Limits{MaxTotalBps: 1000, HoldingQueue: 4}, rates)
	first, err := k.Acquire(t.Context(), siteTarget("SRC", "DST"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release(context.Background())
	rates.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 1500})

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if _, err := k.Acquire(ctx, siteTarget("OTHER", "SRC"), nil, nil); err == nil {
		t.Fatal("job was admitted over max_total_bps")
	}
}

// Sixty jobs arrive together. None has sent a marker, so the gate has to
// use the speed of earlier transfers, or probe when it knows none.
func TestBurstStaysUnderSiteCap(t *testing.T) {
	burst := func(rates *fakeRates) *Keyed {
		k := rateGate(t, config.Limits{MaxInBps: 1000, HoldingQueue: 60}, rates)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		for range 60 {
			go func() { _, _ = k.Acquire(ctx, siteTarget("SRC", "DST"), nil, nil) }()
		}
		waitUntil(t, func() bool { return k.Waiting()+k.SiteLoad("DST").InActive == 60 })
		return k
	}

	known := &fakeRates{}
	known.set(LinkRate{Src: "SRC", Dst: "DST", Speed: 100})
	if n := burst(known).SiteLoad("DST").InActive; n != 10 {
		t.Fatalf("admitted %d transfers of 100 B/s under a cap of 1000 B/s, want 10", n)
	}

	cold := &fakeRates{}
	k := burst(cold)
	if n := k.SiteLoad("DST").InActive; n != 1 {
		t.Fatalf("admitted %d transfers of unknown speed at once, want 1", n)
	}
	// The first marker of the first transfer arrives.
	cold.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 100, Measured: 1, Speed: 100})
	if err := k.RefreshRates(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := k.SiteLoad("DST").InActive; n != 10 {
		t.Fatalf("admitted %d after the speed was known, want 10", n)
	}
}

// Files too short to send a marker are measured when they end. The next
// ones take their place and must not be counted on top of them.
func TestShortTransfersReachTheSiteCap(t *testing.T) {
	load := SiteLoad{InBps: 900, InEnded: 900, InSpeed: 100, InActive: 9}
	if !siteAllows(config.SiteLimit{MaxInBps: 1000}, load, false, true, false) {
		t.Fatal("held at 900 of 1000 B/s")
	}
	load.InActive = 10
	if siteAllows(config.SiteLimit{MaxInBps: 1000}, load, false, true, false) {
		t.Fatal("admitted an eleventh transfer of 100 B/s")
	}
}

func TestIdleSiteIgnoresStaleThroughput(t *testing.T) {
	rates := &fakeRates{}
	rates.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 9000})
	k := rateGate(t, config.Limits{MaxInBps: 1000, MaxOutBps: 1000, MaxTotalBps: 1000, HoldingQueue: 4}, rates)
	p, err := k.Acquire(t.Context(), siteTarget("SRC", "DST"), nil, nil)
	if err != nil {
		t.Fatalf("idle site stalled on a stale EWMA: %v", err)
	}
	p.Release(context.Background())
}

func TestSiteCapDoesNotBlockAnotherSite(t *testing.T) {
	rates := &fakeRates{}
	k := rateGate(t, config.Limits{MaxInBps: 1000, HoldingQueue: 4}, rates)
	first, err := k.Acquire(t.Context(), siteTarget("SRC", "DST_A"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release(context.Background())
	rates.set(LinkRate{Src: "SRC", Dst: "DST_A", Bps: 2000})

	go func() {
		p, err := k.Acquire(context.Background(), siteTarget("SRC", "DST_A"), nil, nil)
		if err != nil {
			return
		}
		p.Release(context.Background())
	}()
	waitUntil(t, func() bool { return k.Waiting() == 1 })

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	other, err := k.Acquire(ctx, siteTarget("SRC", "DST_B"), nil, nil)
	if err != nil {
		t.Fatalf("unthrottled site waited behind a capped site: %v", err)
	}
	other.Release(context.Background())
}

func TestHeldSiteJobIsHeartbeatedAndDrainedByLane(t *testing.T) {
	rates := &fakeRates{}
	k := rateGate(t, config.Limits{MaxOutBps: 1000, HoldingQueue: 8}, rates)
	alloc, err := lanes.New(1, lanes.DefaultWeights())
	if err != nil {
		t.Fatal(err)
	}
	k.SetScheduler(alloc)

	first, err := k.Acquire(t.Context(), siteTarget("SRC", "DST"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rates.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 2000})

	lease := &countingLease{}
	got := make(chan msg.Lane, 3)
	for _, lane := range []msg.Lane{msg.LaneLow, msg.LaneNormal, msg.LaneHigh} {
		go func(lane msg.Lane) {
			tgt := siteTarget("SRC", "DST")
			tgt.Lane = lane
			p, err := k.Acquire(context.Background(), tgt, lease, nil)
			if err != nil {
				return
			}
			got <- lane
			p.Release(context.Background())
		}(lane)
		waitUntil(t, func() bool { return k.Waiting() >= 1 })
	}
	waitUntil(t, func() bool { return k.Waiting() == 3 })
	for range 3 {
		if err := k.Beat(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if n := lease.n.Load(); n < 3 {
		t.Fatalf("heartbeats %d, want held jobs to stay leased", n)
	}
	rates.set()
	if err := k.RefreshRates(t.Context()); err != nil {
		t.Fatal(err)
	}
	first.Release(context.Background())
	seen := map[msg.Lane]int{}
	for range 3 {
		select {
		case lane := <-got:
			seen[lane]++
		case <-time.After(2 * time.Second):
			t.Fatalf("drain stalled, saw %v", seen)
		}
	}
	if seen[msg.LaneHigh] != 1 || seen[msg.LaneNormal] != 1 || seen[msg.LaneLow] != 1 {
		t.Fatalf("lanes %v", seen)
	}
}

func TestFleetThroughputIsSharedAndExpires(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	fleet := NewMemoryFleet(0, 0, time.Minute)
	fleet.SetClock(func() time.Time { return time.Unix(0, now.Load()) })
	t.Cleanup(func() { _ = fleet.Close() })

	ratesA := &fakeRates{}
	a := rateGate(t, config.Limits{MaxInBps: 1000, HoldingQueue: 4}, ratesA)
	a.SetFleet(fleet, "replica-a")
	ratesB := &fakeRates{}
	b := rateGate(t, config.Limits{MaxInBps: 1000, HoldingQueue: 4}, ratesB)
	b.SetFleet(fleet, "replica-b")

	first, err := a.Acquire(t.Context(), siteTarget("SRC", "DST"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ratesA.set(LinkRate{Src: "SRC", Dst: "DST", Bps: 1500})
	if err := a.RefreshRates(t.Context()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
	defer cancel()
	if _, err := b.Acquire(ctx, siteTarget("SRC2", "DST"), nil, nil); err == nil {
		t.Fatal("replica B admitted a job over the shared site budget")
	}

	now.Add(int64(RateTTL + time.Second))
	ratesA.set()
	if err := a.RefreshRates(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The first transfer is still active on A, but its published sample
	// expired and was replaced with a live zero-rate sample. B may admit
	// because the fleet incoming rate is now under the cap. Keep A busy
	// so deadlock prevention is not what lets B through: A still holds
	// the first job, and B's destination already has fleet active count
	// from A's published sample after RefreshRates.
	if err := a.RefreshRates(t.Context()); err != nil {
		t.Fatal(err)
	}
	p, err := b.Acquire(t.Context(), siteTarget("SRC2", "DST"), nil, nil)
	if err != nil {
		t.Fatalf("expired replica sample still blocked the fleet: %v", err)
	}
	p.Release(context.Background())
	first.Release(context.Background())
}

func TestFleetRatesDropExpiredReplica(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	fleet := NewMemoryFleet(0, 0, time.Minute)
	fleet.SetClock(func() time.Time { return time.Unix(0, now.Load()) })
	t.Cleanup(func() { _ = fleet.Close() })

	exp := time.Unix(0, now.Load()).Add(RateTTL)
	if err := fleet.PublishRates(t.Context(), ReplicaSample{
		Agent: "dead",
		Exp:   exp,
		Sites: map[string]SiteLoad{"DST": {InBps: 5000, InActive: 2}},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := fleet.FleetRates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Sites["DST"].InBps != 5000 {
		t.Fatalf("live sample %+v", got.Sites["DST"])
	}
	now.Add(int64(RateTTL + time.Second))
	got, err = fleet.FleetRates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Sites["DST"].InBps != 0 || got.Sites["DST"].InActive != 0 {
		t.Fatalf("expired sample still counted: %+v", got.Sites["DST"])
	}
}
