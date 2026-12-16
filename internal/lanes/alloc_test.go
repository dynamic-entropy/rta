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

package lanes

import (
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestNewRejectsBadWeights(t *testing.T) {
	if _, err := New(0, DefaultWeights()); err == nil {
		t.Fatal("zero capacity accepted")
	}
	w := DefaultWeights()
	w.Low = 0
	if _, err := New(100, w); err == nil {
		t.Fatal("zero weight accepted")
	}
	w = DefaultWeights()
	w.FloorPercent = 101
	if _, err := New(100, w); err == nil {
		t.Fatal("floor over 100 accepted")
	}
	w = DefaultWeights()
	w.FloorPercent = -1
	if _, err := New(100, w); err == nil {
		t.Fatal("negative floor accepted")
	}
}

func TestSaturatedSharesConverge(t *testing.T) {
	const slots = 1000
	a := newAlloc(t, slots, DefaultWeights())
	active := fill(t, a, slots, [3]int{1_000_000, 1_000_000, 1_000_000})
	assertBand(t, active, slots, 0.60, 0.30, 0.10)

	// Completions proportional to the current mix, then the freed slots
	// are granted again. The mix has to stay inside the band, and low
	// cannot fall through its floor while it still has work.
	floor := slots * 10 / 100
	for step := range 20_000 {
		i := finishProportional(active, step)
		active[i]--
		active = grantUntilFull(t, a, active, [3]int{1_000_000, 1_000_000, 1_000_000}, slots)
		if active[2] < floor {
			t.Fatalf("step %d: low %d below floor %d (%v)", step, active[2], floor, active)
		}
	}
	assertBand(t, active, slots, 0.60, 0.30, 0.10)
}

func TestLowFloorUnderSaturation(t *testing.T) {
	// Weights alone would give low 5%. The floor is still 10% of capacity.
	const slots = 1000
	w := Weights{High: 80, Normal: 15, Low: 5, FloorPercent: 10}
	a := newAlloc(t, slots, w)
	floor := slots * 10 / 100
	pending := [3]int{1_000_000, 1_000_000, 1_000_000}
	active := fill(t, a, slots, pending)
	if active[2] < floor {
		t.Fatalf("low %d, floor %d, active %v", active[2], floor, active)
	}
	for step := range 5_000 {
		// High and normal finish more often than low. The next grant
		// has to put the slot back on low before low slips under the floor.
		i := 0
		if step%5 == 4 {
			i = 1
		}
		if active[i] == 0 {
			i = 2
		}
		active[i]--
		active = grantUntilFull(t, a, active, pending, slots)
		if active[2] < floor {
			t.Fatalf("step %d: low %d below floor %d (%v)", step, active[2], floor, active)
		}
	}
}

func TestIdleLanesDonateAndReclaim(t *testing.T) {
	const slots = 100
	a := newAlloc(t, slots, DefaultWeights())

	// Only high has work, so it receives the whole capacity.
	active := [3]int{}
	lane, n, ok := a.Grant(active, [3]int{slots, 0, 0})
	if !ok || lane != msg.LaneHigh || n != slots {
		t.Fatalf("idle donate: lane %s n %d ok %v", lane, n, ok)
	}
	active[0] = slots

	// Low becomes busy again. Each freed high slot is granted back.
	// Low is below its two-lane share (about 14) until those slots have
	// moved, and high must not take a new one while low is still short.
	pending := [3]int{slots, 0, slots}
	const lowShare = 14 // floor(100*10/70), plus nothing from the leftover
	for range slots {
		if active[0]+active[2] == slots {
			if active[0] == 0 {
				t.Fatal("high was preempted")
			}
			active[0]--
		}
		lane, n, ok = a.Grant(active, pending)
		if !ok || n < 1 {
			t.Fatalf("reclaim stalled at %v", active)
		}
		if lane != msg.LaneLow && active[2] < lowShare {
			t.Fatalf("granted %s while low %d is below its share %d", lane, active[2], lowShare)
		}
		active[Index(lane)] += n
		if active[0]+active[2] > slots {
			t.Fatalf("overfilled %v", active)
		}
		if active[2] >= lowShare && lane == msg.LaneHigh {
			break
		}
	}
	if active[2] < slots*10/100 {
		t.Fatalf("low reclaimed %d, want at least the floor", active[2])
	}

	// Once low is idle, its finished slots are donated back to high.
	pending[2] = 0
	for active[2] > 0 {
		active[2]--
		lane, n, ok = a.Grant(active, pending)
		if !ok || lane != msg.LaneHigh || n < 1 {
			t.Fatalf("donate back: lane %s n %d at %v", lane, n, active)
		}
		active[0] += n
	}
	if active[0] != slots || active[1] != 0 || active[2] != 0 {
		t.Fatalf("after donate %v", active)
	}
}

func TestGrantDoesNotAllocate(t *testing.T) {
	a := newAlloc(t, 1000, DefaultWeights())
	active := [3]int{600, 300, 100}
	pending := [3]int{10, 10, 10}
	allocs := testing.AllocsPerRun(1000, func() {
		a.Pick(active, pending)
		a.Grant(active, pending)
	})
	if allocs != 0 {
		t.Fatalf("allocs per grant %f", allocs)
	}
}

func TestPickMatchesGrant(t *testing.T) {
	a := newAlloc(t, 100, DefaultWeights())
	active := [3]int{50, 30, 0}
	pending := [3]int{5, 0, 5}
	lane, ok := a.Pick(active, pending)
	got, n, grantOK := a.Grant(active, pending)
	if !ok || !grantOK || lane != got || n < 1 {
		t.Fatalf("pick %s (%v) grant %s n %d (%v)", lane, ok, got, n, grantOK)
	}
	if _, ok := a.Pick([3]int{100, 0, 0}, [3]int{1, 1, 1}); ok {
		t.Fatal("pick with no free slot")
	}
	if _, _, ok := a.Grant([3]int{}, [3]int{}); ok {
		t.Fatal("grant with nothing pending")
	}
}

func BenchmarkPick(b *testing.B) {
	a, err := New(2000, DefaultWeights())
	if err != nil {
		b.Fatal(err)
	}
	active := [3]int{1100, 500, 100}
	pending := [3]int{1000, 1000, 1000}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := a.Pick(active, pending); !ok {
			b.Fatal("pick")
		}
	}
}

func BenchmarkGrant(b *testing.B) {
	a, err := New(2000, DefaultWeights())
	if err != nil {
		b.Fatal(err)
	}
	active := [3]int{1100, 600, 199}
	pending := [3]int{1000, 1000, 1000}
	b.ReportAllocs()
	b.ResetTimer()
	var sink int
	for i := 0; i < b.N; i++ {
		_, n, ok := a.Grant(active, pending)
		if !ok {
			b.Fatal("grant")
		}
		sink += n
	}
	if sink == 0 {
		b.Fatal("sink")
	}
}

func newAlloc(t *testing.T, capacity int, w Weights) *Allocator {
	t.Helper()
	a, err := New(capacity, w)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func fill(t *testing.T, a *Allocator, slots int, pending [3]int) [3]int {
	t.Helper()
	return grantUntilFull(t, a, [3]int{}, pending, slots)
}

func grantUntilFull(t *testing.T, a *Allocator, active, pending [3]int, slots int) [3]int {
	t.Helper()
	for range slots + 3 {
		if active[0]+active[1]+active[2] >= slots {
			return active
		}
		lane, n, ok := a.Grant(active, pending)
		if !ok || n < 1 {
			t.Fatalf("grant stalled at %v", active)
		}
		active[Index(lane)] += n
		if active[0]+active[1]+active[2] > slots {
			t.Fatalf("overfilled %v by %s x%d", active, lane, n)
		}
	}
	t.Fatalf("did not fill %v", active)
	return active
}

func finishProportional(active [3]int, step int) int {
	sum := active[0] + active[1] + active[2]
	if sum < 1 {
		return 0
	}
	// A fixed wheel, so the test does not depend on a random source.
	pos := step % sum
	for i, n := range active {
		if pos < n {
			return i
		}
		pos -= n
	}
	return 0
}

func assertBand(t *testing.T, active [3]int, slots int, high, normal, low float64) {
	t.Helper()
	got := [3]float64{
		float64(active[0]) / float64(slots),
		float64(active[1]) / float64(slots),
		float64(active[2]) / float64(slots),
	}
	want := [3]float64{high, normal, low}
	for i, w := range want {
		if got[i] < w-0.05 || got[i] > w+0.05 {
			t.Fatalf("share %v, want %.2f/%.2f/%.2f ±5%% (active %v)", got, high, normal, low, active)
		}
	}
}
