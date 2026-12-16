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
	"errors"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// laneByIndex is high, normal, low. The order is the tie-break: an equal
// active/share ratio prefers the earlier lane.
var laneByIndex = [3]msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow}

// Index is the lane's slot in the arrays Pick and Grant take.
// An empty or unknown lane is normal, which is the historical default.
func Index(lane msg.Lane) int {
	switch lane {
	case msg.LaneHigh:
		return 0
	case msg.LaneLow:
		return 2
	default:
		return 1
	}
}

// Weights are the high, normal, and low shares. They are weights, not
// percentages: a lane's share of a capacity is weight/sum. FloorPercent
// is the low lane's minimum, in percent of that capacity. 10 means
// floor(0.10*capacity) slots whenever low has pending work. Zero leaves
// the weight share as the only guarantee.
type Weights struct {
	High         int
	Normal       int
	Low          int
	FloorPercent int
}

// DefaultWeights is the design mix: 60/30/10, with low's floor at 10%.
func DefaultWeights() Weights {
	return Weights{High: 60, Normal: 30, Low: 10, FloorPercent: 10}
}

// Allocator assigns free slots across the three lanes.
//
// The share is weighted fair and work-conserving. Lanes with no pending
// work donate their share to the lanes that have some. Among the lanes
// that do, Pick chooses the lowest active/share ratio. Low is chosen
// first while it is below its floor and still has pending work, so a
// saturated high or normal lane cannot starve it. Grant then returns how
// many of the free slots that lane may take, up to its deficit.
//
// Pick and Grant allocate nothing. The decision is three lanes.
type Allocator struct {
	capacity     int
	w            [3]int
	floorPercent int
}

// New builds an allocator for capacity slots. Weights must be positive.
// FloorPercent is 0 through 100.
func New(capacity int, weights Weights) (*Allocator, error) {
	if capacity < 1 {
		return nil, errors.New("lanes: capacity must be positive")
	}
	if weights.High < 1 || weights.Normal < 1 || weights.Low < 1 {
		return nil, errors.New("lanes: weights must be positive")
	}
	if weights.FloorPercent < 0 || weights.FloorPercent > 100 {
		return nil, errors.New("lanes: floor percent must be between 0 and 100")
	}
	return &Allocator{
		capacity:     capacity,
		w:            [3]int{weights.High, weights.Normal, weights.Low},
		floorPercent: weights.FloorPercent,
	}, nil
}

// Pick is the lane Grant would fetch, when any lane has pending work and
// a free slot. ok is false when every slot is taken or nothing is waiting.
func (a *Allocator) Pick(active, pending [3]int) (msg.Lane, bool) {
	lane, _, ok := a.Grant(active, pending)
	return lane, ok
}

// Grant chooses a lane and how many slots it may take.
//
// active is the number of slots each lane already holds. pending is how
// many jobs are waiting in that lane; zero means the lane is idle and its
// share is donated. The count is limited by the lane's deficit, by the
// free slots, and by pending. A nil Allocator grants nothing.
func (a *Allocator) Grant(active, pending [3]int) (msg.Lane, int, bool) {
	if a == nil {
		return "", 0, false
	}
	return a.GrantAt(a.capacity, active, pending)
}

// GrantAt is Grant against a different capacity. A per-link cap uses it
// so the same weights and floor ratio apply inside that cap. The floor
// is floor(FloorPercent/100 * capacity), not the capacity passed to New.
func (a *Allocator) GrantAt(capacity int, active, pending [3]int) (msg.Lane, int, bool) {
	if a == nil {
		return "", 0, false
	}
	i, n, ok := a.grant(capacity, active, pending)
	if !ok {
		return "", 0, false
	}
	return laneByIndex[i], n, true
}

func (a *Allocator) grant(capacity int, active, pending [3]int) (int, int, bool) {
	if capacity < 1 {
		return 0, 0, false
	}
	free := capacity
	busyW := 0
	var busy [3]bool
	for i := range active {
		if active[i] < 0 {
			active[i] = 0
		}
		if pending[i] < 0 {
			pending[i] = 0
		}
		free -= active[i]
		if pending[i] > 0 {
			busy[i] = true
			busyW += a.w[i]
		}
	}
	if free < 1 || busyW < 1 {
		return 0, 0, false
	}
	// Idle lanes keep the slots they already hold and donate the rest.
	remaining := capacity
	for i := range active {
		if !busy[i] {
			remaining -= active[i]
		}
	}
	if remaining < 1 {
		return 0, 0, false
	}
	share := weightedShares(remaining, a.w, busy, busyW)
	floor := divMul(capacity, a.floorPercent, 100)
	const low = 2
	if busy[low] && share[low] < floor {
		share = floorShares(remaining, a.w, busy, busyW, floor)
	}
	pick := low
	if !busy[low] || active[low] >= floor || share[low] <= active[low] {
		pick = lowestShare(active, share, busy)
	}
	if pick < 0 || pick >= len(share) {
		return 0, 0, false
	}
	n := min(max(laneValue(share, pick)-laneValue(active, pick), 1), free, laneValue(pending, pick))
	if n < 1 {
		return 0, 0, false
	}
	return pick, n, true
}

// weightedShares splits remaining across the busy lanes. The leftover
// from integer division, which is at most one slot per lane, goes to
// the earlier lanes.
func weightedShares(remaining int, w [3]int, busy [3]bool, busyW int) [3]int {
	var share [3]int
	used := 0
	for i := range w {
		if !busy[i] {
			continue
		}
		share[i] = divMul(remaining, w[i], busyW)
		used += share[i]
	}
	left := remaining - used
	for i := range w {
		if left < 1 {
			break
		}
		if !busy[i] {
			continue
		}
		share[i]++
		left--
	}
	return share
}

// floorShares gives low at least floor slots, capped by the capacity
// the busy lanes are sharing, and splits what remains by weight.
func floorShares(remaining int, w [3]int, busy [3]bool, busyW, floor int) [3]int {
	const low = 2
	if floor > remaining {
		floor = remaining
	}
	var share [3]int
	share[low] = floor
	rest := remaining - floor
	restW := busyW - w[low]
	if rest < 1 || restW < 1 {
		share[low] = remaining
		return share
	}
	used := floor
	for i := range low {
		if !busy[i] {
			continue
		}
		share[i] = divMul(rest, w[i], restW)
		used += share[i]
	}
	left := remaining - used
	for i := range low {
		if left < 1 {
			break
		}
		if !busy[i] {
			continue
		}
		share[i]++
		left--
	}
	return share
}

// lowestShare is the busy lane with the smallest active/share ratio.
// An equal ratio keeps the earlier lane. A lane with no share is skipped.
func lowestShare(active, share [3]int, busy [3]bool) int {
	pick := -1
	var bestActive, bestShare int
	for i := range share {
		if !busy[i] || share[i] < 1 {
			continue
		}
		if pick < 0 || lessRatio(active[i], share[i], bestActive, bestShare) {
			pick = i
			bestActive = active[i]
			bestShare = share[i]
		}
	}
	return pick
}

func laneValue(a [3]int, i int) int {
	switch i {
	case 0:
		return a[0]
	case 1:
		return a[1]
	default:
		return a[2]
	}
}

// lessRatio reports activeA/shareA < activeB/shareB without a division.
func lessRatio(activeA, shareA, activeB, shareB int) bool {
	return int64(activeA)*int64(shareB) < int64(activeB)*int64(shareA)
}

func divMul(a, b, den int) int {
	if a < 1 || b < 1 || den < 1 {
		return 0
	}
	return int(int64(a) * int64(b) / int64(den))
}
