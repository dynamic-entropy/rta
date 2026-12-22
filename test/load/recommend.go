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

package main

// built-in defaults the recommendation is compared with. These match
// config.Defaults at the time of the study and are not read back from
// a later edit of that file.
const (
	defaultMaxActive    = 2000
	defaultSessionCache = 4096
	defaultAckPending   = 10000
)

func recommend(s *Study) Recommendation {
	if s == nil {
		return Recommendation{MaxActive: defaultMaxActive, SessionCache: defaultSessionCache, HoldingQueue: defaultMaxActive, MaxAckPending: defaultAckPending}
	}
	var stable []Point
	for _, p := range s.Ladder {
		if p.Stable && p.Reached > 0 {
			stable = append(stable, p)
		}
	}
	if len(stable) == 0 {
		return Recommendation{
			MaxActive: defaultMaxActive, SessionCache: defaultSessionCache,
			HoldingQueue: defaultMaxActive, MaxAckPending: defaultAckPending,
			Notes: []string{"no stable point was measured; keep the built-in defaults"},
		}
	}
	base, peak := stable[0], stable[len(stable)-1]
	var mibPer, coresPer float64
	span := peak.Reached - base.Reached
	if span > 0 && peak.Agent.RSSMedian > base.Agent.RSSMedian {
		mibPer = float64(peak.Agent.RSSMedian-base.Agent.RSSMedian) / float64(span) / (1024 * 1024)
	}
	if span > 0 && peak.Agent.CPUMedian > base.Agent.CPUMedian {
		coresPer = (peak.Agent.CPUMedian - base.Agent.CPUMedian) / float64(span)
	}
	limit := peak.Reached
	var notes []string
	if mibPer > 0 {
		memCap := base.Reached + int(1024/mibPer)
		if memCap < limit {
			limit = memCap
			notes = append(notes, "a budget of 1 GiB of marginal RSS above the smallest stable point limits the cap")
		}
	}
	if coresPer > 0 {
		cpuCap := base.Reached + int(1.0/coresPer)
		if cpuCap < limit {
			limit = cpuCap
			notes = append(notes, "a budget of 1 core of marginal CPU above the smallest stable point limits the cap")
		}
	}
	limit = roundDown(limit)
	if limit > peak.Reached {
		limit = roundDown(peak.Reached)
	}
	if limit < 100 {
		limit = 100
	}
	rec := defaultMaxActive
	change := false
	heldDefault := false
	for _, p := range s.Ladder {
		if p.Reached >= defaultMaxActive {
			heldDefault = true
			break
		}
	}
	switch {
	case limit >= 2500:
		rec = limit
		change = true
		notes = append(notes, "the comfortable cap is above the built-in max_active of 2000")
	case peak.Reached < defaultMaxActive && !heldDefault:
		rec = limit
		change = rec != defaultMaxActive
		notes = append(notes, "this host did not sustain the built-in max_active")
	case peak.Reached < defaultMaxActive && heldDefault:
		notes = append(notes, "a point at or above the built-in max_active reached its target, so the default stays 2000 even though that point was not marked stable")
	default:
		notes = append(notes, "the built-in max_active of 2000 is inside the measured stable range")
	}
	cache := defaultSessionCache
	if rec > cache {
		cache = rec
		notes = append(notes, "session_cache_size should cover one TLS session per active transfer when every transfer shares one endpoint")
	}
	ack := defaultAckPending
	ack = max(ack, rec*5)
	ack = max(ack, rec)
	return Recommendation{
		MaxActive: rec, SessionCache: cache, HoldingQueue: rec, MaxAckPending: ack,
		MiBPerTransfer: mibPer, CoresPer: coresPer, ChangeDefaults: change, Notes: notes,
	}
}

func roundDown(n int) int {
	steps := []int{100, 200, 500, 1000, 2000, 5000, 10000, 20000, 40000}
	best := steps[0]
	for _, step := range steps {
		if step <= n {
			best = step
		}
	}
	return best
}
