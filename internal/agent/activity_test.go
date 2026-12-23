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

package agent

import (
	"testing"

	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestActivityGaugesFollowJobTransitions(t *testing.T) {
	set := metrics.New(metrics.Options{})
	s := &Supervisor{
		met:          set,
		maxActive:    8,
		jobs:         make(map[*job]struct{}),
		activeByLink: make(map[[2]string]int),
	}
	j := &job{transfer: testJob(t, "job-act", msg.LaneNormal)}

	s.mu.Lock()
	s.jobs[j] = struct{}{}
	changed := s.applyActivityLocked(j)
	s.mu.Unlock()
	if !changed {
		t.Fatal("start did not change activity")
	}
	s.syncActivity()
	assertActivity(t, set, 1, 0, 1, "SITE_A_DATADISK")
	if got := s.laneActive(); got != [3]int{0, 1, 0} {
		t.Fatalf("laneActive after start %v", got)
	}
	if got := s.free(); got != 7 {
		t.Fatalf("free after start %d, want 7", got)
	}

	s.mu.Lock()
	j.holding = true
	changed = s.applyActivityLocked(j)
	s.mu.Unlock()
	if !changed {
		t.Fatal("holding did not change activity")
	}
	s.syncActivity()
	assertActivity(t, set, 0, 1, 0, "SITE_A_DATADISK")
	if got := s.laneActive(); got != [3]int{0, 0, 0} {
		t.Fatalf("laneActive while holding %v", got)
	}
	if got := s.free(); got != 8 {
		t.Fatalf("free while holding %d, want 8", got)
	}

	s.mu.Lock()
	j.holding = false
	changed = s.applyActivityLocked(j)
	s.mu.Unlock()
	if !changed {
		t.Fatal("holding to active did not change activity")
	}
	s.syncActivity()
	assertActivity(t, set, 1, 0, 1, "SITE_A_DATADISK")

	s.mu.Lock()
	j.holding = false
	changed = s.applyActivityLocked(j)
	s.mu.Unlock()
	if changed {
		t.Fatal("repeat holding clear changed activity")
	}

	s.noteSource(j, "SITE_C_DATADISK")
	assertActivity(t, set, 1, 0, 1, "SITE_C_DATADISK")
	if linkGauge(t, set, "SITE_A_DATADISK", "SITE_B_DATADISK") != 0 {
		t.Fatal("previous source link still counted")
	}

	s.noteSource(j, "SITE_C_DATADISK")
	assertActivity(t, set, 1, 0, 1, "SITE_C_DATADISK")

	s.markSettling(j)
	assertActivity(t, set, 0, 0, 0, "SITE_C_DATADISK")
	if got := s.free(); got != 8 {
		t.Fatalf("free while settling %d, want 8", got)
	}

	s.markSettling(j)
	assertActivity(t, set, 0, 0, 0, "SITE_C_DATADISK")

	s.mu.Lock()
	j.retired = true
	changed = s.applyActivityLocked(j)
	delete(s.jobs, j)
	s.mu.Unlock()
	if changed {
		t.Fatal("retire after settling changed activity")
	}
	s.publishActivity(changed)
	assertActivity(t, set, 0, 0, 0, "SITE_C_DATADISK")
	if len(s.activeByLink) != 0 {
		t.Fatalf("activeByLink %v, want empty", s.activeByLink)
	}
}

func TestActivityRetireDropsAnActiveJob(t *testing.T) {
	set := metrics.New(metrics.Options{})
	s := &Supervisor{
		met:          set,
		jobs:         make(map[*job]struct{}),
		activeByLink: make(map[[2]string]int),
	}
	j := &job{transfer: testJob(t, "job-retire", msg.LaneHigh)}
	s.mu.Lock()
	s.jobs[j] = struct{}{}
	s.applyActivityLocked(j)
	s.mu.Unlock()
	s.syncActivity()
	if got := laneGauge(t, set, "rta_transfers_active", "high"); got != 1 {
		t.Fatalf("active high %v", got)
	}

	s.mu.Lock()
	j.retired = true
	changed := s.applyActivityLocked(j)
	delete(s.jobs, j)
	s.mu.Unlock()
	if !changed {
		t.Fatal("retire of an active job did not change activity")
	}
	s.syncActivity()
	if got := laneGauge(t, set, "rta_transfers_active", "high"); got != 0 {
		t.Fatalf("active high after retire %v", got)
	}
	if linkGauge(t, set, "SITE_A_DATADISK", "SITE_B_DATADISK") != 0 {
		t.Fatal("link still counted after retire")
	}
}

func assertActivity(t *testing.T, set *metrics.Set, active, holding, link float64, src string) {
	t.Helper()
	if got := laneGauge(t, set, "rta_transfers_active", "normal"); got != active {
		t.Fatalf("active %v, want %v", got, active)
	}
	if got := laneGauge(t, set, "rta_holding_queue_jobs", "normal"); got != holding {
		t.Fatalf("holding %v, want %v", got, holding)
	}
	if got := linkGauge(t, set, src, "SITE_B_DATADISK"); got != link {
		t.Fatalf("link %s -> SITE_B_DATADISK = %v, want %v", src, got, link)
	}
}

func laneGauge(t *testing.T, set *metrics.Set, name, lane string) float64 {
	t.Helper()
	fams, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	return gaugeOf(t, indexFamilies(fams), name, map[string]string{"lane": lane})
}

func linkGauge(t *testing.T, set *metrics.Set, src, dst string) float64 {
	t.Helper()
	fams, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	return gaugeOf(t, indexFamilies(fams), "rta_link_transfers_active", map[string]string{
		"src_rse": src,
		"dst_rse": dst,
	})
}
