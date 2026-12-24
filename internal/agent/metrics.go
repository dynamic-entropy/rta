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
	"context"
	"time"

	"github.com/dynamic-entropy/rta/internal/lanes"
	"github.com/dynamic-entropy/rta/internal/limits"
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

const (
	actNone    byte = 0
	actHolding byte = 1
	actActive  byte = 2
)

func (s *Supervisor) noteQueueWait(job *msg.TransferJob) {
	if s == nil || s.met == nil || job == nil || job.CreatedAt.IsZero() {
		return
	}
	wait := s.clk.Now().Sub(job.CreatedAt)
	s.met.QueueWait(string(job.Lane), wait)
}

func (s *Supervisor) countCancel(phase string) {
	if s == nil || s.met == nil {
		return
	}
	s.met.Cancel(phase)
}

func (s *Supervisor) recordFinished(j *job, out *msg.TransferResult) {
	if s == nil || s.met == nil || j == nil || j.transfer == nil || out == nil {
		return
	}
	s.mu.Lock()
	if j.metered {
		s.mu.Unlock()
		return
	}
	j.metered = true
	s.mu.Unlock()
	class := ""
	if out.Error != nil {
		class = out.Error.Code
	}
	d := out.FinishedAt.Sub(out.StartedAt)
	s.met.Finished(string(j.transfer.Lane), string(out.State), class, d, j.transfer.File.Size)
}

func (s *Supervisor) syncActivity() {
	if s == nil || s.met == nil {
		return
	}
	s.mu.Lock()
	s.actGen++
	gen := s.actGen
	active, holding, links := s.activityLocked()
	s.mu.Unlock()
	s.met.Sync(gen, active, holding, links)
	if s.limits != nil {
		held := s.limits.Throttled()
		next := make(map[string]float64, len(held))
		for site, n := range held {
			next[site] = float64(n)
		}
		s.met.SetSiteThrottled(next)
	}
}

type setRates struct {
	set *metrics.Set
}

func (s *Supervisor) pollRates(ctx context.Context) {
	if s == nil || s.limits == nil {
		return
	}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			call, cancel := context.WithTimeout(ctx, 2*time.Second)
			_ = s.limits.RefreshRates(call)
			cancel()
			s.syncActivity()
		}
	}
}

func (s setRates) LinkRates() []limits.LinkRate {
	if s.set == nil {
		return nil
	}
	raw := s.set.LinkRates()
	out := make([]limits.LinkRate, len(raw))
	for i, r := range raw {
		out[i] = limits.LinkRate{Src: r.Src, Dst: r.Dst, Bps: r.Bps}
	}
	return out
}

func (s *Supervisor) publishActivity(changed bool) {
	if changed {
		s.syncActivity()
	}
}

func (s *Supervisor) activityLocked() (active, holding [3]float64, links []metrics.LinkN) {
	for i := range 3 {
		active[i] = float64(s.activeByLane[i])
		holding[i] = float64(s.holdingByLane[i])
	}
	if len(s.activeByLink) == 0 {
		return active, holding, nil
	}
	links = make([]metrics.LinkN, 0, len(s.activeByLink))
	for k, n := range s.activeByLink {
		links = append(links, metrics.LinkN{Src: k[0], Dst: k[1], N: float64(n)})
	}
	return active, holding, links
}

func jobActivity(j *job) jobAct {
	if j == nil || j.retired || j.transfer == nil {
		return jobAct{}
	}
	lane := lanes.Index(j.transfer.Lane)
	if j.holding {
		return jobAct{kind: actHolding, lane: lane}
	}
	if j.settling {
		return jobAct{}
	}
	src := ""
	if j.srcKnown {
		src = j.srcRSE
	} else if len(j.transfer.Sources) > 0 {
		src = j.transfer.Sources[0].RSE
	}
	return jobAct{kind: actActive, lane: lane, src: src, dst: j.transfer.Destination.RSE}
}

// applyActivityLocked moves j from its last counted bucket to the
// bucket implied by holding, settling, retired, and srcRSE. It reports
// whether any counter changed. The caller holds s.mu.
func (s *Supervisor) applyActivityLocked(j *job) bool {
	if s == nil || j == nil {
		return false
	}
	next := jobActivity(j)
	prev := j.counted
	if prev == next {
		return false
	}
	s.dropActivityLocked(prev)
	s.addActivityLocked(next)
	j.counted = next
	return true
}

func (s *Supervisor) addActivityLocked(a jobAct) {
	switch a.kind {
	case actHolding:
		s.holdingByLane[a.lane]++
	case actActive:
		s.activeByLane[a.lane]++
		if s.activeByLink == nil {
			s.activeByLink = make(map[[2]string]int)
		}
		s.activeByLink[[2]string{a.src, a.dst}]++
	}
}

func (s *Supervisor) dropActivityLocked(a jobAct) {
	switch a.kind {
	case actHolding:
		if s.holdingByLane[a.lane] > 0 {
			s.holdingByLane[a.lane]--
		}
	case actActive:
		if s.activeByLane[a.lane] > 0 {
			s.activeByLane[a.lane]--
		}
		key := [2]string{a.src, a.dst}
		n := s.activeByLink[key] - 1
		if n <= 0 {
			delete(s.activeByLink, key)
			return
		}
		s.activeByLink[key] = n
	}
}

// noteSource records the source TPC is attempting so
// rta_link_transfers_active follows a multi-source fallback.
func (s *Supervisor) noteSource(j *job, rse string) {
	if s == nil || j == nil {
		return
	}
	s.mu.Lock()
	if j.retired || j.settling {
		s.mu.Unlock()
		return
	}
	j.srcKnown = true
	j.srcRSE = rse
	changed := s.applyActivityLocked(j)
	s.mu.Unlock()
	s.publishActivity(changed)
}

func (s *Supervisor) pollQueues(ctx context.Context) {
	st, ok := s.broker.(interface {
		Stats(context.Context) (queue.LaneStats, error)
	})
	if !ok {
		return
	}
	s.sampleQueues(ctx, st.Stats)
	ticker := time.NewTicker(s.queueEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sampleQueues(ctx, st.Stats)
		}
	}
}

func (s *Supervisor) sampleQueues(ctx context.Context, stats func(context.Context) (queue.LaneStats, error)) {
	if s.met == nil || ctx.Err() != nil {
		return
	}
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	info, err := stats(call)
	if err != nil {
		return
	}
	var pending, ack [3]float64
	pending[0], pending[1], pending[2] = float64(info.Pending.High), float64(info.Pending.Normal), float64(info.Pending.Low)
	ack[0], ack[1], ack[2] = float64(info.AckPending.High), float64(info.AckPending.Normal), float64(info.AckPending.Low)
	s.met.SetQueue(pending, ack)
}
