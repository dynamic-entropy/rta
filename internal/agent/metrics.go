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
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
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
}

func (s *Supervisor) activityLocked() (active, holding [3]float64, links []metrics.LinkN) {
	counts := make(map[[2]string]float64)
	for j := range s.jobs {
		if j == nil || j.transfer == nil || j.retired {
			continue
		}
		idx := lanes.Index(j.transfer.Lane)
		if j.holding {
			holding[idx]++
			continue
		}
		if j.settling {
			continue
		}
		active[idx]++
		src := ""
		if j.srcKnown {
			src = j.srcRSE
		} else if len(j.transfer.Sources) > 0 {
			src = j.transfer.Sources[0].RSE
		}
		dst := j.transfer.Destination.RSE
		counts[[2]string{src, dst}]++
	}
	if len(counts) == 0 {
		return active, holding, nil
	}
	links = make([]metrics.LinkN, 0, len(counts))
	for k, n := range counts {
		links = append(links, metrics.LinkN{Src: k[0], Dst: k[1], N: n})
	}
	return active, holding, links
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
	prev := ""
	if j.transfer != nil && len(j.transfer.Sources) > 0 {
		prev = j.transfer.Sources[0].RSE
	}
	if j.srcKnown {
		prev = j.srcRSE
	}
	j.srcKnown = true
	j.srcRSE = rse
	if prev == rse {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.syncActivity()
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
