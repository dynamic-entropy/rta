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

package tpc

import (
	"context"
	"sync"
	"time"

	"github.com/dynamic-entropy/rta/internal/tpc/classify"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

// stallErr is the cancel cause for a marker stall. The kind is
// classify.StallMarkerIdle or classify.StallNoProgress.
type stallErr struct {
	kind string
}

func (e stallErr) Error() string {
	return "transfer stalled " + e.kind
}

// stallWatch measures marker_idle and no_progress while a 202 body
// is read. The clock starts when the body read starts. A marker of
// any byte count resets marker_idle. no_progress starts at the first
// marker and resets only when the summed byte count changes.
type stallWatch struct {
	now        func() time.Time
	idle       time.Duration
	noProgress time.Duration

	mu         sync.Mutex
	lastMarker time.Time
	lastChange time.Time
	bytes      int64
	ip         perfmarker.IPVersion
	seen       bool

	wake chan struct{}
}

func newStallWatch(now func() time.Time, idle, noProgress time.Duration) *stallWatch {
	if now == nil {
		now = time.Now
	}
	return &stallWatch{
		now:        now,
		idle:       idle,
		noProgress: noProgress,
		lastMarker: now(),
		wake:       make(chan struct{}, 1),
	}
}

// note records one completed marker block. It does not block.
func (s *stallWatch) note(p perfmarker.Progress) {
	s.mu.Lock()
	now := s.now()
	s.lastMarker = now
	if !s.seen || p.Bytes != s.bytes {
		s.bytes = p.Bytes
		s.lastChange = now
		s.seen = true
	}
	if p.IP != "" {
		s.ip = p.IP
	}
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *stallWatch) snapshot() (bytes int64, ip perfmarker.IPVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bytes, s.ip
}

// run cancels ctx with a stallErr when a stall deadline passes.
// It returns when ctx is done or a stall is raised.
func (s *stallWatch) run(ctx context.Context, cancel context.CancelCauseFunc) {
	for {
		delay := s.nextDelay()
		if delay <= 0 {
			if kind, ok := s.expired(); ok {
				cancel(stallErr{kind: kind})
				return
			}
			delay = time.Millisecond
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
			if kind, ok := s.expired(); ok {
				cancel(stallErr{kind: kind})
				return
			}
		}
	}
}

func (s *stallWatch) nextDelay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	d := s.lastMarker.Add(s.idle).Sub(now)
	if s.seen {
		if p := s.lastChange.Add(s.noProgress).Sub(now); p < d {
			d = p
		}
	}
	return d
}

func (s *stallWatch) expired() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if !s.lastMarker.Add(s.idle).After(now) {
		return classify.StallMarkerIdle, true
	}
	if s.seen && !s.lastChange.Add(s.noProgress).After(now) {
		return classify.StallNoProgress, true
	}
	return "", false
}
