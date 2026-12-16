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
	"sync"
	"time"
)

// manualClock moves only when Advance is called. A ticker signal is sent
// to the supervisor and blocks until that send is received, so the test
// goroutine and the run loop meet on each step.
type manualClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*manualTicker
	timers  []*manualTimer
}

type manualTicker struct {
	clk     *manualClock
	every   time.Duration
	next    time.Time
	ch      chan time.Time
	stopped bool
}

type manualTimer struct {
	clk      *manualClock
	deadline time.Time
	ch       chan time.Time
	stopped  bool
	fired    bool
}

func newManualClock(now time.Time) *manualClock {
	return &manualClock{now: now}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) NewTicker(d time.Duration) ticker {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &manualTicker{
		clk:   c,
		every: d,
		next:  c.now.Add(d),
		ch:    make(chan time.Time),
	}
	c.tickers = append(c.tickers, t)
	return t
}

func (c *manualClock) NewTimer(d time.Duration) timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &manualTimer{
		clk:      c,
		deadline: c.now.Add(d),
		ch:       make(chan time.Time, 1),
	}
	if !c.now.Before(t.deadline) {
		t.fired = true
		t.ch <- c.now
	}
	c.timers = append(c.timers, t)
	return t
}

func (t *manualTicker) C() <-chan time.Time { return t.ch }

func (t *manualTicker) Stop() {
	t.clk.mu.Lock()
	t.stopped = true
	t.clk.mu.Unlock()
}

func (t *manualTimer) C() <-chan time.Time { return t.ch }

func (t *manualTimer) Stop() bool {
	t.clk.mu.Lock()
	defer t.clk.mu.Unlock()
	wasFired := t.fired
	t.stopped = true
	return !wasFired
}

// Advance moves the clock forward and delivers one tick if a ticker came
// due, then any timers that came due. The tick send waits until the run
// loop receives it.
func (c *manualClock) Advance(d time.Duration) {
	if c == nil || d <= 0 {
		return
	}
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	var ticks []chan time.Time
	for _, t := range c.tickers {
		if t.stopped || now.Before(t.next) {
			continue
		}
		for !t.next.After(now) {
			t.next = t.next.Add(t.every)
		}
		ticks = append(ticks, t.ch)
	}
	var due []*manualTimer
	for _, t := range c.timers {
		if t.stopped || t.fired || now.Before(t.deadline) {
			continue
		}
		t.fired = true
		due = append(due, t)
	}
	c.mu.Unlock()
	for _, ch := range ticks {
		ch <- now
	}
	for _, t := range due {
		select {
		case t.ch <- now:
		default:
		}
	}
}
