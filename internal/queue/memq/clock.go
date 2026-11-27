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

package memq

import (
	"slices"
	"sync"
	"time"
)

// Clock is a fake clock. Advance moves time forward and wakes every
// queue that was created with this clock, so lease expiry is exact.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	notify []func()
}

// NewClock starts a clock at now. A zero time starts at the Unix epoch.
func NewClock(now time.Time) *Clock {
	if now.IsZero() {
		now = time.Unix(0, 0).UTC()
	}
	return &Clock{now: now}
}

// Now reports the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d and wakes queues that use it.
// A non-positive d does nothing.
func (c *Clock) Advance(d time.Duration) {
	if c == nil || d <= 0 {
		return
	}
	c.mu.Lock()
	c.now = c.now.Add(d)
	fns := slices.Clone(c.notify)
	c.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

func (c *Clock) listen(fn func()) {
	c.mu.Lock()
	c.notify = append(c.notify, fn)
	c.mu.Unlock()
}
