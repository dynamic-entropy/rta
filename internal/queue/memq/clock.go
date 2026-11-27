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

type listener struct {
	id int
	fn func()
}

// Clock is a fake clock. Advance moves time forward and wakes every
// queue that was created with this clock, so lease expiry is exact.
// Close removes that queue's listener, so a closed queue is not retained.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	nextID int
	notify []listener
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
	fns := make([]func(), len(c.notify))
	for i := range c.notify {
		fns[i] = c.notify[i].fn
	}
	c.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

// listen registers fn. The returned function removes it.
func (c *Clock) listen(fn func()) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	id := c.nextID
	c.notify = append(c.notify, listener{id: id, fn: fn})
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.notify = slices.DeleteFunc(c.notify, func(l listener) bool { return l.id == id })
	}
}

func (c *Clock) listeners() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.notify)
}
