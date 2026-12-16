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

// pendingRefresh is how long a backlog snapshot is trusted. Job
// completions do not ask the broker again; the fetch loop subtracts
// what it took and refreshes on this timer, or when a fetch comes back
// short. pendingFetchWait bounds a weighted Fetch so a stale snapshot
// cannot sit on an empty lane while another lane has work.
const (
	pendingRefresh   = 200 * time.Millisecond
	pendingFetchWait = 100 * time.Millisecond
)

// laneBacklog is the cached per-lane waiting count. Index 0 is high,
// 1 is normal, 2 is low. Pending is the source of truth; this only
// keeps the fetch loop off ConsumerInfo between refreshes.
type laneBacklog struct {
	mu    sync.Mutex
	n     [3]int
	at    time.Time
	ttl   time.Duration
	valid bool
}

func (b *laneBacklog) get(now time.Time) ([3]int, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.valid || b.ttl <= 0 || now.Sub(b.at) >= b.ttl {
		return b.n, false
	}
	return b.n, true
}

func (b *laneBacklog) store(n [3]int, now time.Time) {
	b.mu.Lock()
	b.n = n
	b.at = now
	b.valid = true
	b.mu.Unlock()
}

func (b *laneBacklog) reserve(i, n int) {
	if i < 0 || i > 2 || n < 1 {
		return
	}
	b.mu.Lock()
	if b.n[i] > n {
		b.n[i] -= n
	} else {
		b.n[i] = 0
	}
	b.mu.Unlock()
}

func (b *laneBacklog) invalidate() {
	b.mu.Lock()
	b.valid = false
	b.mu.Unlock()
}

func stopTimer(t *time.Timer) {
	if t == nil {
		return
	}
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}
