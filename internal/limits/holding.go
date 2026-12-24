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

package limits

import (
	"strings"

	"github.com/dynamic-entropy/rta/internal/lanes"
)

// bucket is one link's holding queue. Waiters are FIFO inside a lane.
// active is how many granted transfers on this link sit in each lane,
// which is the input to the weighted drain. A link with no waiters and
// no active transfers is dropped.
type bucket struct {
	target  Target
	q       [3]ring
	active  [3]int
	waiting int
	onHost  bool
	onSite  bool
}

func (b *bucket) idle() bool {
	if b == nil || b.waiting > 0 {
		return false
	}
	for _, n := range b.active {
		if n > 0 {
			return false
		}
	}
	return true
}

// ring is a FIFO of waiters. Pop and push are O(1) aside from the
// occasional growth. A cancelled waiter is flagged and skipped, so
// removal does not slide the queue.
type ring struct {
	buf  []*Waiter
	head int
	n    int
	live int
}

func (r *ring) push(w *Waiter) {
	if len(r.buf) == 0 {
		r.buf = make([]*Waiter, 8)
	} else if r.n == len(r.buf) {
		next := make([]*Waiter, len(r.buf)*2)
		for i := 0; i < r.n; i++ {
			next[i] = r.at(i)
		}
		r.buf = next
		r.head = 0
	}
	r.set(r.n, w)
	r.n++
	r.live++
}

// dropLive accounts for a waiter removed before it reaches the head.
func (r *ring) dropLive() {
	if r.live > 0 {
		r.live--
	}
}

func (r *ring) popLive() *Waiter {
	for r.n > 0 {
		w := r.buf[r.head]
		r.buf[r.head] = nil
		r.head++
		if r.head == len(r.buf) {
			r.head = 0
		}
		r.n--
		if w == nil || w.dropped {
			continue
		}
		if r.live > 0 {
			r.live--
		}
		return w
	}
	return nil
}

func (r *ring) walk(fn func(*Waiter)) {
	for i := 0; i < r.n; i++ {
		w := r.at(i)
		if w == nil || w.dropped {
			continue
		}
		fn(w)
	}
}

func (r *ring) at(i int) *Waiter {
	j := r.head + i
	n := len(r.buf)
	if n == 0 {
		return nil
	}
	if j >= n {
		j -= n
	}
	return r.buf[j]
}

func (r *ring) set(i int, w *Waiter) {
	j := r.head + i
	n := len(r.buf)
	if j >= n {
		j -= n
	}
	r.buf[j] = w
}

func (k *Keyed) bucket(t Target) *bucket {
	key := targetKey(t)
	b := k.buckets[key]
	if b != nil {
		return b
	}
	b = &bucket{target: t}
	k.buckets[key] = b
	return b
}

func (k *Keyed) dropBucket(b *bucket) {
	if !b.idle() {
		return
	}
	k.unindex(b)
	k.unindexSite(b)
	delete(k.buckets, targetKey(b.target))
}

func targetKey(t Target) string {
	if t.Link != "" {
		return t.Link
	}
	if len(t.Hosts) == 0 {
		return ""
	}
	return "\x00" + strings.Join(t.Hosts, "\x00")
}

func (k *Keyed) index(b *bucket) {
	if b.onHost || b.waiting == 0 || len(b.target.Hosts) == 0 {
		return
	}
	b.onHost = true
	for _, h := range b.target.Hosts {
		set := k.hostWait[h]
		if set == nil {
			set = make(map[*bucket]struct{})
			k.hostWait[h] = set
		}
		set[b] = struct{}{}
	}
}

func (k *Keyed) unindex(b *bucket) {
	if b == nil || !b.onHost {
		return
	}
	b.onHost = false
	for _, h := range b.target.Hosts {
		set := k.hostWait[h]
		delete(set, b)
		if len(set) == 0 {
			delete(k.hostWait, h)
		}
	}
}

// grantHosts drains other links that were waiting on a host this release
// freed. The link that just released is drained by the caller. A single
// other bucket is granted without allocating a snapshot; a longer list
// is copied so unindex can delete from the map being walked.
func (k *Keyed) grantHosts(hosts []string, origin *bucket) {
	for _, h := range hosts {
		set := k.hostWait[h]
		if len(set) == 0 {
			continue
		}
		if len(set) == 1 {
			for other := range set {
				if other != origin {
					k.grantWhile(other)
				}
			}
			continue
		}
		others := make([]*bucket, 0, len(set))
		for other := range set {
			if other != origin {
				others = append(others, other)
			}
		}
		for _, other := range others {
			k.grantWhile(other)
		}
	}
}

func (k *Keyed) grantWhile(b *bucket) {
	for k.grantOne(b) {
	}
}

// grantOne hands one free slot on b to the lane the scheduler chooses.
// The head of that lane is the oldest waiter. A head that does not fit
// blocks only its own lane, and a link that does not fit is skipped, so
// one saturated link cannot head-of-line block another. The choice is
// O(lanes).
func (k *Keyed) grantOne(b *bucket) bool {
	if b == nil || b.waiting == 0 {
		return false
	}
	var pending [3]int
	var heads [3]*Waiter
	for i := range b.q {
		h := b.q[i].headLive()
		if h == nil || !k.fits(h.target) {
			continue
		}
		heads[i] = h
		pending[i] = b.q[i].live
	}
	ready := pending[0] > 0 || pending[1] > 0 || pending[2] > 0
	if !ready {
		return false
	}
	idx := -1
	if lane, _, ok := k.alloc.GrantAt(k.schedCap(), b.active, pending); ok {
		idx = lanes.Index(lane)
		if pending[idx] == 0 {
			idx = -1
		}
	}
	if idx < 0 {
		for i, n := range pending {
			if n > 0 {
				idx = i
				break
			}
		}
	}
	if idx < 0 || heads[idx] == nil {
		return false
	}
	w := b.q[idx].popLive()
	if w == nil {
		return false
	}
	if !k.fits(w.target) {
		// The slot disappeared between the peek and the pop. Put the
		// waiter back; grantWhile stops because this call returns false.
		b.q[idx].push(w)
		return false
	}
	k.take(w.target)
	k.noteSiteLocked(w.target, 1)
	b.active[idx]++
	if b.waiting > 0 {
		b.waiting--
	}
	if k.live > 0 {
		k.live--
	}
	if b.waiting == 0 {
		k.unindex(b)
		k.unindexSite(b)
	}
	w.permit = &Permit{k: k, target: w.target, bucket: b, lane: idx}
	w.granted = true
	close(w.ready)
	k.opened()
	return true
}

func (k *Keyed) schedCap() int {
	if k.linkN > 0 {
		return k.linkN
	}
	if k.hostN > 0 {
		return k.hostN
	}
	return 1
}

// headLive is the oldest waiter that has not been cancelled.
func (r *ring) headLive() *Waiter {
	for i := 0; i < r.n; i++ {
		w := r.at(i)
		if w != nil && !w.dropped {
			return w
		}
	}
	return nil
}
