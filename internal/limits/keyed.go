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
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/dynamic-entropy/rta/internal/config"
)

// ErrFull means the job would have to wait and the holding queue is
// already at its bound. The job was not queued. The fetch loop treats
// this as backpressure and stops pulling. A job whose host and link
// both have a free slot is not rejected: it never needs a queue slot.
var ErrFull = errors.New("limits: holding queue is full")

// Lease is a job waiting for a slot. Beat calls Heartbeat while the
// job sits in the holding queue. A nil Lease skips the call. Heartbeat
// runs without the gate lock held.
type Lease interface {
	Heartbeat(ctx context.Context) error
}

// Permit is one granted claim. Release returns the host and link
// slots and wakes the next waiter that fits. Release is safe to call
// twice and safe on a nil permit. Do not copy a Permit.
type Permit struct {
	k        *Keyed
	target   Target
	released atomic.Bool
}

// Release returns the slots. A second call does nothing.
func (p *Permit) Release() {
	if p == nil || p.k == nil {
		return
	}
	if !p.released.CompareAndSwap(false, true) {
		return
	}
	p.k.release(p.target)
}

// Keyed is the per-host and per-link semaphore, plus the bounded
// holding queue those caps share.
//
// A zero per-host or per-link value is unlimited and never queues a
// job on that axis. Both axes are taken together: a job either gets
// every host slot and the link slot, or it waits. Waiters are kept in
// arrival order, but a grant skips a waiter whose key is still full,
// so one saturated link does not head-of-line block another.
type Keyed struct {
	mu    sync.Mutex
	hostN int
	linkN int
	holdN int

	hosts map[string]int
	links map[string]int

	waiters   []*Waiter
	listeners []chan struct{}
}

// Waiter is one job in the holding queue.
//
// Begin returns a Waiter when the job had to wait. Wait blocks until
// that job is granted a slot or ctx is cancelled. The supervisor calls
// Begin on its fetch loop, so the queue length is updated before the
// next pull is decided, and Wait on the job goroutine.
type Waiter struct {
	target  Target
	lease   Lease
	ready   chan struct{}
	permit  *Permit
	granted bool
}

// New builds a gate from the limits section of the config.
//
// PerHost and PerLink may be zero, which means unlimited. HoldingQueue
// must be at least 1. New does not compare the caps with max_active;
// config validation does that before the process starts.
func New(lim config.Limits) (*Keyed, error) {
	if lim.PerHost < 0 {
		return nil, errors.New("limits: per_host must be greater than or equal to 0")
	}
	if lim.PerLink < 0 {
		return nil, errors.New("limits: per_link must be greater than or equal to 0")
	}
	if lim.HoldingQueue < 1 {
		return nil, errors.New("limits: holding_queue must be greater than or equal to 1")
	}
	return &Keyed{
		hostN: lim.PerHost,
		linkN: lim.PerLink,
		holdN: lim.HoldingQueue,
		hosts: make(map[string]int),
		links: make(map[string]int),
	}, nil
}

// Acquire claims target.
//
// A job that fits takes its slots and returns. It does not enter the
// holding queue, even when that queue is full. A job that does not fit
// waits in the queue until a slot opens or ctx is cancelled. While it
// waits, Beat heartbeats lease, and onHold is called once after the
// job is queued and before the wait blocks. onHold runs without the
// gate lock held, so it may re-enter the gate. A nil onHold is fine.
//
// When the queue cannot take another waiter, Acquire returns ErrFull
// without waiting and without calling onHold. Cancelling ctx removes
// the waiter and returns ctx.Err(). If the slot was granted in the
// same moment, Acquire returns the permit; the caller still Releases it.
func (k *Keyed) Acquire(ctx context.Context, target Target, lease Lease, onHold func()) (*Permit, error) {
	if k == nil {
		return nil, errors.New("limits: gate is nil")
	}
	if ctx == nil {
		return nil, errors.New("limits: nil context")
	}
	// A cancelled caller must not take a slot. Begin itself does not
	// look at ctx, because the fetch loop uses it before the next pull.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	permit, w, err := k.Begin(target, lease)
	if err != nil || permit != nil {
		return permit, err
	}
	if onHold != nil {
		onHold()
	}
	return k.Wait(ctx, w)
}

// Begin claims target without waiting.
//
// A granted permit means the job is running and was not queued. A
// Waiter means the job is in the holding queue; call Wait. ErrFull
// means the job would have to wait and the queue is at its bound;
// nothing was queued. Begin does not consult ctx, so a fetch loop can
// record the queue length before it pulls again.
func (k *Keyed) Begin(target Target, lease Lease) (*Permit, *Waiter, error) {
	if k == nil {
		return nil, nil, errors.New("limits: gate is nil")
	}
	target = normalize(target)
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.fits(target) {
		k.take(target)
		return &Permit{k: k, target: target}, nil, nil
	}
	if len(k.waiters) >= k.holdN {
		return nil, nil, ErrFull
	}
	w := &Waiter{
		target: target,
		lease:  lease,
		ready:  make(chan struct{}),
	}
	k.waiters = append(k.waiters, w)
	return nil, w, nil
}

// Wait blocks until w is granted a slot or ctx is cancelled.
//
// Cancelling ctx removes w and returns ctx.Err(). If the slot was
// granted in the same moment, Wait returns the permit and the caller
// Releases it. A nil Waiter returns an error.
func (k *Keyed) Wait(ctx context.Context, w *Waiter) (*Permit, error) {
	if k == nil {
		return nil, errors.New("limits: gate is nil")
	}
	if w == nil {
		return nil, errors.New("limits: waiter is nil")
	}
	if ctx == nil {
		return nil, errors.New("limits: nil context")
	}
	select {
	case <-ctx.Done():
		k.mu.Lock()
		if w.granted {
			p := w.permit
			k.mu.Unlock()
			return p, nil
		}
		k.remove(w)
		k.mu.Unlock()
		return nil, ctx.Err()
	case <-w.ready:
		return w.permit, nil
	}
}

// Room waits until the holding queue can accept another waiter, or
// until ctx ends. It returns immediately when the queue is not full.
// A job that fits does not need Room; Acquire grants it anyway.
func (k *Keyed) Room(ctx context.Context) error {
	if k == nil {
		return errors.New("limits: gate is nil")
	}
	if ctx == nil {
		return errors.New("limits: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	k.mu.Lock()
	if len(k.waiters) < k.holdN {
		k.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	k.listeners = append(k.listeners, ch)
	k.mu.Unlock()

	select {
	case <-ctx.Done():
		k.mu.Lock()
		k.dropListener(ch)
		k.mu.Unlock()
		return ctx.Err()
	case <-ch:
		return nil
	}
}

// Beat heartbeats every job waiting in the holding queue.
//
// One call walks the queue once. Heartbeat errors are joined and
// returned. The waiter stays queued: the caller cancels that job's
// Acquire to drop it. A cancelled ctx stops the walk and returns
// ctx.Err() without hiding the heartbeats already sent.
func (k *Keyed) Beat(ctx context.Context) error {
	if k == nil {
		return errors.New("limits: gate is nil")
	}
	if ctx == nil {
		return errors.New("limits: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	k.mu.Lock()
	leases := make([]Lease, 0, len(k.waiters))
	for _, w := range k.waiters {
		if w.lease != nil && !w.granted {
			leases = append(leases, w.lease)
		}
	}
	k.mu.Unlock()

	var errs []error
	for _, lease := range leases {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(errs, err)...)
		}
		if err := lease.Heartbeat(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Full reports that the holding queue cannot take another waiter.
// The fetch loop stops pulling when this is true. A transfer that
// already fits is not affected: Acquire still grants it.
func (k *Keyed) Full() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.waiters) >= k.holdN
}

// Vacant is how many more waiters the holding queue can accept.
// The fetch loop does not pull more than this, so one batch cannot
// park jobs past the bound. A job that fits does not use a vacancy.
func (k *Keyed) Vacant() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := k.holdN - len(k.waiters)
	if n < 0 {
		return 0
	}
	return n
}

// Waiting is the number of jobs in the holding queue.
func (k *Keyed) Waiting() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.waiters)
}

// HostInUse is how many granted transfers currently hold host.
func (k *Keyed) HostInUse(host string) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.hosts[host]
}

// LinkInUse is how many granted transfers currently hold link.
func (k *Keyed) LinkInUse(link string) int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.links[link]
}

func (k *Keyed) release(target Target) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.give(target)
	k.promote()
}

func (k *Keyed) fits(t Target) bool {
	if k.hostN > 0 {
		for _, h := range t.Hosts {
			if k.hosts[h] >= k.hostN {
				return false
			}
		}
	}
	if k.linkN > 0 && t.Link != "" {
		if k.links[t.Link] >= k.linkN {
			return false
		}
	}
	return true
}

func (k *Keyed) take(t Target) {
	if k.hostN > 0 {
		for _, h := range t.Hosts {
			k.hosts[h]++
		}
	}
	if k.linkN > 0 && t.Link != "" {
		k.links[t.Link]++
	}
}

func (k *Keyed) give(t Target) {
	if k.hostN > 0 {
		for _, h := range t.Hosts {
			n := k.hosts[h] - 1
			if n <= 0 {
				delete(k.hosts, h)
			} else {
				k.hosts[h] = n
			}
		}
	}
	if k.linkN > 0 && t.Link != "" {
		n := k.links[t.Link] - 1
		if n <= 0 {
			delete(k.links, t.Link)
		} else {
			k.links[t.Link] = n
		}
	}
}

// promote grants every queued job that now fits, oldest first, and
// leaves the ones that do not. Skipping a saturated key is what keeps
// one link from blocking the rest of the queue.
func (k *Keyed) promote() {
	kept := make([]*Waiter, 0, len(k.waiters))
	moved := false
	for _, w := range k.waiters {
		if w.granted {
			continue
		}
		if !k.fits(w.target) {
			kept = append(kept, w)
			continue
		}
		k.take(w.target)
		w.permit = &Permit{k: k, target: w.target}
		w.granted = true
		moved = true
		close(w.ready)
	}
	k.waiters = kept
	if moved {
		k.opened()
	}
}

func (k *Keyed) remove(w *Waiter) {
	for i, cur := range k.waiters {
		if cur != w {
			continue
		}
		k.waiters = append(k.waiters[:i], k.waiters[i+1:]...)
		k.opened()
		return
	}
}

// opened wakes Room when a queue slot may have freed. Listeners retry
// Acquire, which returns ErrFull again if the slot was taken.
func (k *Keyed) opened() {
	if len(k.waiters) >= k.holdN {
		return
	}
	for _, ch := range k.listeners {
		close(ch)
	}
	k.listeners = nil
}

func (k *Keyed) dropListener(ch chan struct{}) {
	for i, cur := range k.listeners {
		if cur != ch {
			continue
		}
		k.listeners = append(k.listeners[:i], k.listeners[i+1:]...)
		return
	}
}

func normalize(t Target) Target {
	if len(t.Hosts) == 0 {
		return Target{Link: t.Link}
	}
	seen := make(map[string]struct{}, len(t.Hosts))
	hosts := make([]string, 0, len(t.Hosts))
	for _, h := range t.Hosts {
		if h == "" {
			continue
		}
		if _, ok := seen[h]; ok {
			continue
		}
		seen[h] = struct{}{}
		hosts = append(hosts, h)
	}
	slices.Sort(hosts)
	return Target{Hosts: hosts, Link: t.Link}
}
