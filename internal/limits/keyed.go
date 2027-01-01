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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/lanes"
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
	bucket   *bucket
	lane     int
	id       string
	released atomic.Bool
}

// Release returns the slots. A second call does nothing.
func (p *Permit) Release(ctx context.Context) {
	if p == nil || p.k == nil {
		return
	}
	if !p.released.CompareAndSwap(false, true) {
		return
	}
	p.k.release(ctx, p.id, p.target, p.bucket, p.lane)
}

// Keyed is the per-host and per-link semaphore, plus the bounded
// holding queue those caps share.
//
// With no Fleet, the counts live in this process: another replica has
// its own Keyed and does not see these slots. With a Fleet, the
// configured cap is the fleet ceiling. A job that cannot take a fleet
// slot waits in this process's holding queue.
//
// A zero per-host or per-link value is unlimited and never queues a
// job on that axis. Both axes are taken together: a job either gets
// every host slot and the link slot, or it waits. Waiters for one link
// are kept per lane and drained by the lane weights, with the same low
// floor the fetch loop uses. A grant skips a link that is still full,
// so one saturated link does not head-of-line block another.
type Keyed struct {
	mu    sync.Mutex
	hostN int
	linkN int
	holdN int

	hosts map[string]int
	links map[string]int
	inN   map[string]int
	outN  map[string]int
	// siteAt is when this replica last admitted a job for a site.
	siteAt map[string]time.Time

	buckets  map[string]*bucket
	hostWait map[string]map[*bucket]struct{}
	siteWait map[string]map[*bucket]struct{}
	live     int
	alloc    *lanes.Allocator

	listeners []chan struct{}

	fleet       Fleet
	agent       string
	fleetSeq    atomic.Uint64
	fleetNotify chan struct{}
	pending     int

	lim       config.Limits
	sitesOn   bool
	rates     RateSource
	fleetSnap FleetRates
	selfSnap  ReplicaSample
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
	bucket  *bucket
	granted bool
	dropped bool
	id      string
	fleet   bool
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
	if lim.MaxInBps < 0 || lim.MaxOutBps < 0 || lim.MaxTotalBps < 0 {
		return nil, errors.New("limits: throughput caps must be greater than or equal to 0")
	}
	alloc, err := lanes.New(1, lanes.DefaultWeights())
	if err != nil {
		return nil, err
	}
	return &Keyed{
		hostN:       lim.PerHost,
		linkN:       lim.PerLink,
		holdN:       lim.HoldingQueue,
		lim:         lim,
		sitesOn:     lim.RateLimited(),
		hosts:       make(map[string]int),
		links:       make(map[string]int),
		inN:         make(map[string]int),
		outN:        make(map[string]int),
		siteAt:      make(map[string]time.Time),
		buckets:     make(map[string]*bucket),
		hostWait:    make(map[string]map[*bucket]struct{}),
		siteWait:    make(map[string]map[*bucket]struct{}),
		alloc:       alloc,
		fleetNotify: make(chan struct{}),
		fleetSnap:   FleetRates{Sites: make(map[string]SiteLoad)},
	}, nil
}

// SetFleet makes the configured caps fleet-wide. agent is this
// replica's id, stored on each lease. Call it before any Acquire.
// A nil fleet leaves the in-process semaphore in place.
func (k *Keyed) SetFleet(f Fleet, agent string) {
	if k == nil {
		return
	}
	k.fleet = f
	k.agent = agent
}

func (k *Keyed) fleetMode() bool {
	return k != nil && k.fleet != nil && (k.hostN > 0 || k.linkN > 0 || k.sitesOn)
}

// RateLimited reports that at least one per-RSE throughput cap is set.
func (k *Keyed) RateLimited() bool {
	return k != nil && k.sitesOn
}

// SetScheduler installs the lane weights used to drain a full link.
// A nil allocator leaves the default 60/30/10 weights in place. Call it
// before any Acquire; it is not safe to change during a drain.
func (k *Keyed) SetScheduler(a *lanes.Allocator) {
	if k == nil || a == nil {
		return
	}
	k.alloc = a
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
	permit, w, err := k.BeginID(ctx, "", target, lease)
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
func (k *Keyed) Begin(ctx context.Context, target Target, lease Lease) (*Permit, *Waiter, error) {
	return k.BeginID(ctx, "", target, lease)
}

// BeginID is Begin for one transfer. id is the fleet lease key. An
// empty id is filled with a local sequence when a Fleet is installed,
// so tests can call Acquire without inventing ids. Production passes
// the transfer id.
func (k *Keyed) BeginID(ctx context.Context, id string, target Target, lease Lease) (*Permit, *Waiter, error) {
	if k == nil {
		return nil, nil, errors.New("limits: gate is nil")
	}
	if ctx == nil {
		return nil, nil, errors.New("limits: nil context")
	}
	target = normalize(target)
	if k.sitesOn {
		_ = k.RefreshRates(ctx)
	}
	if k.fleetMode() {
		return k.beginFleet(ctx, id, target, lease)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	b := k.bucket(target)
	lane := lanes.Index(target.Lane)
	if k.fits(target) {
		k.take(target)
		k.noteSiteLocked(target, 1)
		b.active[lane]++
		return &Permit{k: k, target: target, bucket: b, lane: lane}, nil, nil
	}
	if k.live >= k.holdN {
		k.dropBucket(b)
		return nil, nil, ErrFull
	}
	w := &Waiter{
		target: target,
		lease:  lease,
		ready:  make(chan struct{}),
		bucket: b,
	}
	b.q[lane].push(w)
	b.waiting++
	k.live++
	k.index(b)
	k.indexSite(b)
	return nil, w, nil
}

func (k *Keyed) beginFleet(ctx context.Context, id string, target Target, lease Lease) (*Permit, *Waiter, error) {
	if id == "" {
		id = k.agent + "-local-" + strconv.FormatUint(k.fleetSeq.Add(1), 10)
	}
	if k.agent == "" {
		return nil, nil, errors.New("limits: fleet agent id is empty")
	}
	k.mu.Lock()
	siteOK := k.siteFitsLocked(target)
	k.mu.Unlock()
	if !siteOK {
		k.mu.Lock()
		defer k.mu.Unlock()
		b := k.bucket(target)
		lane := lanes.Index(target.Lane)
		if k.live >= k.holdN {
			k.dropBucket(b)
			return nil, nil, ErrFull
		}
		w := &Waiter{
			target: target,
			lease:  lease,
			ready:  make(chan struct{}),
			bucket: b,
			id:     id,
			fleet:  true,
		}
		b.q[lane].push(w)
		b.waiting++
		k.live++
		k.index(b)
		k.indexSite(b)
		return nil, w, nil
	}
	var err error
	for range 8 {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = k.fleet.TryAcquire(attempt, id, k.agent, target)
		cancel()
		if err == nil || errors.Is(err, ErrFleetFull) {
			break
		}
	}
	if err == nil {
		k.mu.Lock()
		defer k.mu.Unlock()
		b := k.bucket(target)
		lane := lanes.Index(target.Lane)
		k.take(target)
		k.noteSiteLocked(target, 1)
		b.active[lane]++
		return &Permit{k: k, target: target, bucket: b, lane: lane, id: id}, nil, nil
	}
	if !errors.Is(err, ErrFleetFull) {
		return nil, nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	b := k.bucket(target)
	lane := lanes.Index(target.Lane)
	if k.live >= k.holdN {
		k.dropBucket(b)
		return nil, nil, ErrFull
	}
	w := &Waiter{
		target: target,
		lease:  lease,
		ready:  make(chan struct{}),
		bucket: b,
		id:     id,
		fleet:  true,
	}
	b.q[lane].push(w)
	b.waiting++
	k.live++
	k.index(b)
	k.indexSite(b)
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
	if w.fleet {
		return k.waitFleet(ctx, w)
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
	if k.live < k.holdN {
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
	leases := make([]Lease, 0, k.live)
	for _, b := range k.buckets {
		for i := range b.q {
			b.q[i].walk(func(w *Waiter) {
				if w.lease != nil && !w.granted {
					leases = append(leases, w.lease)
				}
			})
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
	return k.live+k.pending >= k.holdN
}

// Vacant is how many more waiters the holding queue can accept.
// The fetch loop does not pull more than this, so one batch cannot
// park jobs past the bound. A job that fits does not use a vacancy.
func (k *Keyed) Vacant() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	n := k.holdN - k.live - k.pending
	if n < 0 {
		return 0
	}
	return n
}

// Waiting is the number of jobs in the holding queue.
func (k *Keyed) Waiting() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.live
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

func (k *Keyed) release(ctx context.Context, id string, target Target, b *bucket, lane int) {
	if k.fleetMode() && id != "" {
		rel, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		for range 8 {
			if err := k.fleet.Release(rel, id, k.agent, target); err == nil {
				break
			}
		}
		cancel()
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if b != nil && lane >= 0 && lane < len(b.active) && b.active[lane] > 0 {
		b.active[lane]--
	}
	k.give(target)
	k.noteSiteLocked(target, -1)
	if k.fleetMode() {
		k.nudgeLocked()
		k.dropBucket(b)
		return
	}
	if b != nil {
		k.grantWhile(b)
	}
	k.grantHosts(target.Hosts, b)
	k.grantSitesLocked()
	k.dropBucket(b)
}

// Refresh extends the fleet lease for an admitted transfer. A gate
// with no Fleet returns nil.
func (k *Keyed) Refresh(ctx context.Context, id string, target Target) error {
	if k == nil || !k.fleetMode() {
		return nil
	}
	if ctx == nil {
		return errors.New("limits: nil context")
	}
	return k.fleet.Refresh(ctx, id, k.agent, normalize(target))
}

// RefreshMany extends every listed lease. A gate with no Fleet returns nil.
func (k *Keyed) RefreshMany(ctx context.Context, holds []Held) error {
	if k == nil || !k.fleetMode() || len(holds) == 0 {
		return nil
	}
	if ctx == nil {
		return errors.New("limits: nil context")
	}
	for i := range holds {
		holds[i].Target = normalize(holds[i].Target)
	}
	return k.fleet.RefreshMany(ctx, k.agent, holds)
}

// NoteAdmit records a job whose fleet acquire has not finished.
// The fetch loop counts it against the holding-queue bound so a
// batch cannot park more waiters than the queue allows.
func (k *Keyed) NoteAdmit() {
	if k == nil || !k.fleetMode() {
		return
	}
	k.mu.Lock()
	k.pending++
	k.mu.Unlock()
}

// DoneAdmit drops a NoteAdmit reservation after Begin returns.
func (k *Keyed) DoneAdmit() {
	if k == nil || !k.fleetMode() {
		return
	}
	k.mu.Lock()
	if k.pending > 0 {
		k.pending--
	}
	k.opened()
	k.mu.Unlock()
}

// FleetMode reports that caps are enforced by the shared limiter.
func (k *Keyed) FleetMode() bool {
	return k.fleetMode()
}

// Watch asks the Fleet for slot-release notices. A gate with no Fleet
// returns a nil channel.
func (k *Keyed) Watch(ctx context.Context) (<-chan struct{}, error) {
	if k == nil || k.fleet == nil {
		return nil, nil
	}
	return k.fleet.Watch(ctx)
}

// Nudge wakes fleet waiters so they retry TryAcquire.
func (k *Keyed) Nudge() {
	if k == nil {
		return
	}
	k.mu.Lock()
	k.nudgeLocked()
	k.mu.Unlock()
}

func (k *Keyed) nudgeLocked() {
	if k.fleetNotify == nil {
		k.fleetNotify = make(chan struct{})
		return
	}
	close(k.fleetNotify)
	k.fleetNotify = make(chan struct{})
}

func (k *Keyed) waitFleet(ctx context.Context, w *Waiter) (*Permit, error) {
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		if k.sitesOn {
			_ = k.RefreshRates(ctx)
		}
		k.mu.Lock()
		notify := k.fleetNotify
		dropped := w.dropped
		k.mu.Unlock()
		if dropped {
			return nil, context.Canceled
		}
		// Every waiter retries. The KV writer batches concurrent
		// acquires on one key, so a freed slot is not handed out by
		// one serial round trip per waiter.
		permit, err := k.tryWaitFleet(ctx, w)
		if permit != nil {
			return permit, nil
		}
		if err != nil && ctx.Err() != nil {
			k.mu.Lock()
			k.remove(w)
			k.mu.Unlock()
			return nil, ctx.Err()
		}
		// A KV conflict or a blip leaves the waiter queued.
		// Returning the error would NAK the job.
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
			if w.permit != nil {
				return w.permit, nil
			}
			return nil, context.Canceled
		case <-notify:
		case <-tick.C:
		}
	}
}

func (k *Keyed) tryWaitFleet(ctx context.Context, w *Waiter) (*Permit, error) {
	k.mu.Lock()
	siteOK := k.siteFitsLocked(w.target)
	k.mu.Unlock()
	if !siteOK {
		return nil, nil
	}
	attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := k.fleet.TryAcquire(attempt, w.id, k.agent, w.target)
	cancel()
	if errors.Is(err, ErrFleetFull) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	k.mu.Lock()
	dropped := w.dropped
	granted := w.granted
	permit := w.permit
	if dropped {
		k.mu.Unlock()
		rel, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = k.fleet.Release(rel, w.id, k.agent, w.target)
		relCancel()
		return nil, context.Canceled
	}
	if granted {
		k.mu.Unlock()
		return permit, nil
	}
	k.remove(w)
	b := w.bucket
	lane := lanes.Index(w.target.Lane)
	k.take(w.target)
	k.noteSiteLocked(w.target, 1)
	if b != nil {
		b.active[lane]++
	}
	p := &Permit{k: k, target: w.target, bucket: b, lane: lane, id: w.id}
	w.permit = p
	w.granted = true
	k.mu.Unlock()
	return p, nil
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
	return k.siteFitsLocked(t)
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

func (k *Keyed) remove(w *Waiter) {
	if w == nil || w.dropped || w.granted {
		return
	}
	w.dropped = true
	if w.bucket != nil {
		i := lanes.Index(w.target.Lane)
		w.bucket.q[i].dropLive()
		if w.bucket.waiting > 0 {
			w.bucket.waiting--
		}
		if w.bucket.waiting == 0 {
			k.unindex(w.bucket)
			k.unindexSite(w.bucket)
		}
	}
	if k.live > 0 {
		k.live--
	}
	k.opened()
}

// opened wakes Room when a queue slot may have freed. Listeners retry
// Acquire, which returns ErrFull again if the slot was taken.
func (k *Keyed) opened() {
	if k.live >= k.holdN {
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
		return Target{Link: t.Link, Lane: t.Lane}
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
	return Target{Hosts: hosts, Link: t.Link, SrcRSE: t.SrcRSE, DstRSE: t.DstRSE, Lane: t.Lane}
}
