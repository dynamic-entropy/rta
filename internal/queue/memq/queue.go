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
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

const (
	// DefaultAckWait is the lease from the design: a dead agent loses
	// its jobs after two minutes unless it heartbeats.
	DefaultAckWait = 120 * time.Second

	// DefaultMaxDeliver is how many times a job is handed out. A later
	// nak or expiry terminates it.
	DefaultMaxDeliver = 5

	// jobDuplicates is the RTA_JOBS dedup window.
	jobDuplicates = 15 * time.Minute

	// resultDuplicates is the RTA_RESULTS dedup window.
	resultDuplicates = time.Hour
)

// Options configures a Queue. Zero AckWait and MaxDeliver select the defaults.
type Options struct {
	// AckWait is the lease length when BackOff is empty. When BackOff is
	// set it must equal BackOff[0], matching nats-server checkConfig.
	// Zero selects DefaultAckWait.
	AckWait time.Duration

	// BackOff replaces AckWait as the delay before an automatic
	// redelivery. Index n-1 is the lease for delivery n. The last entry
	// is reused once n runs past the slice. Nil means every lease is AckWait.
	BackOff []time.Duration

	// MaxDeliver caps how many times a job is fetched. Zero selects
	// DefaultMaxDeliver.
	MaxDeliver int

	// CancelTTL is how long a cancel tombstone stays. Zero keeps it
	// until the process drops it. Expiry is delivered as a purge.
	CancelTTL time.Duration

	// Clock, when set, is the time source. Advance wakes blocked fetches
	// and expires leases at the new time. A nil Clock uses time.Now and
	// arms a timer for the next lease, nak delay, or cancel TTL so an
	// idle Fetch still wakes.
	Clock *Clock
}

// Queue is an in-memory broker. The zero value is not usable; call New.
type Queue struct {
	mu         sync.Mutex
	ackWait    time.Duration
	backOff    []time.Duration
	maxDeliver int
	cancelTTL  time.Duration
	clock      *Clock
	unlisten   func()
	timer      *time.Timer

	nextID  uint64
	fresh   map[msg.Lane][]*message
	retries map[msg.Lane][]*message
	// waiting holds positive-delay naks until readyAt. They are not on
	// the redelivery queue yet. processNak removes a delayed sequence
	// from rdq; checkPending appends it only once the delay has elapsed.
	waiting  map[msg.Lane][]*message
	inflight map[uint64]*jobDelivery
	wake     chan struct{}
	waiters  int

	jobDedup    map[string]time.Time
	results     []*msg.TransferResult
	resultDedup map[string]time.Time

	cancels     map[string]*cancelRec
	cancelOrder []string
	cancelRev   uint64
	watchers    []*watcher
	// cancelMuted drops live watch events. ResumeCancels clears it and
	// sends CancelResync without replaying what was missed.
	cancelMuted bool

	states   map[string]*stateEntry
	stateRev uint64

	tokenHandler TokenHandler

	closed   bool
	closedCh chan struct{}
}

// TokenHandler answers a token request. It must return when ctx ends.
// The queue does not call it while holding its lock.
type TokenHandler func(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error)

type message struct {
	id         uint64
	job        *msg.TransferJob
	deliveries uint64
	readyAt    time.Time
	holder     *jobDelivery
	acked      bool
	terminated bool
}

type stateEntry struct {
	raw []byte
	rev uint64
}

// New returns an empty broker. Close it when the test is done so watched
// cancels do not leak goroutines.
func New(opts Options) *Queue {
	ackWait := opts.AckWait
	if ackWait <= 0 {
		ackWait = DefaultAckWait
	}
	// checkConfig overwrites AckWait with BackOff[0]. Pedantic mode
	// rejects the consumer when they differ, so a configured backoff
	// always runs with AckWait == BackOff[0].
	if len(opts.BackOff) > 0 && opts.BackOff[0] > 0 {
		ackWait = opts.BackOff[0]
	}
	maxDeliver := opts.MaxDeliver
	if maxDeliver <= 0 {
		maxDeliver = DefaultMaxDeliver
	}
	lanes := map[msg.Lane][]*message{msg.LaneHigh: nil, msg.LaneNormal: nil, msg.LaneLow: nil}
	q := &Queue{
		ackWait:     ackWait,
		backOff:     slices.Clone(opts.BackOff),
		maxDeliver:  maxDeliver,
		cancelTTL:   opts.CancelTTL,
		clock:       opts.Clock,
		fresh:       lanes,
		retries:     map[msg.Lane][]*message{msg.LaneHigh: nil, msg.LaneNormal: nil, msg.LaneLow: nil},
		waiting:     map[msg.Lane][]*message{msg.LaneHigh: nil, msg.LaneNormal: nil, msg.LaneLow: nil},
		inflight:    make(map[uint64]*jobDelivery),
		wake:        make(chan struct{}),
		jobDedup:    make(map[string]time.Time),
		resultDedup: make(map[string]time.Time),
		cancels:     make(map[string]*cancelRec),
		states:      make(map[string]*stateEntry),
		closedCh:    make(chan struct{}),
	}
	if opts.Clock != nil {
		q.unlisten = opts.Clock.listen(q.kick)
	}
	return q
}

func (q *Queue) kick() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	// Always wake fetchers. A nak delay can become ready without a lease
	// expiring, and expireLocked only requeues lost leases.
	now := q.now()
	q.expireLocked(now)
	q.promoteDelayedLocked(now)
	q.expireCancelsLocked(now)
	q.broadcastLocked()
	q.armLocked()
}

// PublishJob validates job with msg.Encode and appends it to its lane.
// A second publish of the same transfer id inside the duplicates window
// succeeds and does not enqueue another copy.
func (q *Queue) PublishJob(ctx context.Context, job *msg.TransferJob) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	raw, err := msg.Encode(job)
	if err != nil {
		return fmt.Errorf("queue: publish job: %w", err)
	}
	parsed, err := msg.ParseTransferJob(raw)
	if err != nil {
		return fmt.Errorf("queue: publish job: %w", err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return queue.ErrClosed
	}
	now := q.now()
	if until, ok := q.jobDedup[parsed.TransferID]; ok && now.Before(until) {
		return nil
	}
	q.jobDedup[parsed.TransferID] = now.Add(jobDuplicates)
	q.nextID++
	q.fresh[parsed.Lane] = append(q.fresh[parsed.Lane], &message{
		id:  q.nextID,
		job: parsed,
	})
	q.broadcastLocked()
	return nil
}

// Fetch implements queue.Broker.
func (q *Queue) Fetch(ctx context.Context, lane msg.Lane, limit int) ([]queue.Delivery, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	if !validLane(lane) {
		return nil, queue.ErrBadLane
	}
	if limit < 1 {
		return nil, errors.New("queue: fetch limit must be positive")
	}
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return nil, queue.ErrClosed
		}
		if err := ctx.Err(); err != nil {
			q.mu.Unlock()
			return nil, err
		}
		now := q.now()
		if q.expireLocked(now) || q.promoteDelayedLocked(now) {
			q.broadcastLocked()
		}
		q.expireCancelsLocked(now)
		got := q.takeLocked(lane, limit, now)
		q.armLocked()
		if len(got) > 0 {
			q.mu.Unlock()
			return got, nil
		}
		q.waiters++
		wake := q.wake
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			q.endWait()
			return nil, ctx.Err()
		case <-q.closedCh:
			q.endWait()
			return nil, queue.ErrClosed
		case <-wake:
			q.endWait()
		}
	}
}

// Pending implements queue.Broker. A message still inside its nak delay
// is not counted: Fetch would not hand it out yet.
func (q *Queue) Pending(ctx context.Context) (queue.LanePending, error) {
	st, err := q.Stats(ctx)
	if err != nil {
		return queue.LanePending{}, err
	}
	return st.Pending, nil
}

// Stats implements the consumer-info sample. AckPending is the number
// of deliveries currently held in each lane.
func (q *Queue) Stats(ctx context.Context) (queue.LaneStats, error) {
	if err := ctxOK(ctx); err != nil {
		return queue.LaneStats{}, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return queue.LaneStats{}, queue.ErrClosed
	}
	now := q.now()
	st := queue.LaneStats{
		Pending: queue.LanePending{
			High:   readyCount(q.fresh[msg.LaneHigh], now) + readyCount(q.retries[msg.LaneHigh], now) + readyCount(q.waiting[msg.LaneHigh], now),
			Normal: readyCount(q.fresh[msg.LaneNormal], now) + readyCount(q.retries[msg.LaneNormal], now) + readyCount(q.waiting[msg.LaneNormal], now),
			Low:    readyCount(q.fresh[msg.LaneLow], now) + readyCount(q.retries[msg.LaneLow], now) + readyCount(q.waiting[msg.LaneLow], now),
		},
	}
	for _, d := range q.inflight {
		if d == nil || d.msg == nil || d.msg.job == nil || d.msg.acked || d.msg.terminated {
			continue
		}
		switch d.msg.job.Lane {
		case msg.LaneHigh:
			st.AckPending.High++
		case msg.LaneLow:
			st.AckPending.Low++
		default:
			st.AckPending.Normal++
		}
	}
	return st, nil
}

func readyCount(msgs []*message, now time.Time) int {
	n := 0
	for _, m := range msgs {
		if m == nil || m.acked || m.terminated || m.holder != nil || m.readyAt.After(now) {
			continue
		}
		n++
	}
	return n
}

func (q *Queue) endWait() {
	q.mu.Lock()
	q.waiters--
	q.mu.Unlock()
}

func (q *Queue) fetchWaiters() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.waiters
}

// Close implements queue.Broker. It waits until cancel watches have stopped.
func (q *Queue) Close() error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	close(q.closedCh)
	watchers := slices.Clone(q.watchers)
	timer := q.timer
	q.timer = nil
	unlisten := q.unlisten
	q.unlisten = nil
	q.broadcastLocked()
	q.mu.Unlock()
	if unlisten != nil {
		unlisten()
	}
	if timer != nil {
		timer.Stop()
	}
	for _, w := range watchers {
		<-w.done
	}
	return nil
}

func (q *Queue) now() time.Time {
	if q.clock == nil {
		return time.Now()
	}
	return q.clock.Now()
}

func (q *Queue) broadcastLocked() {
	close(q.wake)
	q.wake = make(chan struct{})
}

// atCap reports whether a job has been handed out MaxDeliver times.
// maxDeliver is positive. A delivery count above MaxInt is already over
// any cap that fits in an int.
func (q *Queue) atCap(deliveries uint64) bool {
	if q.maxDeliver <= 0 || deliveries > uint64(math.MaxInt) {
		return true
	}
	return int(deliveries) >= q.maxDeliver
}

func (q *Queue) expireLocked(now time.Time) bool {
	if len(q.inflight) == 0 {
		return false
	}
	ids := make([]uint64, 0, len(q.inflight))
	for id, d := range q.inflight {
		if !now.Before(d.deadline) {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return false
	}
	slices.Sort(ids)
	due := map[msg.Lane][]*message{}
	for _, id := range ids {
		d := q.inflight[id]
		delete(q.inflight, id)
		d.lost = true
		if d.msg.holder == d {
			d.msg.holder = nil
		}
		if d.msg.acked || d.msg.terminated || q.atCap(d.msg.deliveries) {
			d.msg.terminated = true
			continue
		}
		d.msg.readyAt = time.Time{}
		lane := d.msg.job.Lane
		due[lane] = append(due[lane], d.msg)
	}
	if len(due) == 0 {
		return false
	}
	for lane, batch := range due {
		// checkPending sorts the batch by sequence, then
		// addToRedeliverQueue appends it. Anything already due stays ahead.
		q.retries[lane] = append(q.retries[lane], batch...)
	}
	return true
}

// promoteDelayedLocked appends positive-delay naks whose readyAt has
// arrived. checkPending sorts one expiry batch before addToRedeliverQueue
// appends it; here the sort key is the due time, then id, so a shorter
// delay stays ahead of a longer one that was requested first.
func (q *Queue) promoteDelayedLocked(now time.Time) bool {
	woke := false
	for _, lane := range []msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow} {
		src := q.waiting[lane]
		if len(src) == 0 {
			continue
		}
		var due, keep []*message
		for _, m := range src {
			if m.readyAt.After(now) {
				keep = append(keep, m)
				continue
			}
			due = append(due, m)
		}
		q.waiting[lane] = keep
		if len(due) == 0 {
			continue
		}
		slices.SortFunc(due, func(a, b *message) int {
			if c := a.readyAt.Compare(b.readyAt); c != 0 {
				return c
			}
			return cmp.Compare(a.id, b.id)
		})
		for _, m := range due {
			m.readyAt = time.Time{}
		}
		q.retries[lane] = append(q.retries[lane], due...)
		woke = true
	}
	return woke
}

// nakWait is how long a positive Nak stays ineligible.
// processNak (nats-server v2.15.3) sets the pending timestamp to
// now-AckWait+delay. checkPending expires it when the age reaches
// BackOff[rdc], and rdc is delivered-1 while this attempt is still
// outstanding. checkConfig sets AckWait = BackOff[0], so the wait is
// delay+BackOff[rdc]-BackOff[0]. On the first delivery that equals
// delay. A zero delay is not this path: it is an immediate plain NAK.
func (q *Queue) nakWait(delay time.Duration, delivered uint64) time.Duration {
	if delay <= 0 {
		return 0
	}
	if len(q.backOff) == 0 {
		return delay
	}
	wait := delay + q.leaseFor(delivered) - q.backOff[0]
	if wait < 0 {
		return 0
	}
	return wait
}

// leaseFor is BackOff[rdc] from checkPending, with rdc = delivered-1,
// clamped to the last entry. With no BackOff it is AckWait.
func (q *Queue) leaseFor(delivered uint64) time.Duration {
	if len(q.backOff) == 0 {
		return q.ackWait
	}
	idx := 0
	var n uint64 = 1
	for n < delivered && idx < len(q.backOff)-1 {
		n++
		idx++
	}
	return q.backOff[idx]
}

func (q *Queue) takeLocked(lane msg.Lane, limit int, now time.Time) []queue.Delivery {
	var out []queue.Delivery
	q.retries[lane] = q.drainLocked(q.retries[lane], limit, now, &out)
	if len(out) < limit {
		q.fresh[lane] = q.drainLocked(q.fresh[lane], limit, now, &out)
	}
	return out
}

func (q *Queue) drainLocked(src []*message, limit int, now time.Time, out *[]queue.Delivery) []*message {
	if len(src) == 0 {
		return src
	}
	kept := make([]*message, 0, len(src))
	for _, m := range src {
		if m.acked || m.terminated {
			continue
		}
		if m.holder != nil || m.readyAt.After(now) || len(*out) == limit {
			kept = append(kept, m)
			continue
		}
		m.deliveries++
		d := &jobDelivery{
			q:        q,
			msg:      m,
			n:        m.deliveries,
			deadline: now.Add(q.leaseFor(m.deliveries)),
		}
		m.holder = d
		q.inflight[m.id] = d
		*out = append(*out, d)
	}
	return kept
}

// armLocked schedules the real-clock wakeup for the soonest future
// deadline. A fake clock has no timer; Advance is the only wakeup.
func (q *Queue) armLocked() {
	if q.clock != nil || q.closed {
		return
	}
	if q.timer != nil {
		q.timer.Stop()
		q.timer = nil
	}
	when, ok := q.nextWakeLocked()
	if !ok {
		return
	}
	q.timer = time.AfterFunc(max(when.Sub(q.now()), 0), q.kick)
}

func (q *Queue) nextWakeLocked() (time.Time, bool) {
	var next time.Time
	var ok bool
	consider := func(t time.Time) {
		if t.IsZero() || !t.After(q.now()) {
			return
		}
		if !ok || t.Before(next) {
			next = t
			ok = true
		}
	}
	for _, d := range q.inflight {
		consider(d.deadline)
	}
	for _, lane := range []msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow} {
		for _, m := range q.retries[lane] {
			consider(m.readyAt)
		}
		for _, m := range q.waiting[lane] {
			consider(m.readyAt)
		}
	}
	for _, rec := range q.cancels {
		consider(rec.expires)
	}
	return next, ok
}

func (q *Queue) waitBlocked() error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		if q.fetchWaiters() > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("queue: fetch did not block")
		}
		runtime.Gosched()
	}
}

func validLane(lane msg.Lane) bool {
	switch lane {
	case msg.LaneHigh, msg.LaneNormal, msg.LaneLow:
		return true
	default:
		return false
	}
}

func ctxOK(ctx context.Context) error {
	if ctx == nil {
		return errors.New("queue: nil context")
	}
	return ctx.Err()
}
