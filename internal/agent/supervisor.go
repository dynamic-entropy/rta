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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/lanes"
	"github.com/dynamic-entropy/rta/internal/limits"
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

const settleTimeout = 15 * time.Second

// Supervisor pulls jobs, runs them, and settles their leases.
//
// Run fetches until ctx is cancelled. With no WithLane option it asks
// the lane scheduler which lane has the greatest deficit and fetches
// only that lane. Cancellation is the SIGTERM path: the caller closes
// ctx when the process is asked to stop. Run returns after the drain
// finishes. It is not safe to call Run twice.
type Supervisor struct {
	broker       queue.Broker
	exec         Executor
	lane         msg.Lane
	agentID      string
	maxActive    int
	fetchBatch   int
	heartbeat    time.Duration
	drainFor     time.Duration
	ackWait      time.Duration
	liveness     string
	log          *slog.Logger
	clk          clock
	limits       *limits.Keyed
	fleet        limits.Fleet
	alloc        *lanes.Allocator
	pendingEvery time.Duration
	backlog      laneBacklog
	live         inflight
	met          *metrics.Set
	queueEvery   time.Duration

	mu            sync.Mutex
	actGen        uint64
	jobs          map[*job]struct{}
	activeByLane  [3]int
	holdingByLane [3]int
	activeByLink  map[[2]string]int
	draining      bool
	drainDeadline time.Time
	backoff       bool
	err           error
	fetchCancel   context.CancelFunc
	loops         uint64
	idleProbe     int

	jobDone  chan struct{}
	fetchCh  chan fetchResult
	wake     chan struct{}
	stopping chan struct{}
	wg       sync.WaitGroup

	beatMu    sync.Mutex
	beating   bool
	beatAgain bool

	// Test hooks. Nil in production.
	started   chan struct{}
	beatNote  chan struct{}
	drainNote chan struct{}
}

type job struct {
	del        queue.Delivery
	transfer   *msg.TransferJob
	n          uint64
	cancel     context.CancelFunc
	lastExtend time.Time
	fenced     bool
	aborted    bool
	retired    bool
	// holding means the job is in the limits queue, so it does not take
	// a max_active slot. settling means the transfer has finished and
	// the slot can be reused while the result is published.
	holding  bool
	settling bool
	// admitted means Execute has been entered. Drain releases every
	// job that has not been admitted yet.
	admitted bool
	// handle is the in-flight cancel registration. It is nil only when
	// the job was rejected before registration.
	handle *cancelHandle
	// owned is set after this agent CAS-claims rta_state. stateRev is
	// that revision. stateMu keeps the claim, the heartbeat refresh,
	// and the terminal write from interleaving.
	owned    bool
	stateRev uint64
	stateMu  sync.Mutex
	// metered means the terminal result was already counted.
	metered bool
	// srcKnown means the executor named the source it is attempting.
	// srcRSE is that RSE. Until then link gauges use Sources[0].
	srcKnown bool
	srcRSE   string
	// counted is the activity bucket last applied to the supervisor
	// counters. The zero value means the job is not counted.
	counted jobAct
}

// jobAct is one job's contribution to the lane, holding, and link
// counters. kind is actNone, actHolding, or actActive.
type jobAct struct {
	kind     byte
	lane     int
	src, dst string
}

type fetchResult struct {
	lane  msg.Lane
	batch []queue.Delivery
	err   error
	idle  bool
}

type choice struct {
	lane msg.Lane
	n    int
	err  error
}

// Option configures a Supervisor.
type Option func(*Supervisor)

// WithLogger sets the logger. Nil uses slog.Default.
func WithLogger(log *slog.Logger) Option {
	return func(s *Supervisor) {
		if log != nil {
			s.log = log
		}
	}
}

// WithLane pins the supervisor to one lane. Without it, Run serves
// high, normal, and low by the configured weights.
func WithLane(lane msg.Lane) Option {
	return func(s *Supervisor) { s.lane = lane }
}

func withClock(c clock) Option {
	return func(s *Supervisor) {
		if c != nil {
			s.clk = c
		}
	}
}

func withStarted(ch chan struct{}) Option {
	return func(s *Supervisor) { s.started = ch }
}

func withBeat(ch chan struct{}) Option {
	return func(s *Supervisor) { s.beatNote = ch }
}

func withDrain(ch chan struct{}) Option {
	return func(s *Supervisor) { s.drainNote = ch }
}

func withPendingEvery(d time.Duration) Option {
	return func(s *Supervisor) {
		if d > 0 {
			s.pendingEvery = d
		}
	}
}

// WithFleet installs the shared per-host and per-link limiter. Nil
// leaves the in-process semaphore, which is what unit tests use.
func WithFleet(f limits.Fleet) Option {
	return func(s *Supervisor) {
		if f != nil {
			s.fleet = f
		}
	}
}

// WithMetrics records the §7.5 series. Nil leaves them unset.
// The queue gauges are sampled on metrics.queue_poll_interval.
func WithMetrics(m *metrics.Set) Option {
	return func(s *Supervisor) {
		if m != nil {
			s.met = m
		}
	}
}

func withQueuePoll(d time.Duration) Option {
	return func(s *Supervisor) {
		if d > 0 {
			s.queueEvery = d
		}
	}
}

// New builds a supervisor. cfg supplies the agent id, slot cap, fetch
// batch, heartbeat, drain timeout, liveness path, and AckWait. New checks
// those fields. It does not re-run config.Validate; the process does that
// before calling New. A nil broker or executor is rejected. An empty agent
// id is filled with rta- plus random hex.
func New(cfg config.Config, broker queue.Broker, exec Executor, opts ...Option) (*Supervisor, error) {
	if broker == nil {
		return nil, errors.New("agent: broker is nil")
	}
	if exec == nil {
		return nil, errors.New("agent: executor is nil")
	}
	s := &Supervisor{
		broker:       broker,
		exec:         exec,
		maxActive:    cfg.Agent.MaxActive,
		fetchBatch:   cfg.Agent.FetchBatch,
		heartbeat:    time.Duration(cfg.Agent.HeartbeatInterval),
		drainFor:     time.Duration(cfg.Agent.DrainTimeout),
		ackWait:      time.Duration(cfg.JetStream.Consumer.AckWait),
		liveness:     cfg.Agent.LivenessFile,
		log:          slog.Default(),
		clk:          wallClock{},
		pendingEvery: pendingRefresh,
		queueEvery:   time.Duration(cfg.Metrics.QueuePollInterval),
		jobs:         make(map[*job]struct{}),
		activeByLink: make(map[[2]string]int),
		stopping:     make(chan struct{}),
		live:         inflight{m: make(map[string]*cancelHandle)},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if err := s.validate(cfg.Agent.ID); err != nil {
		return nil, err
	}
	if s.pendingEvery <= 0 {
		s.pendingEvery = pendingRefresh
	}
	if s.queueEvery <= 0 {
		s.queueEvery = 15 * time.Second
	}
	s.backlog.ttl = s.pendingEvery
	alloc, err := lanes.New(s.maxActive, lanes.Weights{
		High:         cfg.Agent.Lanes.High,
		Normal:       cfg.Agent.Lanes.Normal,
		Low:          cfg.Agent.Lanes.Low,
		FloorPercent: cfg.Agent.Lanes.LowFloor,
	})
	if err != nil {
		return nil, err
	}
	s.alloc = alloc
	lim, err := limits.New(cfg.Limits)
	if err != nil {
		return nil, err
	}
	lim.SetScheduler(alloc)
	if s.fleet != nil {
		lim.SetFleet(s.fleet, s.agentID)
	}
	if s.met != nil {
		lim.SetRates(setRates{s.met})
	}
	s.limits = lim
	buf := s.maxActive
	if hq := cfg.Limits.HoldingQueue; hq > 0 && buf <= math.MaxInt-hq {
		buf += hq
	}
	s.jobDone = make(chan struct{}, buf)
	s.fetchCh = make(chan fetchResult, 1)
	s.wake = make(chan struct{}, 1)
	s.log = s.log.With("agent_id", s.agentID)
	return s, nil
}

func (s *Supervisor) validate(id string) error {
	if s.lane != "" && s.lane != msg.LaneHigh && s.lane != msg.LaneNormal && s.lane != msg.LaneLow {
		return errors.New("agent: lane must be high, normal, or low")
	}
	if s.maxActive < 1 {
		return errors.New("agent: max_active must be positive")
	}
	if s.fetchBatch < 1 {
		return errors.New("agent: fetch_batch must be positive")
	}
	if s.heartbeat <= 0 {
		return errors.New("agent: heartbeat interval must be positive")
	}
	if s.drainFor <= 0 {
		return errors.New("agent: drain timeout must be positive")
	}
	if s.ackWait <= config.LeaseAbortMargin {
		return fmt.Errorf("agent: ack_wait must be greater than %s", config.LeaseAbortMargin)
	}
	limit := (s.ackWait - config.LeaseAbortMargin) / 2
	if s.heartbeat > limit {
		return fmt.Errorf("agent: heartbeat interval %s is longer than %s", s.heartbeat, limit)
	}
	if s.liveness != "" && !filepath.IsAbs(s.liveness) {
		return errors.New("agent: liveness file must be an absolute path")
	}
	if id == "" {
		next, err := newAgentID()
		if err != nil {
			return err
		}
		id = next
	}
	if !agentIDOK(id) {
		return errors.New("agent: id must start with a letter or digit and contain only letters, digits, '.', '_', and '-'")
	}
	s.agentID = id
	return nil
}

// agentIDOK matches config's agent.id rule and TransferResult.agent_id.
// A hostname or FQDN is valid. The first character is a letter or digit.
func agentIDOK(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case i > 0 && (r == '.' || r == '_' || r == '-'):
		default:
			return false
		}
	}
	return true
}

func newAgentID() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("agent: id: %w", err)
	}
	return "rta-" + hex.EncodeToString(b[:]), nil
}

// Run fetches and supervises until ctx is cancelled and the drain completes.
// A nil ctx is rejected. A closed broker returns queue.ErrClosed after the
// jobs already held are fenced or released.
func (s *Supervisor) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("agent: nil context")
	}
	if s.agentID == "" {
		return errors.New("agent: supervisor was not constructed with New")
	}
	watchCtx, watchCancel := context.WithCancel(ctx)
	s.wg.Go(func() { s.watchCancels(watchCtx) })
	s.wg.Go(func() { s.watchFleet(watchCtx) })
	if s.met != nil {
		s.wg.Go(func() { s.pollQueues(watchCtx) })
	}
	if s.limits != nil && s.limits.RateLimited() {
		s.wg.Go(func() { s.pollRates(watchCtx) })
	}
	ticker := s.clk.NewTicker(s.heartbeat)
	defer ticker.Stop()
	var drainTimer timer
	defer func() {
		if drainTimer != nil {
			drainTimer.Stop()
		}
	}()
	defer func() {
		s.cancelFetch()
		watchCancel()
		close(s.stopping)
		s.wg.Wait()
	}()

	s.touch(s.clk.Now())
	if s.started != nil {
		close(s.started)
	}

	// stop is nil once draining has begun. A closed ctx.Done would
	// otherwise be ready on every select and the loop would spin.
	stop := ctx.Done()
	var (
		fetching bool
		drainC   <-chan time.Time
		pollC    <-chan time.Time
	)
	// The poll backs off between pending snapshots when no lane has
	// work. It is wall time, not the lease clock: publishing a job
	// should be visible without advancing the test clock.
	poll := time.NewTimer(s.pendingEvery)
	stopTimer(poll)
	defer stopTimer(poll)
	armPoll := func() {
		stopTimer(poll)
		poll.Reset(s.pendingEvery)
		pollC = poll.C
	}
	armDrain := func() {
		if !s.enterDrain(s.clk.Now()) {
			return
		}
		s.cancelFetch()
		if drainTimer != nil {
			drainTimer.Stop()
		}
		drainTimer = s.clk.NewTimer(s.drainFor)
		drainC = drainTimer.C()
	}
	for {
		if stop != nil && ctx.Err() != nil {
			stop = nil
			armDrain()
		}
		if s.settled(fetching) {
			return s.takeErr()
		}
		if !s.isDraining() && !fetching && !s.backingOff() && pollC == nil && s.canFetch() {
			s.launchSchedule(ctx)
			fetching = true
		}

		select {
		case <-stop:
			stop = nil
			armDrain()
		case now := <-ticker.C():
			s.touch(now)
			s.clearBackoff()
			// Heartbeats run off this loop. A tick that arrives while a
			// beat is in flight schedules one follow-up and does not
			// overlap the flush.
			s.startBeat(ctx, now)
			if s.pastDrain(now) {
				s.abortAll()
			}
		case now := <-drainC:
			if s.pastDrain(now) || s.isDraining() {
				s.abortAll()
			}
		case <-pollC:
			pollC = nil
		case res := <-s.fetchCh:
			fetching = false
			if res.idle {
				if s.canFetch() {
					armPoll()
				}
			} else {
				s.handleFetch(ctx, res)
			}
		case <-s.jobDone:
			pollC = nil
		case <-s.wake:
			pollC = nil
		}

		if s.settled(fetching) {
			return s.takeErr()
		}
	}
}

func (s *Supervisor) fetchN() int {
	// A full holding queue is backpressure. Pull at most the vacant
	// queue slots as well, so one batch cannot park jobs past the bound.
	// Jobs already pulled for a link that still has room are admitted
	// without a queue slot. One saturated link does not by itself stop
	// the fetch; only a full queue does.
	free := s.free()
	if s.limits != nil {
		if s.limits.Full() {
			return 0
		}
		if v := s.limits.Vacant(); v < free {
			free = v
		}
	}
	if free < 1 {
		return 0
	}
	if free < s.fetchBatch {
		return free
	}
	return s.fetchBatch
}

func (s *Supervisor) canFetch() bool {
	return s.fetchN() > 0
}

func (s *Supervisor) weighted() bool {
	return s.lane == ""
}

func (s *Supervisor) launchSchedule(ctx context.Context) {
	// The child is cancelled when Run's context ends and when drain
	// starts, so a blocked Fetch does not sit out the drain timeout.
	fetchCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	if s.fetchCancel != nil {
		s.fetchCancel()
	}
	s.fetchCancel = cancel
	s.mu.Unlock()
	s.wg.Go(func() {
		defer cancel()
		choice := s.choose(fetchCtx)
		if choice.err != nil {
			select {
			case s.fetchCh <- fetchResult{err: choice.err}:
			case <-s.stopping:
			}
			return
		}
		if choice.n < 1 {
			select {
			case s.fetchCh <- fetchResult{idle: true}:
			case <-s.stopping:
			}
			return
		}
		callCtx := fetchCtx
		if s.weighted() {
			var cancelWait context.CancelFunc
			callCtx, cancelWait = context.WithTimeout(fetchCtx, pendingFetchWait)
			defer cancelWait()
		}
		batch, err := s.broker.Fetch(callCtx, choice.lane, choice.n)
		if s.weighted() && (err != nil || len(batch) < choice.n) {
			s.backlog.invalidate()
		}
		if errors.Is(err, context.DeadlineExceeded) && len(batch) == 0 {
			select {
			case s.fetchCh <- fetchResult{idle: true}:
			case <-s.stopping:
			}
			return
		}
		if errors.Is(err, context.DeadlineExceeded) {
			err = nil
		}
		select {
		case s.fetchCh <- fetchResult{lane: choice.lane, batch: batch, err: err}:
		case <-s.stopping:
		}
	})
}

func (s *Supervisor) nextIdleLane() msg.Lane {
	s.mu.Lock()
	i := s.idleProbe % 3
	s.idleProbe++
	s.mu.Unlock()
	switch i {
	case 0:
		return msg.LaneHigh
	case 1:
		return msg.LaneNormal
	default:
		return msg.LaneLow
	}
}

func (s *Supervisor) choose(ctx context.Context) choice {
	if !s.weighted() {
		n := s.fetchN()
		if n < 1 {
			return choice{}
		}
		return choice{lane: s.lane, n: n}
	}
	free := s.fetchN()
	if free < 1 {
		return choice{}
	}
	counts, fresh := s.backlog.get(time.Now())
	if !fresh {
		if err := ctx.Err(); err != nil {
			return choice{err: err}
		}
		pending, err := s.broker.Pending(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return choice{err: ctx.Err()}
			}
			return choice{err: err}
		}
		counts = pending.Counts()
		s.backlog.store(counts, time.Now())
	}
	if counts[0] == 0 && counts[1] == 0 && counts[2] == 0 {
		// Consumer info can report NumPending 0 after a NAK while the
		// redelivery is already fetchable. A one-message probe keeps
		// that work from sitting until AckWait.
		return choice{lane: s.nextIdleLane(), n: 1}
	}
	lane, n, ok := s.alloc.Grant(s.laneActive(), counts)
	if !ok || n < 1 {
		return choice{}
	}
	if n > free {
		n = free
	}
	if n > s.fetchBatch {
		n = s.fetchBatch
	}
	s.backlog.reserve(lanes.Index(lane), n)
	return choice{lane: lane, n: n}
}

func (s *Supervisor) laneActive() (out [3]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeByLane
}

func emptyFetch(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, queue.ErrBadLane) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return strings.Contains(err.Error(), "fetch returned no messages")
}

func (s *Supervisor) handleFetch(ctx context.Context, res fetchResult) {
	for _, d := range res.batch {
		s.startJob(ctx, d)
	}
	if res.err == nil || errors.Is(res.err, context.Canceled) || emptyFetch(res.err) {
		return
	}
	lane := res.lane
	if lane == "" {
		lane = s.lane
	}
	s.log.Error("fetch", "lane", string(lane), "err", res.err)
	if errors.Is(res.err, queue.ErrMalformed) {
		// The broker is healthy and the message is gone from the queue.
		return
	}
	if errors.Is(res.err, queue.ErrClosed) {
		s.setErr(res.err)
		s.enterDrain(s.clk.Now())
		s.cancelFetch()
		s.abortAll()
		return
	}
	s.mu.Lock()
	s.backoff = true
	s.mu.Unlock()
}

func (s *Supervisor) startJob(ctx context.Context, d queue.Delivery) {
	transfer := d.Job()
	if transfer == nil {
		s.release(ctx, d)
		return
	}
	target, err := limits.TargetFromJob(transfer)
	if err != nil {
		s.log.Error("limits", "transfer_id", transfer.TransferID, "err", err)
		s.release(ctx, d)
		return
	}
	jobCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	h := newCancelHandle(cancel)
	jobCtx = withCancelHandle(jobCtx, h)
	j := &job{
		del:        d,
		transfer:   transfer,
		n:          d.NumDelivered(),
		cancel:     cancel,
		lastExtend: s.clk.Now(),
		handle:     h,
	}
	s.mu.Lock()
	s.jobs[j] = struct{}{}
	changed := s.applyActivityLocked(j)
	s.mu.Unlock()
	// Register before the pickup IsCancelled. A tombstone written in
	// between is visible to the watch, which now has an id to abort,
	// and to the check that runs before any storage call.
	s.live.add(transfer.TransferID, h)
	s.noteQueueWait(transfer)
	s.publishActivity(changed)

	launch := func(permit *limits.Permit, waiter *limits.Waiter, fn func()) {
		s.wg.Go(func() {
			defer cancel()
			defer s.live.remove(transfer.TransferID, h)
			if s.stopIfCanceled(ctx, jobCtx, j, permit, waiter) {
				return
			}
			fn()
		})
	}
	// Fleet acquire is a KV round trip. Do it on the job goroutine so
	// the fetch loop is not serialised behind one CAS per job. The
	// pending count keeps the holding-queue bound visible to fetchN.
	if s.limits.FleetMode() {
		s.limits.NoteAdmit()
		launch(nil, nil, func() {
			defer s.limits.DoneAdmit()
			permit, waiter, err := s.limits.BeginID(jobCtx, transfer.TransferID, target, gateLease{s: s, j: j})
			if err != nil {
				s.runWhenFull(ctx, jobCtx, j, target, err)
				return
			}
			if waiter != nil {
				s.markHolding(j, target)
				s.runQueued(ctx, jobCtx, j, waiter)
				return
			}
			s.runWithPermit(ctx, jobCtx, j, permit)
		})
		return
	}
	// Begin on this goroutine, which is the fetch loop, so the queue
	// length is visible before the next pull. The wait itself runs on
	// the job goroutine and does not block the loop.
	permit, waiter, err := s.limits.BeginID(ctx, transfer.TransferID, target, gateLease{s: s, j: j})
	if err != nil {
		launch(nil, nil, func() { s.runWhenFull(ctx, jobCtx, j, target, err) })
		return
	}
	if waiter != nil {
		s.markHolding(j, target)
		launch(nil, waiter, func() { s.runQueued(ctx, jobCtx, j, waiter) })
		return
	}
	launch(permit, nil, func() { s.runWithPermit(ctx, jobCtx, j, permit) })
}

// runWhenFull retries once the holding queue can take the job. The
// job was already pulled, so it is not NAK'd for ErrFull. Any other
// Begin error settles the delivery.
func (s *Supervisor) runWhenFull(ctx, jobCtx context.Context, j *job, target limits.Target, err error) {
	if !errors.Is(err, limits.ErrFull) {
		s.finish(ctx, j, nil, err)
		return
	}
	for {
		if waitErr := s.limits.Room(jobCtx); waitErr != nil {
			s.finish(ctx, j, nil, waitErr)
			return
		}
		permit, waiter, beginErr := s.limits.BeginID(jobCtx, j.transfer.TransferID, target, gateLease{s: s, j: j})
		if errors.Is(beginErr, limits.ErrFull) {
			continue
		}
		if beginErr != nil {
			s.finish(ctx, j, nil, beginErr)
			return
		}
		if waiter != nil {
			s.markHolding(j, target)
			s.runQueued(ctx, jobCtx, j, waiter)
			return
		}
		s.runWithPermit(ctx, jobCtx, j, permit)
		return
	}
}

func (s *Supervisor) runQueued(ctx, jobCtx context.Context, j *job, waiter *limits.Waiter) {
	permit, err := s.limits.Wait(jobCtx, waiter)
	if err != nil {
		s.finish(ctx, j, nil, err)
		return
	}
	s.runWithPermit(ctx, jobCtx, j, permit)
}

func (s *Supervisor) runWithPermit(ctx, jobCtx context.Context, j *job, permit *limits.Permit) {
	s.mu.Lock()
	if s.draining || j.fenced || j.aborted {
		s.mu.Unlock()
		permit.Release(ctx)
		s.finish(ctx, j, nil, context.Canceled)
		return
	}
	j.admitted = true
	j.holding = false
	changed := s.applyActivityLocked(j)
	s.mu.Unlock()
	s.publishActivity(changed)

	decision, claimErr := s.claim(jobCtx, j)
	if claimErr != nil || decision != claimRun {
		permit.Release(ctx)
		s.markSettling(j)
		if decision == claimAck && claimErr == nil {
			s.ackQuiet(ctx, j)
			return
		}
		if claimErr == nil {
			claimErr = errNotOwner
		}
		s.finish(ctx, j, nil, claimErr)
		return
	}

	s.log.Info("started", "transfer_id", j.transfer.TransferID, "delivery", j.n)
	j.handle.setExecuting()
	assign := Assignment{
		Job:      j.transfer,
		Delivery: j.n,
		AgentID:  s.agentID,
	}
	if s.met != nil {
		assign.OnSource = func(rse string) { s.noteSource(j, rse) }
	}
	result, err := s.exec.Execute(jobCtx, assign)
	// Drop the max_active count before the link slot is returned, so a
	// promoted waiter can run without stacking on this job's publish.
	s.markSettling(j)
	permit.Release(ctx)
	s.finish(ctx, j, result, err)
}

func (s *Supervisor) markHolding(j *job, target limits.Target) {
	s.mu.Lock()
	hold := !j.retired && !j.fenced && !j.aborted && !s.draining
	changed := false
	if hold {
		j.holding = true
		changed = s.applyActivityLocked(j)
	}
	s.mu.Unlock()
	if !hold {
		return
	}
	s.log.Info("holding", "transfer_id", j.transfer.TransferID, "link", target.Link)
	s.publishActivity(changed)
	s.nudge()
}

func (s *Supervisor) markSettling(j *job) {
	s.mu.Lock()
	j.settling = true
	changed := s.applyActivityLocked(j)
	s.mu.Unlock()
	s.publishActivity(changed)
}

func (s *Supervisor) nudge() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Supervisor) finish(ctx context.Context, j *job, result *msg.TransferResult, execErr error) {
	defer s.retire(j)
	if execErr != nil && !errors.Is(execErr, context.Canceled) && !errors.Is(execErr, errNotOwner) && !errors.Is(execErr, errExternalCancel) {
		s.log.Error("executor", "transfer_id", j.transfer.TransferID, "err", execErr)
	}
	if s.isFenced(j) {
		s.abandon(ctx, j)
		return
	}
	if result != nil && execErr == nil {
		s.publishAndAck(ctx, j, result)
		return
	}
	// Shutdown and a lost lease release the job. An rta_cancel
	// tombstone acks CANCELED instead, and a copy that already
	// succeeded does not take this branch: its result is DONE.
	if j.handle != nil && j.handle.canceledForPublish() {
		s.publishCanceled(ctx, j)
		return
	}
	s.abandon(ctx, j)
	s.release(ctx, j.del)
}

func (s *Supervisor) publishAndAck(ctx context.Context, j *job, result *msg.TransferResult) {
	id := j.transfer.TransferID
	if s.isFenced(j) {
		s.abandon(ctx, j)
		return
	}
	out, err := s.prepare(j, result)
	if err != nil {
		s.log.Error("result", "transfer_id", id, "err", err)
		s.abandon(ctx, j)
		if !s.isFenced(j) {
			s.release(ctx, j.del)
		}
		return
	}
	// A heartbeat inside the last interval already refreshed the lease.
	// Repeating InProgress here adds a flush to every completion.
	if s.leaseNeedsRefresh(j) {
		settle, cancel := s.settleContext(ctx)
		err := j.del.InProgress(settle)
		cancel()
		if err != nil && (errors.Is(err, queue.ErrLeaseLost) || errors.Is(err, queue.ErrSettled)) {
			s.fence(j, err)
			s.abandon(ctx, j)
			return
		}
	}
	if s.isFenced(j) {
		s.abandon(ctx, j)
		return
	}
	if err := s.publishResult(ctx, j, out); err != nil {
		s.log.Error("publish result", "transfer_id", id, "err", err)
		s.abandon(ctx, j)
		if !s.isFenced(j) && !errors.Is(err, queue.ErrLeaseLost) {
			s.release(ctx, j.del)
		}
		return
	}
	settle, cancel := s.settleContext(ctx)
	defer cancel()
	s.recordFinished(j, out)
	if err := s.writeTerminal(settle, j, out.State); err != nil {
		s.log.Error("state", "transfer_id", id, "err", err)
	}
	if out.State == msg.StatusCanceled {
		if err := s.ensureCanceled(settle, j); err != nil {
			s.log.Error("state", "transfer_id", id, "err", err)
		}
	}
	if s.isFenced(j) {
		s.log.Warn("fenced after publish", "transfer_id", id)
		return
	}
	if err := s.ack(ctx, j); err != nil {
		s.log.Error("ack", "transfer_id", id, "err", err)
		return
	}
	s.log.Info("finished", "transfer_id", id, "state", string(out.State), "delivery", j.n)
}

// ack retries a confirmed acknowledgement when the broker times out.
// A burst of completions can miss the 15s settle window even after the
// result is stored. ErrSettled means an earlier attempt already landed.
func (s *Supervisor) ack(ctx context.Context, j *job) error {
	var err error
	backoff := 50 * time.Millisecond
	for attempt := range 5 {
		settle, cancel := s.settleContext(ctx)
		err = j.del.Ack(settle)
		cancel()
		if err == nil || errors.Is(err, queue.ErrSettled) {
			return nil
		}
		if errors.Is(err, queue.ErrLeaseLost) || errors.Is(err, queue.ErrClosed) {
			return err
		}
		if attempt == 4 || !retryablePublish(err) {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-s.stopping:
			timer.Stop()
			return err
		}
		if backoff < 400*time.Millisecond {
			backoff *= 2
		}
	}
	return err
}

// publishResult retries a transient result publish. Nats-Msg-Id is
// transfer_id:state, so a retry inside the duplicates window does not
// store a second result. ErrLeaseLost, ErrClosed, and a cancelled
// caller stop the retries. Each attempt has its own settle timeout.
func (s *Supervisor) publishResult(ctx context.Context, j *job, out *msg.TransferResult) error {
	var err error
	backoff := 50 * time.Millisecond
	for attempt := range 5 {
		if s.isFenced(j) {
			return queue.ErrLeaseLost
		}
		pubCtx, cancel := s.settleContext(ctx)
		err = s.broker.PublishResult(pubCtx, out)
		cancel()
		if err == nil {
			return nil
		}
		if errors.Is(err, queue.ErrClosed) || errors.Is(err, queue.ErrLeaseLost) {
			return err
		}
		if attempt == 4 || !retryablePublish(err) {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-s.stopping:
			timer.Stop()
			return err
		}
		if backoff < 400*time.Millisecond {
			backoff *= 2
		}
	}
	return err
}

func retryablePublish(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	// nats.go returns this when PublishAsyncMaxPending stays full for
	// the stall wait. The text is stable across the jetstream wrapper.
	text := err.Error()
	return strings.Contains(text, "stalled with too many outstanding async published messages") ||
		strings.Contains(text, "timeout") ||
		strings.Contains(text, "connection") ||
		strings.Contains(text, "no response")
}

func (s *Supervisor) leaseNeedsRefresh(j *job) bool {
	s.mu.Lock()
	last := j.lastExtend
	s.mu.Unlock()
	if last.IsZero() {
		return true
	}
	return s.clk.Now().Sub(last) >= s.heartbeat
}

// ackQuiet settles a delivery whose terminal rta_state was already
// written. The result is not published again.
func (s *Supervisor) ackQuiet(ctx context.Context, j *job) {
	defer s.retire(j)
	id := ""
	if j.transfer != nil {
		id = j.transfer.TransferID
	}
	if err := s.ack(ctx, j); err != nil {
		s.log.Error("ack", "transfer_id", id, "err", err)
		return
	}
	s.log.Info("finished", "transfer_id", id, "state", "duplicate", "delivery", j.n)
}

func (s *Supervisor) prepare(j *job, result *msg.TransferResult) (*msg.TransferResult, error) {
	if result == nil {
		return nil, errors.New("agent: result is nil")
	}
	if j.n > uint64(math.MaxInt64) {
		return nil, errors.New("agent: delivery count overflows")
	}
	cp := *result
	cp.AgentID = s.agentID
	cp.Delivery = int64(j.n)
	return msg.NewTransferResult(&cp, sourceURLs(j.transfer))
}

func (s *Supervisor) release(ctx context.Context, d queue.Delivery) {
	id := ""
	if d.Job() != nil {
		id = d.Job().TransferID
	}
	settle, cancel := s.settleContext(ctx)
	defer cancel()
	if err := d.Nak(settle, 0); err != nil {
		s.log.Error("release", "transfer_id", id, "err", err)
		return
	}
	s.log.Info("released", "transfer_id", id)
}

// startBeat runs one heartbeat pass without blocking fetch or drain.
// A tick that arrives during a pass requests one follow-up. Passes do
// not overlap, so two flushes cannot confirm the same heartbeat twice.
func (s *Supervisor) startBeat(ctx context.Context, now time.Time) {
	s.beatMu.Lock()
	if s.beating {
		s.beatAgain = true
		s.beatMu.Unlock()
		return
	}
	s.beating = true
	s.beatMu.Unlock()
	s.wg.Go(func() {
		for {
			s.beat(ctx, now)
			s.note(s.beatNote)
			s.beatMu.Lock()
			if !s.beatAgain {
				s.beating = false
				s.beatMu.Unlock()
				return
			}
			s.beatAgain = false
			s.beatMu.Unlock()
			now = s.clk.Now()
		}
	})
}

func (s *Supervisor) beat(ctx context.Context, now time.Time) {
	limit := s.ackWait - config.LeaseAbortMargin
	// Queued jobs are heartbeated by the gate, from this same tick.
	// Running jobs are walked below. A lost lease fences that job.
	if s.limits != nil {
		if err := s.limits.Beat(ctx); err != nil && ctx.Err() == nil {
			s.log.Warn("holding heartbeat", "err", err)
		}
	}
	jobs := s.snapshot()
	pending := make([]*job, 0, len(jobs))
	for _, j := range jobs {
		if s.isHolding(j) || s.isAborted(j) {
			continue
		}
		if s.beatSend(ctx, j, now, limit) {
			pending = append(pending, j)
		}
	}
	if flusher, ok := s.broker.(queue.Flusher); ok && len(pending) > 0 {
		settle, cancel := s.settleContext(ctx)
		err := flusher.Flush(settle)
		cancel()
		if err != nil {
			// The server may not have stored these heartbeats. Leave
			// every local deadline where it was.
			return
		}
	}
	for _, j := range pending {
		s.beatConfirm(ctx, j, now, limit)
	}
	refreshStart := time.Now()
	refreshed := s.refreshFleet(ctx)
	if refreshed > 0 {
		s.log.Info("fleet refresh", "jobs", refreshed, "dur", time.Since(refreshStart))
	}
}

// beatSend writes one heartbeat. It reports whether Confirm still has
// to run. Deliveries that flush inside InProgress are confirmed here.
func (s *Supervisor) beatSend(ctx context.Context, j *job, now time.Time, limit time.Duration) bool {
	s.mu.Lock()
	if j.fenced || j.retired || j.aborted {
		s.mu.Unlock()
		return false
	}
	last := j.lastExtend
	s.mu.Unlock()

	settle, cancel := s.settleContext(ctx)
	defer cancel()
	if batch, ok := j.del.(queue.BatchHeartbeater); ok {
		if _, flushes := s.broker.(queue.Flusher); flushes {
			err := batch.Progress(settle)
			if err == nil {
				return true
			}
			s.beatFailed(j, err, now, last, limit)
			return false
		}
	}
	err := j.del.InProgress(settle)
	if err == nil {
		s.markExtended(j, now)
		if s.met != nil {
			s.met.LeaseExtended()
		}
		s.refreshState(settle, j, now)
		return false
	}
	s.beatFailed(j, err, now, last, limit)
	return false
}

func (s *Supervisor) beatConfirm(ctx context.Context, j *job, now time.Time, limit time.Duration) {
	batch, ok := j.del.(queue.BatchHeartbeater)
	if !ok {
		return
	}
	s.mu.Lock()
	last := j.lastExtend
	fenced := j.fenced || j.retired
	s.mu.Unlock()
	if fenced {
		return
	}
	if err := batch.Confirm(); err != nil {
		s.beatFailed(j, err, now, last, limit)
		return
	}
	s.markExtended(j, now)
	if s.met != nil {
		s.met.LeaseExtended()
	}
	settle, cancel := s.settleContext(ctx)
	s.refreshState(settle, j, now)
	cancel()
}

func (s *Supervisor) watchFleet(ctx context.Context) {
	if s.limits == nil {
		return
	}
	ch, err := s.limits.Watch(ctx)
	if err != nil || ch == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
			s.limits.Nudge()
		}
	}
}

func (s *Supervisor) refreshFleet(ctx context.Context) int {
	if s.limits == nil || s.fleet == nil {
		return 0
	}
	var holds []limits.Held
	var owners []*job
	for _, j := range s.snapshot() {
		if s.isHolding(j) || s.isAborted(j) {
			continue
		}
		s.mu.Lock()
		admitted := j.admitted && !j.fenced && !j.retired && j.transfer != nil
		id := ""
		if j.transfer != nil {
			id = j.transfer.TransferID
		}
		s.mu.Unlock()
		if !admitted || id == "" {
			continue
		}
		target, err := limits.TargetFromJob(j.transfer)
		if err != nil {
			continue
		}
		holds = append(holds, limits.Held{ID: id, Target: target})
		owners = append(owners, j)
	}
	if len(holds) == 0 {
		return 0
	}
	settle, cancel := s.settleContext(ctx)
	err := s.limits.RefreshMany(settle, holds)
	cancel()
	if err != nil && ctx.Err() == nil {
		s.log.Warn("fleet refresh", "jobs", len(holds), "err", err)
		if errors.Is(err, limits.ErrNotHeld) {
			for _, j := range owners {
				s.fence(j, err)
			}
		}
	}
	return len(holds)
}

func (s *Supervisor) beatFailed(j *job, err error, now, last time.Time, limit time.Duration) {
	if errors.Is(err, queue.ErrSettled) {
		return
	}
	if errors.Is(err, queue.ErrLeaseLost) || now.Sub(last) >= limit {
		s.fence(j, err)
	}
}

func (s *Supervisor) fence(j *job, cause error) {
	s.mu.Lock()
	if j.fenced || j.retired {
		s.mu.Unlock()
		return
	}
	j.fenced = true
	cancel := j.cancel
	id := j.transfer.TransferID
	s.mu.Unlock()
	s.log.Warn("lease lost", "transfer_id", id, "err", cause)
	if s.met != nil {
		s.met.LeaseLost()
	}
	cancel()
}

func (s *Supervisor) abortAll() {
	s.mu.Lock()
	var cancel []context.CancelFunc
	for j := range s.jobs {
		if j.fenced || j.retired || j.aborted {
			continue
		}
		j.aborted = true
		cancel = append(cancel, j.cancel)
	}
	s.mu.Unlock()
	if len(cancel) == 0 {
		return
	}
	s.log.Info("drain deadline", "releases", len(cancel))
	for _, fn := range cancel {
		fn()
	}
}

func (s *Supervisor) retire(j *job) {
	s.mu.Lock()
	j.retired = true
	changed := s.applyActivityLocked(j)
	delete(s.jobs, j)
	s.mu.Unlock()
	s.publishActivity(changed)
	select {
	case s.jobDone <- struct{}{}:
	case <-s.stopping:
	}
}

func (s *Supervisor) enterDrain(now time.Time) bool {
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return false
	}
	s.draining = true
	s.drainDeadline = now.Add(s.drainFor)
	s.mu.Unlock()
	s.log.Info("draining", "timeout", s.drainFor.String())
	s.note(s.drainNote)
	s.releaseWaiting()
	return true
}

// releaseWaiting cancels jobs that have not entered Execute. They are
// NAK'd so another agent can take them. Transfers already running keep
// going until the drain deadline.
func (s *Supervisor) releaseWaiting() {
	s.mu.Lock()
	var cancel []context.CancelFunc
	for j := range s.jobs {
		if j.admitted || j.fenced || j.retired || j.aborted {
			continue
		}
		j.aborted = true
		cancel = append(cancel, j.cancel)
	}
	s.mu.Unlock()
	for _, fn := range cancel {
		fn()
	}
}

func (s *Supervisor) pastDrain(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining && !s.drainDeadline.IsZero() && !now.Before(s.drainDeadline)
}

func (s *Supervisor) isDraining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

func (s *Supervisor) isFenced(j *job) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return j.fenced
}

func (s *Supervisor) settled(fetching bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining && len(s.jobs) == 0 && !fetching
}

func (s *Supervisor) free() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.activeByLane[0] + s.activeByLane[1] + s.activeByLane[2]
	if n >= s.maxActive {
		return 0
	}
	return s.maxActive - n
}

func (s *Supervisor) isHolding(j *job) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return j.holding
}

func (s *Supervisor) isAborted(j *job) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return j.aborted
}

func (s *Supervisor) backingOff() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.backoff
}

func (s *Supervisor) clearBackoff() {
	s.mu.Lock()
	s.backoff = false
	s.mu.Unlock()
}

func (s *Supervisor) setErr(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *Supervisor) takeErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// settleContext is a short context for ack, nak, and heartbeat calls.
// It is detached from ctx so a drain cancellation does not fail the
// settle of a job that already finished.
func (s *Supervisor) settleContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
}

func (s *Supervisor) markExtended(j *job, now time.Time) {
	s.mu.Lock()
	if !j.fenced && !j.retired {
		j.lastExtend = now
	}
	s.mu.Unlock()
}

func (s *Supervisor) snapshot() []*job {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*job, 0, len(s.jobs))
	for j := range s.jobs {
		out = append(out, j)
	}
	return out
}

func (s *Supervisor) cancelFetch() {
	s.mu.Lock()
	cancel := s.fetchCancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// note delivers one edge to a test hook. A full buffer means the test is
// not keeping up; blocking there stalls the supervisor on purpose so the
// signal is not dropped. Production passes a nil channel.
func (s *Supervisor) note(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
		return
	default:
	}
	select {
	case ch <- struct{}{}:
	case <-s.stopping:
	}
}

func (s *Supervisor) touch(now time.Time) {
	s.mu.Lock()
	s.loops++
	n := s.loops
	path := s.liveness
	s.mu.Unlock()
	if path == "" {
		return
	}
	body := now.UTC().Format(time.RFC3339Nano) + " " + strconv.FormatUint(n, 10) + "\n"
	if err := writeAtomic(path, []byte(body)); err != nil {
		s.log.Error("liveness", "path", path, "err", err)
	}
}

func writeAtomic(path string, body []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".rta-liveness-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(body); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// The kubelet exec probe runs as a different user and must be able to read the file.
	if err := os.Chmod(tmp, 0o644); err != nil { //nolint:gosec // G302: probe readers are not the file owner
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	ok = true
	return nil
}

// gateLease is the holding-queue heartbeat. Beat calls it from the
// supervisor's one ticker, and beatOne fences a lease it cannot extend.
type gateLease struct {
	s *Supervisor
	j *job
}

func (l gateLease) Heartbeat(ctx context.Context) error {
	now := l.s.clk.Now()
	limit := l.s.ackWait - config.LeaseAbortMargin
	if l.s.beatSend(ctx, l.j, now, limit) {
		if flusher, ok := l.s.broker.(queue.Flusher); ok {
			settle, cancel := l.s.settleContext(ctx)
			err := flusher.Flush(settle)
			cancel()
			if err != nil {
				return err
			}
		}
		l.s.beatConfirm(ctx, l.j, now, limit)
	}
	return ctx.Err()
}

func sourceURLs(job *msg.TransferJob) []string {
	if job == nil {
		return nil
	}
	urls := make([]string, len(job.Sources))
	for i := range job.Sources {
		urls[i] = job.Sources[i].URL
	}
	return urls
}
