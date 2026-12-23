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
	"encoding/json"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/dynamic-entropy/rta/internal/limits"
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// errExternalCancel is an rta_cancel tombstone, not process shutdown.
// Shutdown cancels the same job context and must release the lease
// instead of publishing CANCELED.
var errExternalCancel = errors.New("agent: transfer canceled")

const cancelCheckTimeout = 5 * time.Second

type handleKey struct{}

func withCancelHandle(ctx context.Context, h *cancelHandle) context.Context {
	if ctx == nil || h == nil {
		return ctx
	}
	return context.WithValue(ctx, handleKey{}, h)
}

func cancelHandleFrom(ctx context.Context) *cancelHandle {
	if ctx == nil {
		return nil
	}
	h, _ := ctx.Value(handleKey{}).(*cancelHandle)
	return h
}

// cancelHandle is one in-flight transfer. The registry lookup returns
// this pointer. Abort-or-keep is decided here so the map lock is not
// held across the transfer.
type cancelHandle struct {
	cancel context.CancelFunc

	mu        sync.Mutex
	copying   bool
	executing bool
	committed bool
	external  bool
}

func newCancelHandle(cancel context.CancelFunc) *cancelHandle {
	return &cancelHandle{cancel: cancel}
}

// setExecuting records that Execute has started and COPY has not.
// A cancel in this window is precheck rather than pickup.
func (h *cancelHandle) setExecuting() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.executing = true
	h.mu.Unlock()
}

// markCopying records that the COPY request is about to be sent.
// A later external cancel may delete a partial destination.
func (h *cancelHandle) markCopying() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.copying = true
	h.mu.Unlock()
}

// commitSuccess records that COPY succeeded. It returns true when an
// external cancel already fired. Success still wins: the caller skips
// finalization, does not delete the destination, and publishes DONE.
func (h *cancelHandle) commitSuccess() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.committed = true
	return h.external
}

// requestExternalCancel aborts the transfer unless COPY has succeeded.
// The context cancel runs after the lock is released so a woken
// goroutine can take the same lock. A second call does nothing.
func (h *cancelHandle) requestExternalCancel() (bool, string) {
	if h == nil {
		return false, ""
	}
	h.mu.Lock()
	if h.committed || h.external {
		h.mu.Unlock()
		return false, ""
	}
	phase := metrics.PhasePickup
	switch {
	case h.copying:
		phase = metrics.PhaseCopy
	case h.executing:
		phase = metrics.PhasePrecheck
	}
	h.external = true
	cancel := h.cancel
	h.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return true, phase
}

func (h *cancelHandle) markExternal() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.committed || h.external {
		return false
	}
	h.external = true
	return true
}

// canceledForPublish reports an external cancel that still owns the
// outcome. A committed COPY publishes DONE instead.
func (h *cancelHandle) canceledForPublish() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.external && !h.committed
}

// shouldDelete reports whether a partial destination should be removed.
// The transfer context is already cancelled; the DELETE uses another one.
func (h *cancelHandle) shouldDelete(cleanup bool) bool {
	if h == nil || !cleanup {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.copying && h.external && !h.committed
}

// inflight maps a transfer id to the job that holds it. Lookup takes
// the read lock and returns the existing pointer, so a steady-state
// get does not allocate. Register and deregister are once per job.
type inflight struct {
	mu sync.RWMutex
	m  map[string]*cancelHandle
}

func (r *inflight) add(id string, h *cancelHandle) {
	if r == nil || id == "" || h == nil {
		return
	}
	r.mu.Lock()
	if r.m == nil {
		r.m = make(map[string]*cancelHandle)
	}
	r.m[id] = h
	r.mu.Unlock()
}

func (r *inflight) remove(id string, h *cancelHandle) {
	if r == nil || id == "" {
		return
	}
	r.mu.Lock()
	if r.m[id] == h {
		delete(r.m, id)
	}
	r.mu.Unlock()
}

func (r *inflight) get(id string) *cancelHandle {
	if r == nil || id == "" {
		return nil
	}
	r.mu.RLock()
	h := r.m[id]
	r.mu.RUnlock()
	return h
}

func (r *inflight) ids() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.m))
	for id := range r.m {
		out = append(out, id)
	}
	return out
}

// watchCancels is the one rta_cancel subscription for this process.
// A dropped watch is opened again. Each open, and every CancelResync,
// checks the bucket for ids the live updates missed.
func (s *Supervisor) watchCancels(ctx context.Context) {
	delay := 50 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		ch, err := s.broker.WatchCancels(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, queue.ErrClosed) {
				return
			}
			s.log.Error("watch cancels", "err", err)
			if !waitCtx(ctx, delay) {
				return
			}
			if delay < time.Second {
				delay *= 2
			}
			continue
		}
		delay = 50 * time.Millisecond
		s.sweepCancels(ctx)
		if !s.consumeCancels(ctx, ch) {
			return
		}
	}
}

func (s *Supervisor) consumeCancels(ctx context.Context, ch <-chan queue.CancelEvent) bool {
	for {
		select {
		case <-ctx.Done():
			return false
		case ev, ok := <-ch:
			if !ok {
				return ctx.Err() == nil
			}
			switch ev.Op {
			case queue.CancelPut:
				s.cancelOne(ev.Key, "")
			case queue.CancelResync:
				s.sweepCancels(ctx)
			}
		}
	}
}

func (s *Supervisor) cancelOne(id, phase string) {
	ok, got := s.live.get(id).requestExternalCancel()
	if !ok {
		return
	}
	if phase == "" {
		phase = got
	}
	s.countCancel(phase)
	s.log.Info("cancel", "transfer_id", id)
}

// sweepCancels reads rta_cancel for every id this agent still holds.
// A watch recreated with UpdatesOnly does not replay the gap.
func (s *Supervisor) sweepCancels(ctx context.Context) {
	for _, id := range s.live.ids() {
		if ctx.Err() != nil {
			return
		}
		cancelled, err := s.cancelledRetry(ctx, id)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Warn("cancel sweep", "transfer_id", id, "err", err)
			}
			continue
		}
		if cancelled {
			s.cancelOne(id, metrics.PhaseReconnect)
		}
	}
}

func (s *Supervisor) cancelledRetry(ctx context.Context, id string) (bool, error) {
	var last error
	for attempt := range 3 {
		if attempt > 0 && !waitCtx(ctx, 50*time.Millisecond) {
			return false, ctx.Err()
		}
		cancelled, err := s.broker.IsCancelled(ctx, id)
		if err == nil || ctx.Err() != nil {
			return cancelled, err
		}
		last = err
	}
	return false, last
}

// stopIfCanceled settles a job whose tombstone is already in rta_cancel.
// Storage is not contacted. A holding-queue waiter is dropped so the
// slot does not stay reserved.
func (s *Supervisor) stopIfCanceled(ctx, jobCtx context.Context, j *job, permit *limits.Permit, waiter *limits.Waiter) bool {
	if !s.notePickupCancel(ctx, j) {
		return false
	}
	if permit != nil {
		permit.Release(ctx)
	}
	if waiter != nil {
		j.cancel()
		if p, err := s.limits.Wait(jobCtx, waiter); err == nil && p != nil {
			p.Release(ctx)
		}
	}
	s.finish(ctx, j, nil, errExternalCancel)
	return true
}

// notePickupCancel is the check that follows registration. The id is
// already in the in-flight map, so a put that races the read still
// aborts through the watch if this call does not see it yet.
func (s *Supervisor) notePickupCancel(ctx context.Context, j *job) bool {
	if j == nil || j.transfer == nil {
		return false
	}
	if j.handle.canceledForPublish() {
		return true
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), cancelCheckTimeout)
	defer cancel()
	cancelled, err := s.broker.IsCancelled(check, j.transfer.TransferID)
	if err != nil {
		if check.Err() == nil {
			s.log.Warn("is cancelled", "transfer_id", j.transfer.TransferID, "err", err)
		}
		return false
	}
	if !cancelled {
		return false
	}
	if j.handle.markExternal() {
		s.countCancel(metrics.PhasePickup)
	}
	return true
}

func (s *Supervisor) publishCanceled(ctx context.Context, j *job) {
	id := ""
	if j.transfer != nil {
		id = j.transfer.TransferID
	}
	result, err := s.canceledResult(j)
	if err != nil {
		s.log.Error("result", "transfer_id", id, "err", err)
		s.abandon(ctx, j)
		s.release(ctx, j.del)
		return
	}
	s.publishAndAck(ctx, j, result)
}

func (s *Supervisor) canceledResult(j *job) (*msg.TransferResult, error) {
	if j == nil || j.transfer == nil {
		return nil, errors.New("agent: job is nil")
	}
	now := s.clk.Now().UTC()
	started := now
	if started.Before(j.transfer.CreatedAt) {
		started = j.transfer.CreatedAt
	}
	finished := now
	if finished.Before(started) {
		finished = started
	}
	meta := append(json.RawMessage(nil), j.transfer.Metadata...)
	if len(meta) == 0 {
		meta = json.RawMessage(`{}`)
	}
	var delivery int64
	if j.n <= uint64(math.MaxInt64) {
		delivery = int64(j.n)
	}
	return msg.NewTransferResult(&msg.TransferResult{
		TransferID:  j.transfer.TransferID,
		RequestID:   j.transfer.RequestID,
		Attempt:     j.transfer.Attempt,
		AgentID:     s.agentID,
		Delivery:    delivery,
		State:       msg.StatusCanceled,
		SubmittedAt: j.transfer.CreatedAt,
		StartedAt:   started,
		FinishedAt:  finished,
		Metadata:    meta,
	}, sourceURLs(j.transfer))
}

// ensureCanceled writes the terminal rta_state record when this agent
// did not already own an ACTIVE lease. A fresh lease held by someone
// else is left alone. An existing terminal record for this attempt is
// not rewritten.
func (s *Supervisor) ensureCanceled(ctx context.Context, j *job) error {
	if j == nil || j.transfer == nil {
		return nil
	}
	id := j.transfer.TransferID
	st := queue.State{
		AgentID:   s.agentID,
		Lane:      j.transfer.Lane,
		State:     stateCanceled,
		Attempt:   j.transfer.Attempt,
		UpdatedAt: s.clk.Now().UTC(),
	}
	for range 4 {
		if err := ctx.Err(); err != nil {
			return err
		}
		cur, rev, err := s.broker.GetState(ctx, id)
		switch {
		case errors.Is(err, queue.ErrNotFound):
			rev = 0
		case err != nil:
			return err
		default:
			if cur.Attempt == j.transfer.Attempt && terminalState(cur.State) {
				return nil
			}
			if cur.State == stateActive && cur.AgentID != s.agentID && leaseFresh(cur.UpdatedAt, s.clk.Now(), s.ackWait) {
				return nil
			}
		}
		if _, err := s.broker.CASState(ctx, id, st, rev); err != nil {
			if errors.Is(err, queue.ErrConflict) || errors.Is(err, queue.ErrNotFound) {
				continue
			}
			return err
		}
		return nil
	}
	return nil
}

func waitCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
