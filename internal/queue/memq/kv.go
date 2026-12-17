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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

type cancelRec struct {
	value   msg.Cancel
	rev     uint64
	expires time.Time
}

type watcher struct {
	pending []queue.CancelEvent
	kick    chan struct{}
	done    chan struct{}
	ready   bool
	dead    bool
}

// PublishResult implements queue.Broker.
func (q *Queue) PublishResult(ctx context.Context, result *msg.TransferResult) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	raw, err := msg.Encode(result)
	if err != nil {
		return fmt.Errorf("queue: publish result: %w", err)
	}
	parsed, err := msg.ParseTransferResult(raw)
	if err != nil {
		return fmt.Errorf("queue: publish result: %w", err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return queue.ErrClosed
	}
	key := parsed.TransferID + ":" + string(parsed.State)
	now := q.now()
	if until, ok := q.resultDedup[key]; ok && now.Before(until) {
		return nil
	}
	q.resultDedup[key] = now.Add(resultDuplicates)
	q.results = append(q.results, parsed)
	return nil
}

// Results returns the results PublishResult accepted, in publish order.
// The slice is a copy. Callers must not modify the result values.
func (q *Queue) Results() []*msg.TransferResult {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]*msg.TransferResult, len(q.results))
	copy(out, q.results)
	return out
}

// PutCancel stores a cancel tombstone under its transfer id and wakes
// watches. The value is the msg.Encode form. A later put of the same id
// replaces the value and refreshes the TTL.
func (q *Queue) PutCancel(ctx context.Context, cancel *msg.Cancel) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	raw, err := msg.Encode(cancel)
	if err != nil {
		return fmt.Errorf("queue: put cancel: %w", err)
	}
	parsed, err := msg.ParseCancel(raw)
	if err != nil {
		return fmt.Errorf("queue: put cancel: %w", err)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return queue.ErrClosed
	}
	now := q.now()
	q.expireCancelsLocked(now)
	if _, ok := q.cancels[parsed.TransferID]; !ok {
		q.cancelOrder = append(q.cancelOrder, parsed.TransferID)
	}
	q.cancelRev++
	var expires time.Time
	if q.cancelTTL > 0 {
		expires = now.Add(q.cancelTTL)
	}
	stored := *parsed
	q.cancels[parsed.TransferID] = &cancelRec{value: stored, rev: q.cancelRev, expires: expires}
	q.notifyLocked(queue.CancelEvent{
		Op:       queue.CancelPut,
		Key:      parsed.TransferID,
		Value:    &stored,
		Revision: q.cancelRev,
	})
	q.armLocked()
	return nil
}

// PauseCancels drops live cancel events until ResumeCancels.
// A put made while paused still stores the tombstone, so IsCancelled
// reports it, but a running watch does not observe that put. This is
// the gap a disconnected NATS watch has with UpdatesOnly.
func (q *Queue) PauseCancels() {
	q.mu.Lock()
	q.cancelMuted = true
	q.mu.Unlock()
}

// ResumeCancels delivers watch events again and sends CancelResync.
// Puts that arrived during the pause are not replayed.
func (q *Queue) ResumeCancels() {
	q.mu.Lock()
	q.cancelMuted = false
	q.notifyLocked(queue.CancelEvent{Op: queue.CancelResync})
	q.mu.Unlock()
}

func (q *Queue) notifyLocked(ev queue.CancelEvent) {
	if q.cancelMuted && ev.Op != queue.CancelResync {
		return
	}
	for _, w := range q.watchers {
		if w.dead || !w.ready {
			continue
		}
		w.pending = append(w.pending, ev)
		select {
		case w.kick <- struct{}{}:
		default:
		}
	}
}

func (q *Queue) expireCancelsLocked(now time.Time) {
	if q.cancelTTL <= 0 || len(q.cancels) == 0 {
		return
	}
	var gone []string
	for _, id := range q.cancelOrder {
		rec := q.cancels[id]
		if rec == nil || rec.expires.IsZero() || now.Before(rec.expires) {
			continue
		}
		gone = append(gone, id)
	}
	if len(gone) == 0 {
		return
	}
	for _, id := range gone {
		delete(q.cancels, id)
		q.cancelRev++
		q.notifyLocked(queue.CancelEvent{Op: queue.CancelPurge, Key: id, Revision: q.cancelRev})
	}
	q.cancelOrder = slices.DeleteFunc(q.cancelOrder, func(id string) bool {
		_, ok := q.cancels[id]
		return !ok
	})
}

// WatchCancels implements queue.Broker.
func (q *Queue) WatchCancels(ctx context.Context) (<-chan queue.CancelEvent, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	out := make(chan queue.CancelEvent)
	w := &watcher{kick: make(chan struct{}, 1), done: make(chan struct{})}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil, queue.ErrClosed
	}
	now := q.now()
	q.expireCancelsLocked(now)
	w.pending = make([]queue.CancelEvent, 0, len(q.cancelOrder)+1)
	for _, id := range q.cancelOrder {
		rec := q.cancels[id]
		w.pending = append(w.pending, queue.CancelEvent{
			Op:       queue.CancelPut,
			Key:      id,
			Value:    cancelPtr(rec.value),
			Revision: rec.rev,
		})
	}
	w.pending = append(w.pending, queue.CancelEvent{Op: queue.CancelSnapshotDone})
	w.ready = true
	q.watchers = append(q.watchers, w)
	q.mu.Unlock()
	go runWatch(ctx, q, w, out)
	return out, nil
}

func cancelPtr(c msg.Cancel) *msg.Cancel {
	cp := c
	return &cp
}

func runWatch(ctx context.Context, q *Queue, w *watcher, out chan<- queue.CancelEvent) {
	defer close(w.done)
	defer q.detach(w)
	defer close(out)
	for {
		q.mu.Lock()
		batch := w.pending
		w.pending = nil
		dead := w.dead || q.closed
		q.mu.Unlock()
		for _, ev := range batch {
			select {
			case <-ctx.Done():
				return
			case <-q.closedCh:
				return
			case out <- ev:
			}
		}
		if dead {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-q.closedCh:
			return
		case <-w.kick:
		}
	}
}

func (q *Queue) detach(w *watcher) {
	q.mu.Lock()
	defer q.mu.Unlock()
	w.dead = true
	q.watchers = slices.DeleteFunc(q.watchers, func(other *watcher) bool {
		return other == w
	})
}

// IsCancelled implements queue.Broker.
func (q *Queue) IsCancelled(ctx context.Context, transferID string) (bool, error) {
	if err := ctxOK(ctx); err != nil {
		return false, err
	}
	if err := requireTransferID(transferID); err != nil {
		return false, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false, queue.ErrClosed
	}
	q.expireCancelsLocked(q.now())
	_, ok := q.cancels[transferID]
	return ok, nil
}

// GetState implements queue.Broker.
func (q *Queue) GetState(ctx context.Context, transferID string) (queue.State, uint64, error) {
	if err := ctxOK(ctx); err != nil {
		return queue.State{}, 0, err
	}
	if err := requireTransferID(transferID); err != nil {
		return queue.State{}, 0, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return queue.State{}, 0, queue.ErrClosed
	}
	entry, ok := q.states[transferID]
	if !ok {
		return queue.State{}, 0, queue.ErrNotFound
	}
	state, err := decodeState(entry.raw)
	if err != nil {
		return queue.State{}, 0, err
	}
	return state, entry.rev, nil
}

// SetState implements queue.Broker.
func (q *Queue) SetState(ctx context.Context, transferID string, state queue.State) (uint64, error) {
	if err := ctxOK(ctx); err != nil {
		return 0, err
	}
	if err := state.Validate(transferID); err != nil {
		return 0, err
	}
	raw, err := encodeState(state)
	if err != nil {
		return 0, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return 0, queue.ErrClosed
	}
	entry := q.states[transferID]
	if entry == nil {
		entry = &stateEntry{}
		q.states[transferID] = entry
	}
	q.stateRev++
	entry.rev = q.stateRev
	entry.raw = raw
	return entry.rev, nil
}

// CASState implements queue.Broker.
func (q *Queue) CASState(ctx context.Context, transferID string, state queue.State, revision uint64) (uint64, error) {
	if err := ctxOK(ctx); err != nil {
		return 0, err
	}
	if err := state.Validate(transferID); err != nil {
		return 0, err
	}
	raw, err := encodeState(state)
	if err != nil {
		return 0, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return 0, queue.ErrClosed
	}
	entry := q.states[transferID]
	if revision == 0 {
		if entry != nil {
			return 0, queue.ErrConflict
		}
		q.stateRev++
		q.states[transferID] = &stateEntry{raw: raw, rev: q.stateRev}
		return q.stateRev, nil
	}
	if entry == nil {
		return 0, queue.ErrNotFound
	}
	if entry.rev != revision {
		return 0, queue.ErrConflict
	}
	q.stateRev++
	entry.rev = q.stateRev
	entry.raw = raw
	return entry.rev, nil
}

// SetTokenHandler installs the responder used by RequestToken.
// A nil handler makes RequestToken return ErrNoResponders.
func (q *Queue) SetTokenHandler(h TokenHandler) {
	q.mu.Lock()
	q.tokenHandler = h
	q.mu.Unlock()
}

// RequestToken implements queue.Broker.
func (q *Queue) RequestToken(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	raw, err := msg.Encode(req)
	if err != nil {
		return nil, fmt.Errorf("queue: token request: %w", err)
	}
	parsed, err := msg.ParseTokenRequest(raw)
	if err != nil {
		return nil, fmt.Errorf("queue: token request: %w", err)
	}
	q.mu.Lock()
	handler := q.tokenHandler
	closed := q.closed
	q.mu.Unlock()
	if closed {
		return nil, queue.ErrClosed
	}
	if handler == nil {
		return nil, queue.ErrNoResponders
	}
	reply, err := handler(ctx, parsed)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reply == nil {
		return nil, errors.New("queue: token reply is nil")
	}
	encoded, err := msg.Encode(reply)
	if err != nil {
		return nil, fmt.Errorf("queue: token reply: %w", err)
	}
	parsedReply, err := msg.ParseTokenReply(encoded)
	if err != nil {
		return nil, fmt.Errorf("queue: token reply: %w", err)
	}
	return parsedReply, nil
}

func requireTransferID(id string) error {
	if id == "" || strings.ContainsFunc(id, unicode.IsSpace) || strings.IndexFunc(id, isControl) >= 0 {
		return errors.New("queue: transfer_id is empty or has whitespace")
	}
	return nil
}

func isControl(r rune) bool {
	return r < 0x20 || r == 0x7f
}

func encodeState(state queue.State) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(state); err != nil {
		return nil, fmt.Errorf("queue: state: %w", err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func decodeState(raw []byte) (queue.State, error) {
	var state queue.State
	if err := json.Unmarshal(raw, &state); err != nil {
		return queue.State{}, fmt.Errorf("queue: state: %w", err)
	}
	return state, nil
}
