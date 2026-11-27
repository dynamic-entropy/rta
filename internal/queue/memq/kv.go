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
	"unicode"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

type watcher struct {
	pending []msg.Cancel
	kick    chan struct{}
	done    chan struct{}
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
// watches. The value is the msg.Encode form.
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
	if _, ok := q.cancels[parsed.TransferID]; !ok {
		q.cancelOrder = append(q.cancelOrder, parsed.TransferID)
	}
	q.cancels[parsed.TransferID] = *parsed
	for _, w := range q.watchers {
		if w.dead {
			continue
		}
		w.pending = append(w.pending, *parsed)
		select {
		case w.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

// WatchCancels implements queue.Broker.
func (q *Queue) WatchCancels(ctx context.Context) (<-chan msg.Cancel, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	out := make(chan msg.Cancel)
	w := &watcher{kick: make(chan struct{}, 1), done: make(chan struct{})}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil, queue.ErrClosed
	}
	w.pending = make([]msg.Cancel, 0, len(q.cancelOrder))
	for _, id := range q.cancelOrder {
		w.pending = append(w.pending, q.cancels[id])
	}
	q.watchers = append(q.watchers, w)
	q.mu.Unlock()
	go runWatch(ctx, q, w, out)
	return out, nil
}

func runWatch(ctx context.Context, q *Queue, w *watcher, out chan<- msg.Cancel) {
	defer close(w.done)
	defer q.detach(w)
	defer close(out)
	for {
		q.mu.Lock()
		batch := w.pending
		w.pending = nil
		dead := w.dead || q.closed
		q.mu.Unlock()
		for _, cancel := range batch {
			select {
			case <-ctx.Done():
				return
			case <-q.closedCh:
				return
			case out <- cancel:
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
	return entry.value, entry.rev, nil
}

// SetState implements queue.Broker.
func (q *Queue) SetState(ctx context.Context, transferID string, state queue.State) (uint64, error) {
	if err := ctxOK(ctx); err != nil {
		return 0, err
	}
	if err := state.Validate(transferID); err != nil {
		return 0, err
	}
	if err := storeable(state); err != nil {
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
	entry.rev++
	entry.value = state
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
	if err := storeable(state); err != nil {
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
		q.states[transferID] = &stateEntry{value: state, rev: 1}
		return 1, nil
	}
	if entry == nil {
		return 0, queue.ErrNotFound
	}
	if entry.rev != revision {
		return 0, queue.ErrConflict
	}
	entry.rev++
	entry.value = state
	return entry.rev, nil
}

// SetTokenHandler installs the responder used by RequestToken.
// A nil handler makes RequestToken wait until ctx ends or the queue closes.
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
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-q.closedCh:
			return nil, queue.ErrClosed
		}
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

func storeable(state queue.State) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(state); err != nil {
		return fmt.Errorf("queue: state: %w", err)
	}
	return nil
}
