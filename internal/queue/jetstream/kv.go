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

package jetstream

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

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// PutCancel stores a cancel tombstone under its transfer id.
// Watches already running observe it, and so does a later watch.
func (b *Broker) PutCancel(ctx context.Context, cancel *msg.Cancel) error {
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
	if b.isClosed() {
		return queue.ErrClosed
	}
	if _, err := b.cancelKV.Put(ctx, parsed.TransferID, raw); err != nil {
		return fmt.Errorf("queue: put cancel: %w", err)
	}
	return nil
}

// WatchCancels implements queue.Broker. The first batch is the latest
// value of each key, then CancelSnapshotDone, then later puts, deletes,
// and purges. The channel closes when ctx ends or the broker closes.
// If the watch drops while the connection reconnects, it is restarted
// for new updates. A missed tombstone is still visible to IsCancelled.
func (b *Broker) WatchCancels(ctx context.Context) (<-chan queue.CancelEvent, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	wctx, cancel := context.WithCancel(ctx)
	kick := make(chan struct{}, 1)
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		cancel()
		return nil, queue.ErrClosed
	}
	b.watches = append(b.watches, cancel)
	b.kicks = append(b.kicks, kick)
	b.mu.Unlock()

	watcher, err := b.cancelKV.Watch(wctx, ">")
	if err != nil {
		cancel()
		b.untrackKick(kick)
		return nil, err
	}
	out := make(chan queue.CancelEvent)
	b.wg.Go(func() {
		defer close(out)
		defer cancel()
		defer b.untrackKick(kick)
		b.pumpWatch(wctx, watcher, out, kick)
	})
	return out, nil
}

func (b *Broker) untrackKick(kick chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.kicks = slices.DeleteFunc(b.kicks, func(c chan struct{}) bool { return c == kick })
}

func (b *Broker) pumpWatch(ctx context.Context, w natsjs.KeyWatcher, out chan<- queue.CancelEvent, kick <-chan struct{}) {
	snapshot := true
	for {
		if !b.readWatch(ctx, w, out, kick, &snapshot) {
			return
		}
		// The replacement watch is UpdatesOnly once the snapshot has
		// finished, so a tombstone written during the gap is not
		// delivered. CancelResync tells the agent to read the bucket.
		if !b.sendEvent(ctx, out, queue.CancelEvent{Op: queue.CancelResync}) {
			return
		}
		var err error
		if snapshot {
			w, err = b.cancelKV.Watch(ctx, ">")
		} else {
			w, err = b.cancelKV.Watch(ctx, ">", natsjs.UpdatesOnly())
		}
		if err != nil {
			if ctx.Err() != nil || b.isClosed() {
				return
			}
			if !b.pause(ctx, 200*time.Millisecond) {
				return
			}
			continue
		}
	}
}

// readWatch forwards one watcher. It returns true when the watcher
// ended after the snapshot and the caller should subscribe again.
func (b *Broker) readWatch(ctx context.Context, w natsjs.KeyWatcher, out chan<- queue.CancelEvent, kick <-chan struct{}, snapshot *bool) bool {
	updates := w.Updates()
	for {
		select {
		case <-ctx.Done():
			_ = w.Stop()
			return false
		case <-b.done:
			_ = w.Stop()
			return false
		case <-kick:
			// The ordered consumer can stay open across a reconnect
			// without delivering. Stop it and subscribe again.
			_ = w.Stop()
			return true
		case entry, ok := <-updates:
			if !ok {
				if ctx.Err() != nil || b.isClosed() {
					return false
				}
				return true
			}
			if entry == nil {
				if *snapshot {
					if !b.sendEvent(ctx, out, queue.CancelEvent{Op: queue.CancelSnapshotDone}) {
						_ = w.Stop()
						return false
					}
					*snapshot = false
				}
				continue
			}
			ev, err := cancelEvent(entry)
			if err != nil {
				continue
			}
			if !b.sendEvent(ctx, out, ev) {
				_ = w.Stop()
				return false
			}
		}
	}
}

func (b *Broker) sendEvent(ctx context.Context, out chan<- queue.CancelEvent, ev queue.CancelEvent) bool {
	select {
	case <-ctx.Done():
		return false
	case <-b.done:
		return false
	case out <- ev:
		return true
	}
}

func cancelEvent(entry natsjs.KeyValueEntry) (queue.CancelEvent, error) {
	ev := queue.CancelEvent{Key: entry.Key(), Revision: entry.Revision()}
	switch entry.Operation() {
	case natsjs.KeyValueDelete:
		ev.Op = queue.CancelDelete
		return ev, nil
	case natsjs.KeyValuePurge:
		ev.Op = queue.CancelPurge
		return ev, nil
	default:
		parsed, err := msg.ParseCancel(entry.Value())
		if err != nil {
			return queue.CancelEvent{}, err
		}
		ev.Op = queue.CancelPut
		ev.Value = parsed
		return ev, nil
	}
}

// IsCancelled implements queue.Broker.
func (b *Broker) IsCancelled(ctx context.Context, transferID string) (bool, error) {
	if err := ctxOK(ctx); err != nil {
		return false, err
	}
	if err := requireTransferID(transferID); err != nil {
		return false, err
	}
	if b.isClosed() {
		return false, queue.ErrClosed
	}
	_, err := b.cancelKV.Get(ctx, transferID)
	if isMissing(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// GetState implements queue.Broker.
func (b *Broker) GetState(ctx context.Context, transferID string) (queue.State, uint64, error) {
	if err := ctxOK(ctx); err != nil {
		return queue.State{}, 0, err
	}
	if err := requireTransferID(transferID); err != nil {
		return queue.State{}, 0, err
	}
	if b.isClosed() {
		return queue.State{}, 0, queue.ErrClosed
	}
	entry, err := b.stateKV.Get(ctx, transferID)
	if isMissing(err) {
		return queue.State{}, 0, queue.ErrNotFound
	}
	if err != nil {
		return queue.State{}, 0, err
	}
	state, err := decodeState(entry.Value())
	if err != nil {
		return queue.State{}, 0, err
	}
	return state, entry.Revision(), nil
}

// SetState implements queue.Broker.
func (b *Broker) SetState(ctx context.Context, transferID string, state queue.State) (uint64, error) {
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
	if b.isClosed() {
		return 0, queue.ErrClosed
	}
	rev, err := b.stateKV.Put(ctx, transferID, raw)
	if err != nil {
		return 0, err
	}
	return rev, nil
}

// CASState implements queue.Broker. Revision 0 creates the key.
func (b *Broker) CASState(ctx context.Context, transferID string, state queue.State, revision uint64) (uint64, error) {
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
	if b.isClosed() {
		return 0, queue.ErrClosed
	}
	if revision == 0 {
		rev, err := b.stateKV.Create(ctx, transferID, raw)
		if err == nil {
			return rev, nil
		}
		if errors.Is(err, natsjs.ErrKeyExists) || errors.Is(err, natsjs.ErrKeyRevisionMismatch) {
			return 0, queue.ErrConflict
		}
		return 0, err
	}
	rev, err := b.stateKV.Update(ctx, transferID, raw, revision)
	if err == nil {
		return rev, nil
	}
	if isMissing(err) {
		return 0, queue.ErrNotFound
	}
	if errors.Is(err, natsjs.ErrKeyRevisionMismatch) || errors.Is(err, natsjs.ErrKeyExists) {
		if _, getErr := b.stateKV.Get(ctx, transferID); isMissing(getErr) {
			return 0, queue.ErrNotFound
		}
		return 0, queue.ErrConflict
	}
	return 0, err
}

func isMissing(err error) bool {
	return errors.Is(err, natsjs.ErrKeyNotFound) || errors.Is(err, natsjs.ErrKeyDeleted)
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
