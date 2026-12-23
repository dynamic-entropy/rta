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
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/limits"
)

const fleetRetries = 64

// Fleet is the KV-backed limits.Fleet on bucket rta_limits.
type Fleet struct {
	kv    natsjs.KeyValue
	hostN int
	linkN int
	lease time.Duration
	now   func() time.Time
}

// OpenFleet binds the rta_limits bucket. The bucket must already
// exist; rta admin init creates it. lease is the slot lifetime
// without Refresh, normally the consumer AckWait.
func (b *Broker) OpenFleet(ctx context.Context, hostN, linkN int, lease time.Duration) (*Fleet, error) {
	if b == nil || b.js == nil {
		return nil, errors.New("jetstream: broker is nil")
	}
	if b.isClosed() {
		return nil, errors.New("jetstream: broker is closed")
	}
	kv, err := b.js.KeyValue(ctx, bucketLimits)
	if err != nil {
		return nil, fmt.Errorf("bucket %s: %w", bucketLimits, err)
	}
	if lease <= 0 {
		lease = 2 * time.Minute
	}
	return &Fleet{kv: kv, hostN: hostN, linkN: linkN, lease: lease, now: time.Now}, nil
}

// TryAcquire implements limits.Fleet.
func (f *Fleet) TryAcquire(ctx context.Context, id, agent string, target limits.Target) error {
	keys := f.keys(target)
	taken := make([]string, 0, len(keys))
	for _, key := range keys {
		if err := f.claim(ctx, key.name, key.cap, id, agent); err != nil {
			for _, key := range slices.Backward(taken) {
				_ = f.drop(ctx, key, id, agent)
			}
			return err
		}
		taken = append(taken, key.name)
	}
	return nil
}

// Release implements limits.Fleet.
func (f *Fleet) Release(ctx context.Context, id, agent string, target limits.Target) error {
	var errs []error
	for _, key := range f.keys(target) {
		if err := f.drop(ctx, key.name, id, agent); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Refresh implements limits.Fleet.
func (f *Fleet) Refresh(ctx context.Context, id, agent string, target limits.Target) error {
	for _, key := range f.keys(target) {
		if err := f.touch(ctx, key.name, id, agent); err != nil {
			return err
		}
	}
	return nil
}

// Watch implements limits.Fleet.
func (f *Fleet) Watch(ctx context.Context) (<-chan struct{}, error) {
	if f == nil || f.kv == nil {
		return nil, errors.New("jetstream: fleet is nil")
	}
	w, err := f.kv.WatchAll(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan struct{}, 1)
	go func() {
		defer close(out)
		defer func() { _ = w.Stop() }()
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-w.Updates():
				if !ok {
					return
				}
				select {
				case out <- struct{}{}:
				default:
				}
			}
		}
	}()
	return out, nil
}

// Close implements limits.Fleet. The broker owns the connection.
func (f *Fleet) Close() error { return nil }

type fleetAxis struct {
	name string
	cap  int
}

func (f *Fleet) keys(target limits.Target) []fleetAxis {
	var keys []fleetAxis
	if f.hostN > 0 {
		for _, h := range target.Hosts {
			keys = append(keys, fleetAxis{name: "h." + hex.EncodeToString([]byte(h)), cap: f.hostN})
		}
	}
	if f.linkN > 0 && target.Link != "" {
		keys = append(keys, fleetAxis{name: "l." + hex.EncodeToString([]byte(target.Link)), cap: f.linkN})
	}
	return keys
}

func (f *Fleet) claim(ctx context.Context, key string, capN int, id, agent string) error {
	var last error
	for range fleetRetries {
		if err := ctx.Err(); err != nil {
			return err
		}
		slot, rev, err := f.load(ctx, key)
		if err != nil {
			return err
		}
		now := f.now()
		slot = slot.Live(now)
		if i := slot.Index(id); i >= 0 {
			slot.Holders[i].Agent = agent
			slot.Holders[i].Exp = now.Add(f.lease)
		} else {
			if capN > 0 && len(slot.Holders) >= capN {
				return limits.ErrFleetFull
			}
			slot.Holders = append(slot.Holders, limits.Hold{ID: id, Agent: agent, Exp: now.Add(f.lease)})
		}
		if err := f.save(ctx, key, slot, rev); err != nil {
			last = err
			if conflict(err) {
				if err := pause(ctx); err != nil {
					return err
				}
				continue
			}
			return err
		}
		return nil
	}
	if last == nil {
		last = limits.ErrFleetFull
	}
	return last
}

func (f *Fleet) drop(ctx context.Context, key, id, agent string) error {
	var last error
	for range fleetRetries {
		if err := ctx.Err(); err != nil {
			return err
		}
		slot, rev, err := f.load(ctx, key)
		if err != nil {
			return err
		}
		if rev == 0 {
			return nil
		}
		now := f.now()
		live := slot.Live(now)
		kept := make([]limits.Hold, 0, len(live.Holders))
		for _, h := range live.Holders {
			if h.ID == id && h.Agent == agent {
				continue
			}
			kept = append(kept, h)
		}
		if len(kept) == len(live.Holders) && len(live.Holders) == len(slot.Holders) {
			return nil
		}
		next := limits.Slot{Holders: kept}
		if err := f.save(ctx, key, next, rev); err != nil {
			last = err
			if conflict(err) {
				if err := pause(ctx); err != nil {
					return err
				}
				continue
			}
			return err
		}
		return nil
	}
	return last
}

func (f *Fleet) touch(ctx context.Context, key, id, agent string) error {
	var last error
	for range fleetRetries {
		if err := ctx.Err(); err != nil {
			return err
		}
		slot, rev, err := f.load(ctx, key)
		if err != nil {
			return err
		}
		now := f.now()
		slot = slot.Live(now)
		i := slot.Index(id)
		if i < 0 || slot.Holders[i].Agent != agent {
			return limits.ErrNotHeld
		}
		slot.Holders[i].Exp = now.Add(f.lease)
		if err := f.save(ctx, key, slot, rev); err != nil {
			last = err
			if conflict(err) {
				if err := pause(ctx); err != nil {
					return err
				}
				continue
			}
			return err
		}
		return nil
	}
	return last
}

func pause(ctx context.Context) error {
	t := time.NewTimer(time.Millisecond)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func conflict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, natsjs.ErrKeyExists) || errors.Is(err, natsjs.ErrKeyRevisionMismatch) {
		return true
	}
	// Delete and Update both surface a lost race as "wrong last
	// sequence". Some wraps do not match the sentinel.
	return strings.Contains(err.Error(), "wrong last sequence") || strings.Contains(err.Error(), "key revision mismatch")
}

func (f *Fleet) load(ctx context.Context, key string) (limits.Slot, uint64, error) {
	entry, err := f.kv.Get(ctx, key)
	if isMissing(err) {
		return limits.Slot{}, 0, nil
	}
	if err != nil {
		return limits.Slot{}, 0, err
	}
	var slot limits.Slot
	if err := json.Unmarshal(entry.Value(), &slot); err != nil {
		return limits.Slot{}, 0, fmt.Errorf("limits: slot %s: %w", key, err)
	}
	return slot, entry.Revision(), nil
}

func (f *Fleet) save(ctx context.Context, key string, slot limits.Slot, rev uint64) error {
	if len(slot.Holders) == 0 && rev != 0 {
		return f.kv.Delete(ctx, key, natsjs.LastRevision(rev))
	}
	raw, err := json.Marshal(slot)
	if err != nil {
		return err
	}
	if rev == 0 {
		_, err = f.kv.Create(ctx, key, raw)
		return err
	}
	_, err = f.kv.Update(ctx, key, raw, rev)
	return err
}
