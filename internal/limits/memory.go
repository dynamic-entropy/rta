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
	"sync"
	"time"
)

// MemoryFleet is an in-process Fleet. Tests share one instance across
// gates to stand in for the KV bucket.
type MemoryFleet struct {
	mu    sync.Mutex
	hostN int
	linkN int
	lease time.Duration
	now   func() time.Time
	hosts map[string]Slot
	links map[string]Slot
	rates map[string]ReplicaSample

	watchMu sync.Mutex
	watches []chan struct{}
	closed  bool
}

// NewMemoryFleet builds a shared fleet. A zero cap is unlimited on
// that axis. lease is how long a slot survives without Refresh.
func NewMemoryFleet(hostN, linkN int, lease time.Duration) *MemoryFleet {
	if lease <= 0 {
		lease = 2 * time.Minute
	}
	return &MemoryFleet{
		hostN: hostN,
		linkN: linkN,
		lease: lease,
		now:   time.Now,
		hosts: make(map[string]Slot),
		links: make(map[string]Slot),
		rates: make(map[string]ReplicaSample),
	}
}

// SetClock replaces the clock. Tests use it to expire leases.
func (f *MemoryFleet) SetClock(now func() time.Time) {
	if f == nil || now == nil {
		return
	}
	f.mu.Lock()
	f.now = now
	f.mu.Unlock()
}

// TryAcquire implements Fleet.
func (f *MemoryFleet) TryAcquire(ctx context.Context, id, agent string, target Target) error {
	if err := fleetArgs(ctx, id, agent); err != nil {
		return err
	}
	target = normalize(target)
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	keys := fleetKeys(target, f.hostN, f.linkN)
	for _, key := range keys {
		slot := f.live(key, now)
		if i := slot.Index(id); i >= 0 {
			continue
		}
		if key.cap > 0 && len(slot.Holders) >= key.cap {
			return ErrFleetFull
		}
	}
	exp := now.Add(f.lease)
	for _, key := range keys {
		slot := f.live(key, now)
		if i := slot.Index(id); i >= 0 {
			slot.Holders[i].Agent = agent
			slot.Holders[i].Exp = exp
		} else {
			slot.Holders = append(slot.Holders, Hold{ID: id, Agent: agent, Exp: exp})
		}
		f.store(key, slot)
	}
	return nil
}

// Release implements Fleet.
func (f *MemoryFleet) Release(ctx context.Context, id, agent string, target Target) error {
	if err := fleetArgs(ctx, id, agent); err != nil {
		return err
	}
	target = normalize(target)
	f.mu.Lock()
	now := f.now()
	changed := false
	for _, key := range fleetKeys(target, f.hostN, f.linkN) {
		slot := f.live(key, now)
		kept := slot.Holders[:0]
		for _, h := range slot.Holders {
			if h.ID == id && h.Agent == agent {
				changed = true
				continue
			}
			kept = append(kept, h)
		}
		f.store(key, Slot{Holders: kept})
	}
	f.mu.Unlock()
	if changed {
		f.broadcast()
	}
	return nil
}

// Refresh implements Fleet.
func (f *MemoryFleet) Refresh(ctx context.Context, id, agent string, target Target) error {
	if err := fleetArgs(ctx, id, agent); err != nil {
		return err
	}
	target = normalize(target)
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	exp := now.Add(f.lease)
	keys := fleetKeys(target, f.hostN, f.linkN)
	for _, key := range keys {
		slot := f.live(key, now)
		i := slot.Index(id)
		if i < 0 || slot.Holders[i].Agent != agent {
			return ErrNotHeld
		}
	}
	for _, key := range keys {
		slot := f.live(key, now)
		i := slot.Index(id)
		slot.Holders[i].Exp = exp
		f.store(key, slot)
	}
	return nil
}

// RefreshMany implements Fleet. One lock covers every key.
func (f *MemoryFleet) RefreshMany(ctx context.Context, agent string, holds []Held) error {
	for _, h := range holds {
		if err := f.Refresh(ctx, h.ID, agent, h.Target); err != nil {
			return err
		}
	}
	return nil
}

// Watch implements Fleet.
func (f *MemoryFleet) Watch(ctx context.Context) (<-chan struct{}, error) {
	if f == nil {
		return nil, errors.New("limits: fleet is nil")
	}
	if ctx == nil {
		return nil, context.Canceled
	}
	ch := make(chan struct{}, 1)
	f.watchMu.Lock()
	if f.closed {
		f.watchMu.Unlock()
		close(ch)
		return ch, nil
	}
	f.watches = append(f.watches, ch)
	f.watchMu.Unlock()
	go func() {
		<-ctx.Done()
		f.dropWatch(ch)
	}()
	return ch, nil
}

// Close implements Fleet.
func (f *MemoryFleet) Close() error {
	if f == nil {
		return nil
	}
	f.watchMu.Lock()
	defer f.watchMu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	for _, ch := range f.watches {
		close(ch)
	}
	f.watches = nil
	return nil
}

// Count is the live holder count for link. Tests read it.
func (f *MemoryFleet) Count(link string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.live(fleetKey{kind: "l", name: link, cap: f.linkN}, f.now()).Holders)
}

type fleetKey struct {
	kind string
	name string
	cap  int
}

func fleetKeys(target Target, hostN, linkN int) []fleetKey {
	var keys []fleetKey
	if hostN > 0 {
		for _, h := range target.Hosts {
			keys = append(keys, fleetKey{kind: "h", name: h, cap: hostN})
		}
	}
	if linkN > 0 && target.Link != "" {
		keys = append(keys, fleetKey{kind: "l", name: target.Link, cap: linkN})
	}
	return keys
}

func (f *MemoryFleet) live(key fleetKey, now time.Time) Slot {
	var slot Slot
	switch key.kind {
	case "h":
		slot = f.hosts[key.name]
	default:
		slot = f.links[key.name]
	}
	return slot.Live(now)
}

func (f *MemoryFleet) store(key fleetKey, slot Slot) {
	switch key.kind {
	case "h":
		if len(slot.Holders) == 0 {
			delete(f.hosts, key.name)
			return
		}
		f.hosts[key.name] = slot
	default:
		if len(slot.Holders) == 0 {
			delete(f.links, key.name)
			return
		}
		f.links[key.name] = slot
	}
}

func (f *MemoryFleet) broadcast() {
	f.watchMu.Lock()
	defer f.watchMu.Unlock()
	for _, ch := range f.watches {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// PublishRates implements Fleet.
func (f *MemoryFleet) PublishRates(ctx context.Context, sample ReplicaSample) error {
	if f == nil {
		return errors.New("limits: fleet is nil")
	}
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if sample.Agent == "" {
		return ErrNotHeld
	}
	f.mu.Lock()
	if sample.Exp.IsZero() {
		sample.Exp = f.now().Add(RateTTL)
	}
	if sample.Sites == nil {
		sample.Sites = map[string]SiteLoad{}
	}
	f.rates[sample.Agent] = sample
	f.mu.Unlock()
	f.broadcast()
	return nil
}

// FleetRates implements Fleet.
func (f *MemoryFleet) FleetRates(ctx context.Context) (FleetRates, error) {
	if f == nil {
		return FleetRates{}, errors.New("limits: fleet is nil")
	}
	if ctx == nil {
		return FleetRates{}, context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return FleetRates{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	samples := make([]ReplicaSample, 0, len(f.rates))
	for agent, sample := range f.rates {
		if !sample.Live(now) {
			delete(f.rates, agent)
			continue
		}
		samples = append(samples, sample)
	}
	return SumRates(samples, now), nil
}

func (f *MemoryFleet) dropWatch(ch chan struct{}) {
	f.watchMu.Lock()
	defer f.watchMu.Unlock()
	for i, cur := range f.watches {
		if cur != ch {
			continue
		}
		f.watches = append(f.watches[:i], f.watches[i+1:]...)
		close(ch)
		return
	}
}

func fleetArgs(ctx context.Context, id, agent string) error {
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" || agent == "" {
		return ErrNotHeld
	}
	return nil
}
