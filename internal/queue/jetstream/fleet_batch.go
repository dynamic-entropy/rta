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
	"sync"

	"github.com/dynamic-entropy/rta/internal/limits"
)

type opKind int

const (
	opAcquire opKind = iota
	opRelease
	opRefresh
)

type keyWait struct {
	kind  opKind
	capN  int
	id    string
	agent string
	ids   []string
	err   error
	done  chan struct{}
}

type keyGate struct {
	mu     sync.Mutex
	leader bool
	q      []*keyWait
}

func (f *Fleet) gate(key string) *keyGate {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gates == nil {
		f.gates = make(map[string]*keyGate)
	}
	g := f.gates[key]
	if g == nil {
		g = &keyGate{}
		f.gates[key] = g
	}
	return g
}

func (f *Fleet) submit(ctx context.Context, key string, w *keyWait) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.done = make(chan struct{})
	g := f.gate(key)
	g.mu.Lock()
	g.q = append(g.q, w)
	if g.leader {
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.done:
			return w.err
		}
	}
	g.leader = true
	g.mu.Unlock()
	f.lead(ctx, key, g)
	select {
	case <-w.done:
		return w.err
	default:
		return w.err
	}
}

func (f *Fleet) lead(ctx context.Context, key string, g *keyGate) {
	for {
		g.mu.Lock()
		batch := g.q
		g.q = nil
		if len(batch) == 0 {
			g.leader = false
			g.mu.Unlock()
			return
		}
		g.mu.Unlock()
		f.applyBatch(ctx, key, batch)
		for _, w := range batch {
			close(w.done)
		}
	}
}

func (f *Fleet) applyBatch(ctx context.Context, key string, batch []*keyWait) {
	capN := 0
	for _, w := range batch {
		if w.capN > capN {
			capN = w.capN
		}
	}
	var last error
	for range fleetRetries {
		if err := ctx.Err(); err != nil {
			for _, w := range batch {
				w.err = err
			}
			return
		}
		slot, rev, err := f.load(ctx, key)
		if err != nil {
			for _, w := range batch {
				w.err = err
			}
			return
		}
		now := f.now()
		slot = slot.Live(now)
		exp := now.Add(f.lease)
		for _, w := range batch {
			w.err = nil
			switch w.kind {
			case opAcquire:
				if i := slot.Index(w.id); i >= 0 {
					slot.Holders[i].Agent = w.agent
					slot.Holders[i].Exp = exp
					continue
				}
				if capN > 0 && len(slot.Holders) >= capN {
					w.err = limits.ErrFleetFull
					continue
				}
				slot.Holders = append(slot.Holders, limits.Hold{ID: w.id, Agent: w.agent, Exp: exp})
			case opRelease:
				kept := slot.Holders[:0]
				for _, h := range slot.Holders {
					if h.ID == w.id && h.Agent == w.agent {
						continue
					}
					kept = append(kept, h)
				}
				slot.Holders = kept
			case opRefresh:
				for _, id := range w.ids {
					i := slot.Index(id)
					if i < 0 || slot.Holders[i].Agent != w.agent {
						w.err = limits.ErrNotHeld
						continue
					}
					slot.Holders[i].Exp = exp
				}
			}
		}
		if err := f.save(ctx, key, slot, rev); err != nil {
			last = err
			if conflict(err) {
				if err := pause(ctx); err != nil {
					for _, w := range batch {
						w.err = err
					}
					return
				}
				continue
			}
			for _, w := range batch {
				w.err = err
			}
			return
		}
		return
	}
	for _, w := range batch {
		if w.err == nil {
			w.err = last
		}
	}
}
