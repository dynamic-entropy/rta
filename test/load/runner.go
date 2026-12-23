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

package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/msg"
)

type obs struct {
	state     string
	at        time.Time
	submitted time.Time
	started   time.Time
}

type runner struct {
	ctx        context.Context
	study      *Study
	opts       runOpts
	cl         *cluster
	store      *storeClient
	nc         *nats.Conn
	js         natsjs.JetStream
	kv         natsjs.KeyValue
	results    natsjs.ConsumeContext
	baseURL    string
	xrootd     bool
	agent      *child
	agentPID   int
	metricsURL string
	pprofURL   string
	profDir    string
	tokenReqs  atomic.Int64

	mu   sync.Mutex
	got  map[string]obs
	seen map[string]int
}

func (r *runner) alive() error {
	if r.agent == nil {
		return errors.New("agent is not running")
	}
	select {
	case <-r.agent.done:
		return errors.New("agent exited")
	default:
		return nil
	}
}

func (r *runner) note(text string) {
	r.study.Notes = append(r.study.Notes, text)
}

func (r *runner) stateCount(ids []string, state string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, id := range ids {
		o, ok := r.got[id]
		if !ok {
			continue
		}
		if state == "" || o.state == state {
			n++
		}
	}
	return n
}

func (r *runner) known(ids []string) int { return r.stateCount(ids, "") }

func (r *runner) inflight(ids []string, n int) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, id := range ids {
		if _, ok := r.got[id]; ok {
			continue
		}
		out = append(out, id)
		if len(out) == n {
			break
		}
	}
	return out
}

func (r *runner) waitState(id, state string, timeout time.Duration, start time.Time) (float64, bool) {
	deadline := time.Now().Add(timeout)
	for {
		r.mu.Lock()
		o, ok := r.got[id]
		r.mu.Unlock()
		if ok && o.state == state {
			return o.at.Sub(start).Seconds(), true
		}
		if time.Now().After(deadline) {
			return 0, false
		}
		select {
		case <-r.ctx.Done():
			return 0, false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (r *runner) waitKnown(ctx context.Context, ids []string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		if r.known(ids) >= len(ids) {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (r *runner) lags(ids []string) []float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []float64
	for _, id := range ids {
		o, ok := r.got[id]
		// Canceled results stamp StartedAt at cancel time, not at pickup.
		if !ok || o.state != string(msg.StatusDone) || o.started.IsZero() || o.submitted.IsZero() {
			continue
		}
		out = append(out, o.started.Sub(o.submitted).Seconds())
	}
	return out
}

func (r *runner) remember(res *msg.TransferResult) {
	if res == nil {
		return
	}
	r.mu.Lock()
	if r.seen == nil {
		r.seen = map[string]int{}
	}
	r.seen[res.TransferID]++
	r.got[res.TransferID] = obs{
		state:     string(res.State),
		at:        time.Now(),
		submitted: res.SubmittedAt,
		started:   res.StartedAt,
	}
	r.mu.Unlock()
}

func (r *runner) duplicates(ids []string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, id := range ids {
		if r.seen[id] > 1 {
			n++
		}
	}
	return n
}
