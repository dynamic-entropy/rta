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

package queuetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/queue"
)

func testCAS(t *testing.T, env *Env) {
	ctx := context.Background()
	const id = "job-state"
	if _, _, err := env.Broker.GetState(ctx, id); !errors.Is(err, queue.ErrNotFound) {
		t.Fatalf("get missing: %v", err)
	}
	if _, err := env.Broker.CASState(ctx, id, sampleState("agent-seed"), 4); !errors.Is(err, queue.ErrNotFound) {
		t.Fatalf("cas missing: %v", err)
	}

	rev, err := env.Broker.CASState(ctx, id, sampleState("agent-seed"), 0)
	if err != nil || rev == 0 {
		t.Fatalf("create rev %d err %v", rev, err)
	}
	if _, err := env.Broker.CASState(ctx, id, sampleState("agent-other"), 0); !errors.Is(err, queue.ErrConflict) {
		t.Fatalf("second create: %v", err)
	}

	next := sampleState("agent-owner")
	next.State = "copy&phase"
	next.UpdatedAt = time.Date(2026, 11, 27, 10, 30, 0, 123456789, time.FixedZone("CET", 3600))
	rev2, err := env.Broker.CASState(ctx, id, next, rev)
	if err != nil || rev2 <= rev {
		t.Fatalf("update rev %d after %d err %v", rev2, rev, err)
	}
	if _, err := env.Broker.CASState(ctx, id, sampleState("agent-stale"), rev); !errors.Is(err, queue.ErrConflict) {
		t.Fatalf("stale cas: %v", err)
	}
	got, gotRev, err := env.Broker.GetState(ctx, id)
	if err != nil || gotRev != rev2 || got.AgentID != "agent-owner" || got.State != "copy&phase" || !got.UpdatedAt.Equal(next.UpdatedAt) {
		t.Fatalf("state %+v rev %d err %v", got, gotRev, err)
	}

	forced := sampleState("agent-forced")
	rev3, err := env.Broker.SetState(ctx, id, forced)
	if err != nil || rev3 <= rev2 {
		t.Fatalf("set rev %d after %d err %v", rev3, rev2, err)
	}
	if _, err := env.Broker.CASState(ctx, id, sampleState("agent-stale"), rev2); !errors.Is(err, queue.ErrConflict) {
		t.Fatalf("cas after set: %v", err)
	}

	const racers = 16
	var wins atomic.Int32
	var wg sync.WaitGroup
	errc := make(chan error, racers)
	for i := range racers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := sampleState("agent-seed")
			st.AgentID = fmt.Sprintf("agent-%02d", i)
			_, casErr := env.Broker.CASState(ctx, id, st, rev3)
			if casErr == nil {
				wins.Add(1)
				return
			}
			if !errors.Is(casErr, queue.ErrConflict) {
				errc <- casErr
			}
		}(i)
	}
	wg.Wait()
	close(errc)
	for casErr := range errc {
		t.Errorf("cas race: %v", casErr)
	}
	if wins.Load() != 1 {
		t.Fatalf("cas winners %d, want 1", wins.Load())
	}
	got, gotRev, err = env.Broker.GetState(ctx, id)
	if err != nil || gotRev <= rev3 || got.AgentID == "agent-forced" {
		t.Fatalf("after race %+v rev %d after %d err %v", got, gotRev, rev3, err)
	}
}
