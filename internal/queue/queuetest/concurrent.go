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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func testConcurrentConsumers(t *testing.T, env *Env) {
	const workers = 8
	const jobs = 32
	ctx := context.Background()
	ids := make([]string, jobs)
	for i := range ids {
		ids[i] = fmt.Sprintf("job-%02d", i)
		publish(t, env, sampleJob(t, ids[i], msg.LaneNormal, 3))
	}

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var n atomic.Int32
	var mu sync.Mutex
	got := make(map[string]int, jobs)
	errc := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				batch, err := env.Broker.Fetch(runCtx, msg.LaneNormal, 1)
				if err != nil {
					if runCtx.Err() != nil {
						return
					}
					errc <- err
					cancel()
					return
				}
				for _, d := range batch {
					id := d.Job().TransferID
					if d.NumDelivered() != 1 {
						errc <- fmt.Errorf("delivery %s #%d", id, d.NumDelivered())
						cancel()
						return
					}
					mu.Lock()
					got[id]++
					mu.Unlock()
					if err := d.Ack(context.WithoutCancel(runCtx)); err != nil {
						errc <- err
						cancel()
						return
					}
					if n.Add(1) == jobs {
						cancel()
					}
				}
			}
		})
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Errorf("consumer: %v", err)
	}
	if n.Load() != jobs {
		t.Fatalf("acked %d, want %d", n.Load(), jobs)
	}
	if len(got) != jobs {
		t.Fatalf("distinct jobs %d, want %d", len(got), jobs)
	}
	for _, id := range ids {
		if got[id] != 1 {
			t.Errorf("%s delivered %d times", id, got[id])
		}
	}
}
