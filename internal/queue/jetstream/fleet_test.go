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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/limits"
)

func TestKVFleetHonoursCapAndExpiry(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	if _, err := Init(t.Context(), cfg, Options{}); err != nil {
		t.Fatal(err)
	}
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })

	a, err := b.OpenFleet(t.Context(), 0, 1, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	c, err := b.OpenFleet(t.Context(), 0, 1, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	target := limits.Target{Link: "src:443 -> dst:443"}
	if err := a.TryAcquire(t.Context(), "job-1", "rta-a", target); err != nil {
		t.Fatal(err)
	}
	if err := c.TryAcquire(t.Context(), "job-2", "rta-b", target); !errors.Is(err, limits.ErrFleetFull) {
		t.Fatalf("second replica: %v", err)
	}
	if err := a.Refresh(t.Context(), "job-1", "rta-a", target); err != nil {
		t.Fatal(err)
	}
	if err := a.Release(t.Context(), "job-1", "rta-a", target); err != nil {
		t.Fatal(err)
	}
	if err := c.TryAcquire(t.Context(), "job-2", "rta-b", target); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(t.Context(), "job-2", "rta-b", target); err != nil {
		t.Fatal(err)
	}

	if err := a.TryAcquire(t.Context(), "job-3", "rta-dead", target); err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)
	if err := c.TryAcquire(t.Context(), "job-4", "rta-b", target); err != nil {
		t.Fatalf("expired slot was not reclaimed: %v", err)
	}
}

func TestKVFleetRatesExpire(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	if _, err := Init(t.Context(), cfg, Options{}); err != nil {
		t.Fatal(err)
	}
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	fleet, err := b.OpenFleet(t.Context(), 0, 0, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := fleet.PublishRates(t.Context(), limits.ReplicaSample{
		Agent: "rta-a",
		Exp:   time.Now().Add(150 * time.Millisecond),
		Sites: map[string]limits.SiteLoad{"DST": {InBps: 2000, InActive: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := fleet.FleetRates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Sites["DST"].InBps != 2000 {
		t.Fatalf("live %+v", got.Sites["DST"])
	}
	time.Sleep(200 * time.Millisecond)
	got, err = fleet.FleetRates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got.Sites["DST"].InBps != 0 {
		t.Fatalf("expired sample still counted: %+v", got.Sites["DST"])
	}
}

func TestKVFleetConcurrentRelease(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	if _, err := Init(t.Context(), cfg, Options{}); err != nil {
		t.Fatal(err)
	}
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	fleet, err := b.OpenFleet(t.Context(), 0, 8, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	target := limits.Target{Link: "src:443 -> dst:443"}
	errc := make(chan error, 32)
	for i := range 32 {
		go func(i int) {
			id := fmt.Sprintf("job-%d", i)
			agent := "rta-a"
			if i%2 == 1 {
				agent = "rta-b"
			}
			for {
				err := fleet.TryAcquire(t.Context(), id, agent, target)
				if err == nil {
					break
				}
				if !errors.Is(err, limits.ErrFleetFull) {
					errc <- err
					return
				}
				time.Sleep(time.Millisecond)
			}
			errc <- fleet.Release(t.Context(), id, agent, target)
		}(i)
	}
	for range 32 {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
}
