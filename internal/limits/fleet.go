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
	"time"
)

// ErrFleetFull means every slot on a host or link is held by a live
// lease. The caller queues the job. It is not a transport failure.
var ErrFleetFull = errors.New("limits: fleet cap is full")

// ErrNotHeld means this agent does not hold a fleet slot for the
// transfer. Refresh returns it when the lease expired or another
// owner took the slot over.
var ErrNotHeld = errors.New("limits: fleet slot is not held")

// Fleet is the shared per-host and per-link cap. Every replica talks
// to the same Fleet, so the configured cap is the fleet ceiling even
// when the scaler is below its maximum.
//
// A slot is a lease. Refresh extends it. Release drops it. A replica
// that dies without releasing leaves a lease that expires, and the
// next TryAcquire reclaims that slot.
type Fleet interface {
	// TryAcquire takes every host slot and the link slot for id.
	// The same id held by this agent is refreshed and succeeds.
	// The same id held by another agent is taken over, so a
	// redelivery does not consume a second slot. ErrFleetFull means
	// the job must wait.
	TryAcquire(ctx context.Context, id, agent string, target Target) error

	// Release drops slots held by agent for id. A slot already taken
	// over by another agent is left alone. Release is idempotent.
	Release(ctx context.Context, id, agent string, target Target) error

	// Refresh extends the lease on slots agent holds for id.
	Refresh(ctx context.Context, id, agent string, target Target) error

	// RefreshMany extends this agent's leases. Implementations should
	// rewrite each host or link key once, not once per transfer.
	RefreshMany(ctx context.Context, agent string, holds []Held) error

	// Watch returns a channel that receives a value when a slot may
	// have freed. The channel closes when ctx ends or the fleet is
	// closed. A nil channel means the caller should poll.
	Watch(ctx context.Context) (<-chan struct{}, error)

	// Close ends watches. It does not release slots; expiry does that
	// if the process is gone.
	Close() error

	// PublishRates stores this replica's current per-RSE throughput
	// and active counts. The sample expires if it is not refreshed.
	PublishRates(ctx context.Context, sample ReplicaSample) error

	// FleetRates sums live replica samples. An expired replica is
	// omitted, so a crash stops counting toward the site budget.
	FleetRates(ctx context.Context) (FleetRates, error)
}

// RateTTL is how long a replica throughput sample stays live without
// PublishRates. A crashed replica drops out of the fleet budget after
// this interval.
const RateTTL = 5 * time.Second

// SiteLoad is one RSE's live throughput and active transfer counts.
type SiteLoad struct {
	InBps     float64 `json:"in_bps"`
	OutBps    float64 `json:"out_bps"`
	InActive  int     `json:"in_active"`
	OutActive int     `json:"out_active"`

	// Ended is the part of Bps that belongs to finished transfers.
	// Measured is how many active transfers Bps includes. Speed is the
	// usual rate of one transfer. A replica that predates these fields
	// sends none of them.
	InEnded     float64 `json:"in_ended,omitempty"`
	OutEnded    float64 `json:"out_ended,omitempty"`
	InMeasured  int     `json:"in_measured,omitempty"`
	OutMeasured int     `json:"out_measured,omitempty"`
	InSpeed     float64 `json:"in_speed,omitempty"`
	OutSpeed    float64 `json:"out_speed,omitempty"`
}

// ReplicaSample is one replica's contribution to the fleet budget.
type ReplicaSample struct {
	Agent string              `json:"agent"`
	Exp   time.Time           `json:"exp"`
	Sites map[string]SiteLoad `json:"sites"`
}

// FleetRates is the sum of live replica samples.
type FleetRates struct {
	Sites map[string]SiteLoad
}

// Live reports whether the sample is still inside its TTL.
func (s ReplicaSample) Live(now time.Time) bool {
	return s.Agent != "" && s.Exp.After(now)
}

// Held is one admitted transfer whose fleet lease must be refreshed.
type Held struct {
	ID     string
	Target Target
}

// Hold is one lease inside a fleet slot record.
type Hold struct {
	ID    string    `json:"id"`
	Agent string    `json:"agent"`
	Exp   time.Time `json:"exp"`
}

// Slot is the stored value for one host or one link.
type Slot struct {
	Holders []Hold `json:"holders"`
}

// Live drops holders whose lease has expired.
func (s Slot) Live(now time.Time) Slot {
	if len(s.Holders) == 0 {
		return Slot{}
	}
	out := make([]Hold, 0, len(s.Holders))
	for _, h := range s.Holders {
		if h.Exp.After(now) {
			out = append(out, h)
		}
	}
	return Slot{Holders: out}
}

// Index finds the holder for id, or -1.
func (s Slot) Index(id string) int {
	for i, h := range s.Holders {
		if h.ID == id {
			return i
		}
	}
	return -1
}
