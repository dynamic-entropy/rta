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
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func testLanes(t *testing.T, env *Env) {
	// Lanes are the priority mechanism. Fetch returns only the requested
	// lane, in publish order. A higher Rucio priority does not jump the
	// queue: JetStream work queues are FIFO inside the lane filter.
	publish(t, env, sampleJob(t, "job-low", msg.LaneLow, 5))
	publish(t, env, sampleJob(t, "job-high-old", msg.LaneHigh, 1))
	publish(t, env, sampleJob(t, "job-high-new", msg.LaneHigh, 5))

	first := fetchOne(t, env.Broker, msg.LaneHigh)
	if first.Job().TransferID != "job-high-old" || first.Job().Priority != 1 {
		t.Fatalf("first high %s priority %d", first.Job().TransferID, first.Job().Priority)
	}
	second := fetchOne(t, env.Broker, msg.LaneHigh)
	if second.Job().TransferID != "job-high-new" {
		t.Fatalf("second high %s", second.Job().TransferID)
	}
	fetchNone(t, env.Broker, msg.LaneHigh)

	low := fetchOne(t, env.Broker, msg.LaneLow)
	if low.Job().TransferID != "job-low" {
		t.Fatalf("low %s", low.Job().TransferID)
	}
	fetchNone(t, env.Broker, msg.LaneNormal)
	ack(t, first)
	ack(t, second)
	ack(t, low)

	publish(t, env, sampleJob(t, "job-batch-1", msg.LaneNormal, 3))
	publish(t, env, sampleJob(t, "job-batch-2", msg.LaneNormal, 3))
	publish(t, env, sampleJob(t, "job-batch-3", msg.LaneNormal, 3))
	batch := fetchN(t, env.Broker, msg.LaneNormal, 2)
	if len(batch) != 2 || batch[0].Job().TransferID != "job-batch-1" || batch[1].Job().TransferID != "job-batch-2" {
		t.Fatalf("batch %d", len(batch))
	}
	third := fetchOne(t, env.Broker, msg.LaneNormal)
	if third.Job().TransferID != "job-batch-3" {
		t.Fatalf("third %s", third.Job().TransferID)
	}
	ack(t, batch[0])
	ack(t, batch[1])
	ack(t, third)
}
