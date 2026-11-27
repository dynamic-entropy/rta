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
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func testPublish(t *testing.T, env *Env) {
	ctx := context.Background()
	if err := env.PublishJob(ctx, &msg.TransferJob{}); err == nil {
		t.Fatal("invalid job published")
	}
	fetchNone(t, env.Broker, msg.LaneNormal)

	job := sampleJob(t, "job-dedup", msg.LaneNormal, 3)
	publish(t, env, job)
	publish(t, env, job)
	batch := fetchN(t, env.Broker, msg.LaneNormal, 10)
	if len(batch) != 1 || batch[0].Job().TransferID != job.TransferID {
		t.Fatalf("dedup fetch %d", len(batch))
	}
	ack(t, batch[0])
	publish(t, env, job)
	fetchNone(t, env.Broker, msg.LaneNormal)

	result := sampleResult(t, job.TransferID)
	if err := env.Broker.PublishResult(ctx, result); err != nil {
		t.Fatalf("publish result: %v", err)
	}
	if err := env.Broker.PublishResult(ctx, result); err != nil {
		t.Fatalf("duplicate result: %v", err)
	}
	got := env.Results()
	if len(got) != 1 || got[0].TransferID != job.TransferID || got[0].State != msg.StatusDone {
		t.Fatalf("results %d", len(got))
	}
	if string(got[0].Metadata) != "{}" {
		t.Fatalf("metadata %s", got[0].Metadata)
	}
	if err := env.Broker.PublishResult(ctx, &msg.TransferResult{}); err == nil {
		t.Fatal("invalid result published")
	}
	if len(env.Results()) != 1 {
		t.Fatalf("invalid result was stored, %d results", len(env.Results()))
	}
}
