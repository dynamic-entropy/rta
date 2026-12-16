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
	fetchNone(t, env, msg.LaneNormal)

	job := sampleJob(t, "job-dedup", msg.LaneNormal, 3)
	publish(t, env, job)
	publish(t, env, job)
	// The job Nats-Msg-Id is the transfer id. A later attempt is the
	// same id, so it does not enqueue a second copy.
	retry := *job
	retry.Attempt = 2
	publish(t, env, &retry)
	batch := fetchN(t, env.Broker, msg.LaneNormal, 10)
	if len(batch) != 1 {
		t.Fatalf("dedup fetch %d", len(batch))
	}
	if batch[0].Job().TransferID != job.TransferID || batch[0].Job().Attempt != job.Attempt {
		t.Fatalf("dedup job %s attempt %d", batch[0].Job().TransferID, batch[0].Job().Attempt)
	}
	ack(t, batch[0])
	publish(t, env, job)
	fetchNone(t, env, msg.LaneNormal)

	result := sampleResult(t, job.TransferID)
	if err := env.Broker.PublishResult(ctx, result); err != nil {
		t.Fatalf("publish result: %v", err)
	}
	if err := env.Broker.PublishResult(ctx, result); err != nil {
		t.Fatalf("duplicate result: %v", err)
	}
	// A result id is transfer_id:state. Another attempt of the same
	// state is a duplicate. A different state is a second result.
	sameState := *result
	sameState.Attempt = 2
	if err := env.Broker.PublishResult(ctx, &sameState); err != nil {
		t.Fatalf("duplicate result attempt: %v", err)
	}
	got := env.Results()
	if len(got) != 1 || got[0].TransferID != job.TransferID || got[0].State != msg.StatusDone || got[0].Attempt != 1 {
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
	canceled := *result
	canceled.State = msg.StatusCanceled
	canceled.Attempt = 3
	canceled.SourceURLUsed = ""
	canceled.CopyModeUsed = ""
	if err := env.Broker.PublishResult(ctx, &canceled); err != nil {
		t.Fatalf("publish canceled: %v", err)
	}
	got = env.Results()
	if len(got) != 2 || got[0].State != msg.StatusDone || got[1].State != msg.StatusCanceled || got[1].TransferID != job.TransferID {
		t.Fatalf("canceled result count %d", len(got))
	}
}
