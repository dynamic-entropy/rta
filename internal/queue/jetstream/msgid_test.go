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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// TestPublishMsgIDs checks the headers JetStream stores.
// A job's Nats-Msg-Id is the transfer id, so a later attempt is a
// duplicate. A result's Nats-Msg-Id is transfer_id:state, so the same
// state is a duplicate and a different state is kept.
func TestPublishMsgIDs(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	provisionLayout(t, js, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}, time.Hour)
	ctx := t.Context()
	b, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	job := testJob(t, "job-msgid", msg.LaneNormal)
	if err := b.PublishJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	retry := *job
	retry.Attempt = job.Attempt + 1
	if err := b.PublishJob(ctx, &retry); err != nil {
		t.Fatal(err)
	}
	jobs := storedMsgs(t, js, streamJobs)
	if len(jobs) != 1 {
		t.Fatalf("jobs stored %d", len(jobs))
	}
	if got := jobs[0].Header.Get(nats.MsgIdHdr); got != job.TransferID {
		t.Fatalf("job Nats-Msg-Id %q", got)
	}

	done := msgidResult(t, job, msg.StatusDone, 1)
	same := *done
	same.Attempt = 2
	if err := b.PublishResult(ctx, done); err != nil {
		t.Fatal(err)
	}
	if err := b.PublishResult(ctx, &same); err != nil {
		t.Fatal(err)
	}
	canceled := msgidResult(t, job, msg.StatusCanceled, 3)
	if err := b.PublishResult(ctx, canceled); err != nil {
		t.Fatal(err)
	}
	results := storedMsgs(t, js, streamResults)
	if len(results) != 2 {
		t.Fatalf("results stored %d", len(results))
	}
	want := []string{
		job.TransferID + ":" + string(msg.StatusDone),
		job.TransferID + ":" + string(msg.StatusCanceled),
	}
	for i, id := range want {
		if got := results[i].Header.Get(nats.MsgIdHdr); got != id {
			t.Fatalf("result %d Nats-Msg-Id %q", i, got)
		}
	}
}

func msgidResult(t *testing.T, job *msg.TransferJob, state msg.Status, attempt int64) *msg.TransferResult {
	t.Helper()
	result := &msg.TransferResult{
		TransferID:  job.TransferID,
		RequestID:   job.RequestID,
		Attempt:     attempt,
		AgentID:     "rta-agent-1",
		Delivery:    1,
		State:       state,
		SubmittedAt: job.CreatedAt,
		StartedAt:   job.CreatedAt.Add(time.Second),
		FinishedAt:  job.CreatedAt.Add(2 * time.Second),
		Bytes:       10,
		Metadata:    json.RawMessage(`{}`),
	}
	var sources []string
	if state == msg.StatusDone {
		result.SourceURLUsed = job.Sources[0].URL
		result.CopyModeUsed = msg.CopyPull
		sources = []string{job.Sources[0].URL}
	}
	out, err := msg.NewTransferResult(result, sources)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func storedMsgs(t *testing.T, js natsjs.JetStream, stream string) []*natsjs.RawStreamMsg {
	t.Helper()
	ctx := t.Context()
	st, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs == 0 {
		return nil
	}
	out := make([]*natsjs.RawStreamMsg, 0, info.State.Msgs)
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		stored, err := st.GetMsg(ctx, seq)
		if errors.Is(err, natsjs.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, stored)
	}
	return out
}
