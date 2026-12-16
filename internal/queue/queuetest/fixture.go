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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

const (
	sourceURL   = "davs://se1.example:443/atlas/file"
	destURL     = "davs://se2.example:443/atlas/file"
	sourceToken = "src-token"
	destToken   = "dst-token"
	requestID   = "b4d2e8f0a1c2436590ab12cd34ef5678"

	fetchTimeout = 5 * time.Second

	// leaseSlack is wider than nats-server ackWaitDelay (1ms), added by
	// ackWait before the pending timer fires. A lease is still live at
	// deadline-leaseSlack and can be gone by deadline+leaseSlack.
	leaseSlack = 5 * time.Millisecond
)

var (
	createdAt = time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	issuedAt  = time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC)
)

func sampleJob(t *testing.T, id string, lane msg.Lane, priority int64) *msg.TransferJob {
	t.Helper()
	job, err := msg.NewTransferJob(&msg.TransferJob{
		TransferID: id,
		RequestID:  requestID,
		Attempt:    1,
		VO:         "atlas",
		Activity:   "Production Input",
		Priority:   priority,
		Lane:       lane,
		CreatedAt:  createdAt,
		ExpiresAt:  createdAt.Add(12 * time.Hour),
		Sources: []msg.Endpoint{{
			URL:   sourceURL,
			RSE:   "SITE_A_DATADISK",
			RSEID: "11111111-1111-4111-8111-111111111111",
			Token: sourceToken,
		}},
		Destination: msg.Endpoint{
			URL:   destURL,
			RSE:   "SITE_B_DATADISK",
			RSEID: "22222222-2222-4222-8222-222222222222",
			Token: destToken,
		},
		File: msg.File{
			Scope:     "mc23",
			Name:      "file.root",
			Size:      10,
			Checksums: map[string]string{"adler32": "0a1b2c3d"},
		},
		Options: msg.Options{
			ChecksumMode:     msg.ChecksumBoth,
			ChecksumAlgo:     "adler32",
			Overwrite:        true,
			CreateParent:     true,
			CleanupOnFailure: true,
			CopyMode:         msg.CopyPull,
			Streams:          1,
			IPPreference:     msg.PreferAny,
		},
		Metadata: json.RawMessage(`{"q":"a<b&c"}`),
	})
	if err != nil {
		t.Fatalf("job %s: %v", id, err)
	}
	return job
}

func sampleResult(t *testing.T, id string) *msg.TransferResult {
	t.Helper()
	result, err := msg.NewTransferResult(&msg.TransferResult{
		TransferID:    id,
		RequestID:     requestID,
		Attempt:       1,
		AgentID:       "rta-agent-1",
		Delivery:      1,
		State:         msg.StatusDone,
		SourceURLUsed: sourceURL,
		CopyModeUsed:  msg.CopyPull,
		SubmittedAt:   createdAt,
		StartedAt:     createdAt.Add(time.Second),
		FinishedAt:    createdAt.Add(2 * time.Second),
		Bytes:         10,
		Metadata:      json.RawMessage(`{}`),
	}, []string{sourceURL})
	if err != nil {
		t.Fatalf("result %s: %v", id, err)
	}
	return result
}

func sampleCancel(t *testing.T, id, reason string) *msg.Cancel {
	t.Helper()
	cancel, err := msg.NewCancel(&msg.Cancel{
		TransferID: id,
		RequestID:  requestID,
		Reason:     reason,
		IssuedAt:   issuedAt,
	})
	if err != nil {
		t.Fatalf("cancel %s: %v", id, err)
	}
	return cancel
}

func sampleTokenRequest(t *testing.T, id string) *msg.TokenRequest {
	t.Helper()
	req, err := msg.NewTokenRequest(&msg.TokenRequest{
		TransferID:      id,
		RequestID:       requestID,
		RSEID:           "22222222-2222-4222-8222-222222222222",
		Role:            msg.RoleDestination,
		MinValidSeconds: 3900,
	})
	if err != nil {
		t.Fatalf("token request %s: %v", id, err)
	}
	return req
}

func sampleState(agent string) queue.State {
	return queue.State{
		AgentID:   agent,
		Lane:      msg.LaneNormal,
		State:     "copying",
		Attempt:   1,
		UpdatedAt: createdAt,
	}
}

func publish(t *testing.T, env *Env, job *msg.TransferJob) {
	t.Helper()
	if err := env.PublishJob(context.Background(), job); err != nil {
		t.Fatalf("publish %s: %v", job.TransferID, err)
	}
}

func fetchN(t *testing.T, b queue.Broker, lane msg.Lane, n int) []queue.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
	defer cancel()
	got, err := b.Fetch(ctx, lane, n)
	if err != nil {
		t.Fatalf("fetch %s: %v", lane, err)
	}
	if len(got) == 0 {
		t.Fatalf("fetch %s: no jobs", lane)
	}
	return got
}

func fetchOne(t *testing.T, b queue.Broker, lane msg.Lane) queue.Delivery {
	t.Helper()
	got := fetchN(t, b, lane, 1)
	if len(got) != 1 {
		t.Fatalf("fetch %s: got %d, want 1", lane, len(got))
	}
	return got[0]
}

func fetchNone(t *testing.T, env *Env, lane msg.Lane) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		n   int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		got, err := env.Broker.Fetch(ctx, lane, 1)
		ch <- result{len(got), err}
	}()
	if err := env.WaitBlocked(); err != nil {
		t.Fatalf("fetch %s: %v", lane, err)
	}
	cancel()
	got := <-ch
	if got.n != 0 || !errors.Is(got.err, context.Canceled) {
		t.Fatalf("fetch %s: %d jobs, err %v, want cancel with none", lane, got.n, got.err)
	}
}

func ack(t *testing.T, d queue.Delivery) {
	t.Helper()
	if err := d.Ack(context.Background()); err != nil {
		t.Fatalf("ack %s: %v", d.Job().TransferID, err)
	}
}
