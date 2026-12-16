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

package memq

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

func TestPendingCountsReadyJobsOnly(t *testing.T) {
	q := New(Options{AckWait: time.Second})
	t.Cleanup(func() { _ = q.Close() })
	ctx := t.Context()
	publish := func(id string, lane msg.Lane) {
		t.Helper()
		job := pendingJob(t, id, lane)
		if err := q.PublishJob(ctx, job); err != nil {
			t.Fatal(err)
		}
	}
	publish("h1", msg.LaneHigh)
	publish("h2", msg.LaneHigh)
	publish("n1", msg.LaneNormal)
	publish("l1", msg.LaneLow)
	got, err := q.Pending(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got != (queue.LanePending{High: 2, Normal: 1, Low: 1}) {
		t.Fatalf("pending %+v", got)
	}
	batch, err := q.Fetch(ctx, msg.LaneHigh, 1)
	if err != nil || len(batch) != 1 {
		t.Fatalf("fetch %v %d", err, len(batch))
	}
	got, err = q.Pending(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.High != 1 || got.Normal != 1 || got.Low != 1 {
		t.Fatalf("after fetch %+v", got)
	}
	if err := batch[0].Nak(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	got, err = q.Pending(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.High != 1 {
		t.Fatalf("delayed nak counted as ready: %+v", got)
	}
	if _, err := q.Pending(nilContext()); err == nil {
		t.Fatal("nil context accepted")
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Pending(context.Background()); !errors.Is(err, queue.ErrClosed) {
		t.Fatalf("closed: %v", err)
	}
}

func nilContext() context.Context { return nil }

func pendingJob(t *testing.T, id string, lane msg.Lane) *msg.TransferJob {
	t.Helper()
	created := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	job, err := msg.NewTransferJob(&msg.TransferJob{
		TransferID: id,
		RequestID:  "b4d2e8f0a1c2436590ab12cd34ef5678",
		Attempt:    1,
		VO:         "atlas",
		Activity:   "Production Input",
		Priority:   3,
		Lane:       lane,
		CreatedAt:  created,
		ExpiresAt:  created.Add(time.Hour),
		Sources: []msg.Endpoint{{
			URL:   "davs://se1.example:443/atlas/file",
			RSE:   "SITE_A_DATADISK",
			RSEID: "11111111-1111-4111-8111-111111111111",
			Token: "src-token",
		}},
		Destination: msg.Endpoint{
			URL:   "davs://se2.example:443/atlas/file",
			RSE:   "SITE_B_DATADISK",
			RSEID: "22222222-2222-4222-8222-222222222222",
			Token: "dst-token",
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
		Metadata: []byte(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return job
}
