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

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// Assignment is one leased job handed to an Executor.
//
// Job must not be modified. Delivery is the broker attempt, starting at 1.
// AgentID is the name the supervisor records on the result. OnSource, when
// set, is called with the RSE of the source attempt that is about to run.
// Nil skips the call. TPC uses it so link gauges follow a fallback.
type Assignment struct {
	Job      *msg.TransferJob
	Delivery uint64
	AgentID  string
	OnSource func(rse string)
}

// Executor runs one transfer.
//
// Execute returns a terminal result when the transfer finishes. It returns
// an error, and no result, when it does not. The supervisor publishes the
// result and only then acks the delivery. A cancelled context means the
// job was fenced or the drain deadline passed; Execute must return
// promptly. A result with a nil error is published unless the job was
// fenced, in which case it is discarded and the delivery is left for the
// broker to redeliver. TPC is the production executor. Sleep is the
// no-op stand-in tests use when no storage is involved.
type Executor interface {
	Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error)
}

// Sleep reports DONE after Wait without contacting storage.
//
// A zero Wait returns as soon as the context is still active. This is the
// no-op executor. A cancelled context returns ctx.Err() and no result.
// Now, when set, supplies the result timestamps. A nil Now uses time.Now.
type Sleep struct {
	Wait time.Duration
	Now  func() time.Time
}

// Execute implements Executor.
func (s Sleep) Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
	if a.Job == nil {
		return nil, errors.New("agent: job is nil")
	}
	if len(a.Job.Sources) == 0 {
		return nil, errors.New("agent: job has no source")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.Wait > 0 {
		timer := time.NewTimer(s.Wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.done(a)
}

func (s Sleep) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s Sleep) done(a Assignment) (*msg.TransferResult, error) {
	started := s.now().UTC()
	if started.Before(a.Job.CreatedAt) {
		started = a.Job.CreatedAt
	}
	meta := append(json.RawMessage(nil), a.Job.Metadata...)
	if len(meta) == 0 {
		meta = json.RawMessage(`{}`)
	}
	var delivery int64
	if a.Delivery <= uint64(math.MaxInt64) {
		delivery = int64(a.Delivery)
	}
	result, err := msg.NewTransferResult(&msg.TransferResult{
		TransferID:    a.Job.TransferID,
		RequestID:     a.Job.RequestID,
		Attempt:       a.Job.Attempt,
		AgentID:       a.AgentID,
		Delivery:      delivery,
		State:         msg.StatusDone,
		SourceURLUsed: a.Job.Sources[0].URL,
		CopyModeUsed:  a.Job.Options.CopyMode,
		SubmittedAt:   a.Job.CreatedAt,
		StartedAt:     started,
		FinishedAt:    started,
		Bytes:         a.Job.File.Size,
		Metadata:      meta,
	}, sourceURLs(a.Job))
	if err != nil {
		return nil, err
	}
	return result, nil
}
