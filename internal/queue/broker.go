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

package queue

import (
	"context"
	"errors"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

var (
	// ErrClosed is returned when the broker has been closed.
	ErrClosed = errors.New("queue: closed")

	// ErrConflict is a compare-and-swap that lost because the revision
	// did not match, or a create that found the key already present.
	ErrConflict = errors.New("queue: state revision conflict")

	// ErrNotFound is a missing transfer state, or a compare-and-swap
	// against a key that is not there.
	ErrNotFound = errors.New("queue: state not found")

	// ErrLeaseLost means the delivery's lease expired or the job was
	// handed to another consumer. A late ack must not settle that
	// newer delivery.
	ErrLeaseLost = errors.New("queue: lease lost")

	// ErrSettled means this delivery was already ack'd, nak'd, or terminated.
	ErrSettled = errors.New("queue: delivery settled")

	// ErrBadLane means the lane is not high, normal, or low.
	ErrBadLane = errors.New("queue: unknown lane")
)

// Delivery is one attempt to run a job.
//
// The broker hands a job to one consumer at a time and keeps a lease on
// it. The consumer acks, naks, heartbeats, or terminates that attempt.
// Operations take a context and return only after the broker has recorded
// the outcome. Ack is the design's confirmed double-ack.
type Delivery interface {
	// Job returns the transfer. Callers must not modify it.
	Job() *msg.TransferJob

	// NumDelivered reports how many times the broker has handed the job
	// out, including this attempt. The first delivery is 1.
	NumDelivered() uint64

	// InProgress extends the lease by one AckWait measured from now.
	// It is the heartbeat. It does not add to whatever time is left.
	InProgress(ctx context.Context) error

	// Ack records a confirmed acknowledgement. The job is not delivered
	// again. ErrLeaseLost means the lease already expired. ErrSettled
	// means this attempt was already finished.
	Ack(ctx context.Context) error

	// Nak returns the job to its lane after delay. A zero delay makes it
	// eligible immediately. This is the design's Release and JetStream's
	// NakWithDelay. Once the job has been delivered MaxDeliver times, Nak
	// terminates it instead of queueing it again.
	Nak(ctx context.Context, delay time.Duration) error

	// Term stops redelivery. The job will not be fetched again.
	Term(ctx context.Context) error
}

// Broker is how an agent talks to the durable queue.
//
// Fetch is lane-aware: the caller chooses the priority lane, and the
// broker does not pull work from the others. Within a lane, jobs stay in
// publish order, which is the order a JetStream work queue preserves.
// PublishResult, WatchCancels, IsCancelled, and the state methods are the
// rest of the design's broker, plus compare-and-swap and token refresh.
type Broker interface {
	// Fetch returns up to limit jobs from lane. It blocks until one job is
	// ready, ctx ends, or the broker is closed. When a job is already
	// ready it returns immediately with as many as are ready, up to limit,
	// and does not wait to fill the batch.
	Fetch(ctx context.Context, lane msg.Lane, limit int) ([]Delivery, error)

	// PublishResult validates result with msg.Encode and stores it. It
	// returns after the result is durable. Publishing the same transfer
	// id and state again, inside the duplicates window, succeeds and does
	// not create a second result.
	PublishResult(ctx context.Context, result *msg.TransferResult) error

	// WatchCancels replays cancels stored before the call, then delivers
	// each later put. The channel closes when ctx ends or the broker closes.
	WatchCancels(ctx context.Context) (<-chan msg.Cancel, error)

	// IsCancelled reports whether a cancel tombstone exists for transferID.
	IsCancelled(ctx context.Context, transferID string) (bool, error)

	// GetState returns the transfer state and its revision.
	// A missing key returns ErrNotFound.
	GetState(ctx context.Context, transferID string) (State, uint64, error)

	// SetState stores state under transferID, replacing any value, and
	// returns the new revision. The first write is revision 1.
	SetState(ctx context.Context, transferID string, state State) (uint64, error)

	// CASState stores state when the current revision equals revision.
	// Revision 0 creates the key if it is absent and returns ErrConflict
	// if it exists. Any other revision for a missing key returns
	// ErrNotFound. A mismatched revision returns ErrConflict.
	// The returned revision is the one stored by this call.
	CASState(ctx context.Context, transferID string, state State, revision uint64) (uint64, error)

	// RequestToken sends a token request and waits for the reply.
	// The context bounds the wait. The request and the reply are
	// validated with msg.Encode.
	RequestToken(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error)

	// Close releases the broker. It is safe to call more than once.
	// Watches end, and later calls return ErrClosed.
	Close() error
}
