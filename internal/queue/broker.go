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

	// ErrMalformed means a stored message was not a valid job. Fetch has
	// terminated it. The valid jobs of the same batch are returned
	// together with this error.
	ErrMalformed = errors.New("queue: malformed job terminated")

	// ErrNoResponders means a token request found nobody listening.
	// Core NATS returns this immediately when the responder queue group
	// has no member. It is not a context timeout.
	ErrNoResponders = errors.New("queue: no responders")
)

// LanePending is how many jobs are waiting to be fetched in each lane.
// It does not include deliveries a consumer already holds.
type LanePending struct {
	High   int
	Normal int
	Low    int
}

// Counts is the high, normal, and low backlog, in that order.
func (p LanePending) Counts() [3]int {
	return [3]int{p.High, p.Normal, p.Low}
}

// LaneStats is one consumer-info sample.
//
// Pending is jobs waiting to be fetched. AckPending is deliveries a
// consumer already holds. Both are per lane. The metrics poll reads
// this every queue_poll_interval. The scheduler keeps using Pending,
// which does not include AckPending.
type LaneStats struct {
	Pending    LanePending
	AckPending LanePending
}

// CancelOp is one step in a cancel watch.
type CancelOp int

const (
	// CancelPut is a new or replaced tombstone.
	CancelPut CancelOp = iota + 1
	// CancelDelete removes one tombstone.
	CancelDelete
	// CancelPurge removes a tombstone because its TTL elapsed or it was purged.
	CancelPurge
	// CancelResync means the watch was recreated after a disconnect or
	// a dropped consumer. Puts that arrived while it was down are not
	// replayed. The key is empty. Callers still holding work should
	// IsCancelled each in-flight id, because the bucket has the truth.
	CancelResync
	// CancelSnapshotDone marks the end of the initial replay.
	// It is sent after the latest value of every key that existed when
	// the watch started, and also when the bucket was empty.
	CancelSnapshotDone
)

// CancelEvent is one record from WatchCancels.
//
// Key, Value, and Revision describe a put, delete, or purge. Value is
// nil for delete and purge. A CancelSnapshotDone event has an empty key
// and a zero revision; it is the end-of-initial-data marker. Replay is
// the latest value of each key, not the history. Order across keys is
// not guaranteed. Order for a single key follows the bucket sequence.
type CancelEvent struct {
	Op       CancelOp
	Key      string
	Value    *msg.Cancel
	Revision uint64
}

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

	// InProgress is the heartbeat. It refreshes the lease to this
	// attempt's window, measured from now: BackOff[rdc] when BackOff
	// is set, otherwise AckWait. rdc is the redelivery count, one less
	// than NumDelivered. It does not jump to a longer AckWait.
	// nats-server v2.15.3 progressUpdate only stores a new timestamp;
	// checkPending still expires that entry at BackOff[rdc].
	InProgress(ctx context.Context) error

	// Ack records a confirmed acknowledgement. The job is not delivered
	// again. ErrLeaseLost means the lease already expired. ErrSettled
	// means this attempt was already finished.
	Ack(ctx context.Context) error

	// Nak returns the job for redelivery. A zero delay is a plain NAK:
	// the job is eligible immediately, ahead of work that has never been
	// delivered. A positive delay follows nats-server v2.15.3 processNak
	// and checkPending. processNak sets the pending timestamp to
	// now-AckWait+delay, and checkPending fires when the age reaches
	// BackOff[rdc]. With BackOff configured, checkConfig sets
	// AckWait = BackOff[0], so the wait is
	// delay+BackOff[rdc]-BackOff[0]. On the first delivery rdc is 0 and
	// the wait equals delay. On later deliveries a positive delay cannot
	// be shorter than BackOff[rdc]-BackOff[0]; Nak(0) is the only
	// immediate retry. This is the design's Release. Once the job has
	// been delivered MaxDeliver times, Nak terminates it.
	Nak(ctx context.Context, delay time.Duration) error

	// Term stops redelivery. The job will not be fetched again.
	Term(ctx context.Context) error
}

// BatchHeartbeater sends a heartbeat without waiting for the server.
// Confirm extends the local lease only after Flush has succeeded.
// A delivery that does not implement this is heartbeated with InProgress.
type BatchHeartbeater interface {
	Progress(ctx context.Context) error
	Confirm() error
}

// Flusher waits until writes already sent on the broker connection have
// reached the server. The supervisor flushes once per heartbeat tick.
type Flusher interface {
	Flush(ctx context.Context) error
}

// Broker is how an agent talks to the durable queue.
//
// Fetch is lane-aware: the caller chooses the priority lane, and the
// broker does not pull work from the others. Never-delivered jobs in a
// lane stay in publish order. A due retry is served before any of
// those. nats-server v2.15.3 getNextMsg drains the redelivery queue
// (rdq) before loading a new stream message. addToRedeliverQueue
// appends, and getNextToRedeliver pops the front, so the oldest due
// retry is next. checkPending sorts one expiry batch by sequence
// before appending it, which leaves anything already queued ahead of
// that batch.
//
// The lease on attempt n is BackOff[n-1] (clamped to the last entry)
// when BackOff is set, because checkPending expires a pending ack at
// BackOff[rdc] and rdc is n-1. checkConfig forces AckWait = BackOff[0]
// in that case; pedantic mode rejects a consumer where they differ.
// With no BackOff the lease is AckWait. ackWait adds about 1ms
// (ackWaitDelay) before the timer fires, so a lease is still live a
// hair before the boundary and can already be gone a few milliseconds
// after it. InProgress refreshes that same attempt window.
// A positive Nak waits delay+BackOff[rdc]-BackOff[0], which is just
// delay on the first attempt. Nak(0) is immediate on every attempt.
//
// PublishResult, WatchCancels, IsCancelled, and the state methods are the
// rest of the design's broker, plus compare-and-swap and token refresh.
type Broker interface {
	// Fetch returns up to limit jobs from lane. It blocks until one job is
	// ready, ctx ends, or the broker is closed. When a job is already
	// ready it returns immediately with as many as are ready, up to limit,
	// and does not wait to fill the batch.
	Fetch(ctx context.Context, lane msg.Lane, limit int) ([]Delivery, error)

	// Pending reports how many jobs are waiting to be fetched in each
	// lane. Deliveries already handed out are not included. The snapshot
	// can go stale the moment it returns: another consumer may take a job,
	// or a publish may land. Callers cache it and refresh on a timer
	// instead of asking again after every completion.
	Pending(ctx context.Context) (LanePending, error)

	// PublishResult validates result with msg.Encode and stores it. It
	// returns after the result is durable. Publishing the same transfer
	// id and state again, inside the duplicates window, succeeds and does
	// not create a second result.
	PublishResult(ctx context.Context, result *msg.TransferResult) error

	// WatchCancels replays the latest cancel for each key, then sends
	// CancelSnapshotDone, then delivers later puts, deletes, and purges.
	// The channel closes when ctx ends or the broker closes.
	WatchCancels(ctx context.Context) (<-chan CancelEvent, error)

	// IsCancelled reports whether a cancel tombstone exists for transferID.
	IsCancelled(ctx context.Context, transferID string) (bool, error)

	// GetState returns the transfer state and its revision.
	// A missing key returns ErrNotFound.
	GetState(ctx context.Context, transferID string) (State, uint64, error)

	// SetState stores state under transferID, replacing any value, and
	// returns the new revision. Revisions are the bucket sequence: each
	// successful write is strictly greater than the previous revision of
	// that bucket, and a second key can make the next number skip.
	SetState(ctx context.Context, transferID string, state State) (uint64, error)

	// CASState stores state when the current revision equals revision.
	// Revision 0 creates the key if it is absent and returns ErrConflict
	// if it exists. Any other revision for a missing key returns
	// ErrNotFound. A mismatched revision returns ErrConflict.
	// The returned revision is the one stored by this call.
	CASState(ctx context.Context, transferID string, state State, revision uint64) (uint64, error)

	// RequestToken sends a token request and waits for the reply.
	// The context bounds the wait when a responder is registered.
	// With nobody listening it returns ErrNoResponders immediately.
	// An already-canceled context returns ctx.Err() before that.
	// The request and the reply are validated with msg.Encode.
	RequestToken(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error)

	// Close releases the broker. It is safe to call more than once.
	// Watches end, and later calls return ErrClosed.
	Close() error
}
