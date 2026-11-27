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
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// jobDelivery is one lease. A superseded attempt fails with ErrLeaseLost
// so a late ack cannot settle the redelivery.
type jobDelivery struct {
	q        *Queue
	msg      *message
	n        uint64
	deadline time.Time
	done     bool
	lost     bool
}

func (d *jobDelivery) Job() *msg.TransferJob { return d.msg.job }

func (d *jobDelivery) NumDelivered() uint64 { return d.n }

func (d *jobDelivery) InProgress(ctx context.Context) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	d.q.mu.Lock()
	defer d.q.mu.Unlock()
	now := d.q.now()
	if d.q.expireLocked(now) {
		d.q.broadcastLocked()
	}
	if err := d.aliveLocked(now); err != nil {
		return err
	}
	// progressUpdate stores now. checkPending still expires at BackOff[rdc]
	// for this attempt (rdc = NumDelivered-1), not at a separate AckWait.
	d.deadline = now.Add(d.q.leaseFor(d.n))
	d.q.armLocked()
	return nil
}

func (d *jobDelivery) Ack(ctx context.Context) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	d.q.mu.Lock()
	defer d.q.mu.Unlock()
	now := d.q.now()
	if d.q.expireLocked(now) {
		d.q.broadcastLocked()
	}
	if err := d.aliveLocked(now); err != nil {
		return err
	}
	d.finishLocked()
	d.msg.acked = true
	d.q.armLocked()
	return nil
}

func (d *jobDelivery) Nak(ctx context.Context, delay time.Duration) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	if delay < 0 {
		return errors.New("queue: nak delay must not be negative")
	}
	d.q.mu.Lock()
	defer d.q.mu.Unlock()
	now := d.q.now()
	if d.q.expireLocked(now) {
		d.q.broadcastLocked()
	}
	if err := d.aliveLocked(now); err != nil {
		return err
	}
	d.finishLocked()
	if d.q.atCap(d.msg.deliveries) {
		d.msg.terminated = true
		d.q.armLocked()
		return nil
	}
	// Nak(0) is a plain -NAK: processNak queues it immediately.
	// A positive delay is timestamp = now-AckWait+delay, and checkPending
	// fires when the age reaches BackOff[rdc]. The wait is therefore
	// delay+BackOff[rdc]-AckWait, and AckWait is BackOff[0].
	wait := d.q.nakWait(delay, d.msg.deliveries)
	lane := d.msg.job.Lane
	if wait == 0 {
		// Plain -NAK. addToRedeliverQueue appends immediately.
		d.msg.readyAt = time.Time{}
		d.q.retries[lane] = append(d.q.retries[lane], d.msg)
	} else {
		// processNak takes a delayed sequence off rdq and returns.
		// checkPending appends it only after the delay elapses.
		d.msg.readyAt = now.Add(wait)
		d.q.waiting[lane] = append(d.q.waiting[lane], d.msg)
	}
	d.q.broadcastLocked()
	d.q.armLocked()
	return nil
}

func (d *jobDelivery) Term(ctx context.Context) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	d.q.mu.Lock()
	defer d.q.mu.Unlock()
	now := d.q.now()
	if d.q.expireLocked(now) {
		d.q.broadcastLocked()
	}
	if err := d.aliveLocked(now); err != nil {
		return err
	}
	d.finishLocked()
	d.msg.terminated = true
	d.q.armLocked()
	return nil
}

func (d *jobDelivery) aliveLocked(now time.Time) error {
	if d.q.closed {
		return queue.ErrClosed
	}
	if d.done {
		return queue.ErrSettled
	}
	if d.lost || d.msg.holder != d || !now.Before(d.deadline) {
		return queue.ErrLeaseLost
	}
	return nil
}

func (d *jobDelivery) finishLocked() {
	d.done = true
	if d.msg.holder == d {
		d.msg.holder = nil
	}
	delete(d.q.inflight, d.msg.id)
}

var (
	_ queue.Broker   = (*Queue)(nil)
	_ queue.Delivery = (*jobDelivery)(nil)
)
