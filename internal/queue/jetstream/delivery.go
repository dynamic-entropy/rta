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
	"context"
	"errors"
	"sync"
	"time"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// delivery is one pull of a job.
//
// The server keeps the stream sequence in its pending map across a
// redelivery, and a late ack of the old reply deletes that entry. Once
// the local lease has elapsed, Ack and InProgress therefore return
// ErrLeaseLost without writing to the server. progressUpdate would
// otherwise accept the heartbeat and move the timestamp, and processAck
// would settle whichever delivery is pending now.
type delivery struct {
	b        *Broker
	msg      natsjs.Msg
	job      *msg.TransferJob
	n        uint64
	sched    schedule
	deadline time.Time

	mu      sync.Mutex
	settled bool
}

func (d *delivery) Job() *msg.TransferJob { return d.job }

func (d *delivery) NumDelivered() uint64 { return d.n }

func (d *delivery) InProgress(ctx context.Context) error {
	if err := d.Progress(ctx); err != nil {
		return err
	}
	if err := d.b.flush(ctx); err != nil {
		return err
	}
	return d.Confirm()
}

// Progress sends a heartbeat without flushing. The local deadline stays
// where it was until Confirm runs after a successful flush. A failed
// flush therefore cannot extend a lease the server may not have seen.
func (d *delivery) Progress(ctx context.Context) error {
	if err := d.gate(ctx); err != nil {
		return err
	}
	if err := d.msg.InProgress(); err != nil {
		return d.settleErr(err)
	}
	return nil
}

// Confirm extends the local lease after the heartbeat flush succeeded.
// An attempt whose previous deadline already passed is not extended.
func (d *delivery) Confirm() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.settled {
		return queue.ErrSettled
	}
	if !time.Now().Before(d.deadline) {
		return queue.ErrLeaseLost
	}
	// The server stored the heartbeat. checkPending still expires at
	// this attempt's backoff entry, measured from that timestamp.
	d.deadline = time.Now().Add(d.sched.lease(d.n))
	return nil
}

func (d *delivery) Ack(ctx context.Context) error {
	if err := d.gate(ctx); err != nil {
		return err
	}
	if err := d.msg.DoubleAck(ctx); err != nil {
		return d.settleErr(err)
	}
	d.markSettled()
	return nil
}

func (d *delivery) Nak(ctx context.Context, delay time.Duration) error {
	if delay < 0 {
		return errors.New("queue: nak delay must not be negative")
	}
	if err := d.gate(ctx); err != nil {
		return err
	}
	var err error
	if delay == 0 {
		// A zero delay is a plain NAK. NakWithDelay(0) takes the
		// delayed path and waits for the pending timer.
		err = d.msg.Nak()
	} else {
		err = d.msg.NakWithDelay(delay)
	}
	if err != nil {
		return d.settleErr(err)
	}
	d.markSettled()
	return d.b.flush(ctx)
}

func (d *delivery) Term(ctx context.Context) error {
	if err := d.gate(ctx); err != nil {
		return err
	}
	if err := d.msg.Term(); err != nil {
		return d.settleErr(err)
	}
	d.markSettled()
	return d.b.flush(ctx)
}

func (d *delivery) gate(ctx context.Context) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	d.mu.Lock()
	settled := d.settled
	expired := !settled && !time.Now().Before(d.deadline)
	d.mu.Unlock()
	if settled {
		return queue.ErrSettled
	}
	if expired {
		// This attempt can no longer publish a result. Drop the VO if
		// no newer delivery has replaced it.
		d.b.releaseJob(d)
		return queue.ErrLeaseLost
	}
	if d.b.isClosed() {
		return queue.ErrClosed
	}
	return nil
}

func (d *delivery) markSettled() {
	d.mu.Lock()
	d.settled = true
	d.mu.Unlock()
	d.b.releaseJob(d)
}

func (d *delivery) settleErr(err error) error {
	if errors.Is(err, natsjs.ErrMsgAlreadyAckd) {
		d.markSettled()
		return queue.ErrSettled
	}
	return err
}
