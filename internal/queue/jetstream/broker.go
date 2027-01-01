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
	"fmt"
	"math"
	"runtime"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// publishPendingFloor is the smallest async PubAck window. A completion
// burst larger than this used to stall PublishMsgAsync after 200ms
// (nats.go defaultAsyncStallWait) and return ErrTooManyStalledMsgs.
const publishPendingFloor = 2048

// publishPendingCap bounds the ack map if max_active is set very high.
const publishPendingCap = 65536

// publishPending sizes WithPublishAsyncMaxPending for this process.
// nats.go stalls a PublishMsgAsync caller while the pending map is full
// and returns ErrTooManyStalledMsgs if no slot frees within the stall
// wait. The window follows max_active so one completion per active
// transfer can be in flight, with a floor above the old fixed 256.
func publishPending(maxActive int) int {
	n := max(maxActive, publishPendingFloor)
	return min(n, publishPendingCap)
}

// Broker implements queue.Broker.
var _ queue.Broker = (*Broker)(nil)

// Broker is the JetStream queue.Broker.
//
// The layout must already exist. rta admin init creates it. Lease
// windows come from the lane consumer as the server stored it.
// nats-server 2.15 sets AckWait to BackOff[0]. The default schedule
// is 2m, 5m, 10m, so the stored lease is the configured 120s.
// checkPending expires a delivery at BackOff[rdc], and a heartbeat
// refreshes that attempt's entry.
type Broker struct {
	nc       *nats.Conn
	js       natsjs.JetStream
	lanes    map[msg.Lane]*laneConn
	cancelKV natsjs.KeyValue
	stateKV  natsjs.KeyValue

	mu           sync.Mutex
	closed       bool
	waiters      int
	jobs         map[string]string
	latest       map[string]*delivery
	tokenHandler TokenHandler
	watches      []context.CancelFunc
	kicks        []chan struct{}

	done chan struct{}
	wg   sync.WaitGroup
}

type laneConn struct {
	consumer natsjs.Consumer
	sched    schedule
}

// schedule is the lease the server will enforce for one lane.
type schedule struct {
	ackWait time.Duration
	backOff []time.Duration
}

// lease is BackOff[delivered-1], clamped to the last entry. With no
// backoff it is AckWait. delivered is the metadata count, starting at 1.
func (s schedule) lease(delivered uint64) time.Duration {
	if len(s.backOff) == 0 {
		return s.ackWait
	}
	idx := 0
	var n uint64 = 1
	for n < delivered && idx < len(s.backOff)-1 {
		n++
		idx++
	}
	return s.backOff[idx]
}

// Open connects to cfg and binds the lane consumers and KV buckets.
// It does not create them. The connection reconnects after a drop.
func Open(ctx context.Context, cfg *config.Config) (*Broker, error) {
	if cfg == nil {
		return nil, errors.New("config is nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	nc, err := dial(ctx, cfg, "rta", true)
	if err != nil {
		return nil, err
	}
	js, err := natsjs.New(nc, natsjs.WithPublishAsyncMaxPending(publishPending(cfg.Agent.MaxActive)))
	if err != nil {
		nc.Close()
		return nil, err
	}
	b := &Broker{
		nc:     nc,
		js:     js,
		lanes:  make(map[msg.Lane]*laneConn, 3),
		jobs:   make(map[string]string),
		latest: make(map[string]*delivery),
		done:   make(chan struct{}),
	}
	nc.SetReconnectHandler(func(*nats.Conn) {
		b.noteReconnect()
	})
	if err := b.bind(ctx); err != nil {
		nc.Close()
		return nil, err
	}
	return b, nil
}

func (b *Broker) noteReconnect() {
	b.mu.Lock()
	kicks := append([]chan struct{}(nil), b.kicks...)
	b.mu.Unlock()
	for _, kick := range kicks {
		select {
		case kick <- struct{}{}:
		default:
		}
	}
}

func (b *Broker) bind(ctx context.Context) error {
	for _, lane := range []msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow} {
		name := "rta-" + string(lane)
		cons, err := b.js.Consumer(ctx, streamJobs, name)
		if err != nil {
			return fmt.Errorf("consumer %s: %w", name, err)
		}
		info, err := cons.Info(ctx)
		if err != nil {
			return fmt.Errorf("consumer %s: %w", name, err)
		}
		b.lanes[lane] = &laneConn{
			consumer: cons,
			sched: schedule{
				ackWait: info.Config.AckWait,
				backOff: append([]time.Duration(nil), info.Config.BackOff...),
			},
		}
	}
	cancelKV, err := b.js.KeyValue(ctx, bucketCancel)
	if err != nil {
		return fmt.Errorf("bucket %s: %w", bucketCancel, err)
	}
	stateKV, err := b.js.KeyValue(ctx, bucketState)
	if err != nil {
		return fmt.Errorf("bucket %s: %w", bucketState, err)
	}
	b.cancelKV = cancelKV
	b.stateKV = stateKV
	return nil
}

// Close releases the connection. Watches end, and later calls return
// ErrClosed. Close is safe to call more than once.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	stops := b.watches
	b.watches = nil
	b.mu.Unlock()
	close(b.done)
	for _, stop := range stops {
		stop()
	}
	b.wg.Wait()
	b.nc.Close()
	return nil
}

func (b *Broker) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// Fetch implements queue.Broker. A ready job is returned without waiting
// to fill limit. With nothing ready, Fetch waits until one is, ctx ends,
// or the broker is closed.
func (b *Broker) Fetch(ctx context.Context, lane msg.Lane, limit int) ([]queue.Delivery, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	if !validLane(lane) {
		return nil, queue.ErrBadLane
	}
	if limit < 1 {
		return nil, errors.New("queue: fetch limit must be positive")
	}
	if b.isClosed() {
		return nil, queue.ErrClosed
	}
	ln := b.lanes[lane]
	ready, err := b.pull(ctx, ln.consumer, limit, false)
	if err != nil {
		return nil, err
	}
	if len(ready) > 0 {
		return b.deliveries(lane, ready)
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, queue.ErrClosed
	}
	b.waiters++
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.waiters--
		b.mu.Unlock()
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	one, err := b.pull(ctx, ln.consumer, 1, true)
	if err != nil || len(one) == 0 {
		if b.isClosed() {
			return nil, queue.ErrClosed
		}
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, errors.New("queue: fetch returned no messages")
	}
	if limit == 1 {
		return b.deliveries(lane, one)
	}
	more, err := b.pull(ctx, ln.consumer, limit-1, false)
	if err != nil {
		return b.deliveries(lane, one)
	}
	return b.deliveries(lane, append(one, more...))
}

// Pending implements queue.Broker. Each lane is one ConsumerInfo, which
// is NumPending on that durable consumer. The agent caches the result;
// this method itself does not.
func (b *Broker) Pending(ctx context.Context) (queue.LanePending, error) {
	st, err := b.Stats(ctx)
	if err != nil {
		return queue.LanePending{}, err
	}
	return st.Pending, nil
}

// Stats reads NumPending and NumAckPending for each lane consumer.
func (b *Broker) Stats(ctx context.Context) (queue.LaneStats, error) {
	if err := ctxOK(ctx); err != nil {
		return queue.LaneStats{}, err
	}
	if b.isClosed() {
		return queue.LaneStats{}, queue.ErrClosed
	}
	var out queue.LaneStats
	for _, lane := range []msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow} {
		ln := b.lanes[lane]
		if ln == nil || ln.consumer == nil {
			return queue.LaneStats{}, fmt.Errorf("queue: pending %s: %w", lane, queue.ErrBadLane)
		}
		info, err := ln.consumer.Info(ctx)
		if err != nil {
			return queue.LaneStats{}, fmt.Errorf("queue: pending %s: %w", lane, err)
		}
		pending := int(min(info.NumPending, uint64(math.MaxInt)))
		ack := max(info.NumAckPending, 0)
		switch lane {
		case msg.LaneHigh:
			out.Pending.High = pending
			out.AckPending.High = ack
		case msg.LaneNormal:
			out.Pending.Normal = pending
			out.AckPending.Normal = ack
		default:
			out.Pending.Low = pending
			out.AckPending.Low = ack
		}
	}
	return out, nil
}

func (b *Broker) pull(ctx context.Context, cons natsjs.Consumer, n int, wait bool) ([]natsjs.Msg, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if b.isClosed() {
			return nil, queue.ErrClosed
		}
		var (
			batch natsjs.MessageBatch
			err   error
		)
		if wait {
			batch, err = cons.Fetch(n, natsjs.FetchContext(ctx))
		} else {
			batch, err = cons.FetchNoWait(n)
		}
		if err != nil {
			if b.isClosed() {
				return nil, queue.ErrClosed
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if temporary(err) && b.pause(ctx, 50*time.Millisecond) {
				continue
			}
			if b.isClosed() {
				return nil, queue.ErrClosed
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
		msgs, err := collect(batch)
		if len(msgs) > 0 {
			return msgs, nil
		}
		if err == nil || ctx.Err() != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, nil
		}
		if b.isClosed() {
			return nil, queue.ErrClosed
		}
		if temporary(err) && b.pause(ctx, 50*time.Millisecond) {
			continue
		}
		return nil, err
	}
}

func collect(batch natsjs.MessageBatch) ([]natsjs.Msg, error) {
	var out []natsjs.Msg
	for m := range batch.Messages() {
		if m != nil {
			out = append(out, m)
		}
	}
	err := batch.Error()
	if err == nil || errors.Is(err, natsjs.ErrNoMessages) || errors.Is(err, nats.ErrTimeout) {
		return out, nil
	}
	return out, err
}

// deliveries wraps a pulled batch. A message that does not decode is
// terminated, because a redelivery cannot fix it, and the jobs pulled
// with it are still returned. The error joins one ErrMalformed for each
// terminated message, so both results can be non-empty.
func (b *Broker) deliveries(lane msg.Lane, msgs []natsjs.Msg) ([]queue.Delivery, error) {
	out := make([]queue.Delivery, 0, len(msgs))
	var errs []error
	for _, m := range msgs {
		d, err := b.newDelivery(lane, m)
		if err != nil {
			id := m.Headers().Get(nats.MsgIdHdr)
			errs = append(errs, fmt.Errorf("%w: id %q subject %q: %w", queue.ErrMalformed, id, m.Subject(), err))
			if terr := m.TermWithReason("malformed job"); terr != nil {
				errs = append(errs, fmt.Errorf("queue: terminate: %w", terr))
			}
			continue
		}
		out = append(out, d)
	}
	return out, errors.Join(errs...)
}

func (b *Broker) newDelivery(lane msg.Lane, m natsjs.Msg) (*delivery, error) {
	meta, err := m.Metadata()
	if err != nil {
		return nil, err
	}
	job, err := msg.ParseTransferJob(m.Data())
	if err != nil {
		return nil, err
	}
	b.remember(job)
	ln := b.lanes[lane]
	d := &delivery{
		b:        b,
		msg:      m,
		job:      job,
		n:        meta.NumDelivered,
		sched:    ln.sched,
		deadline: time.Now().Add(ln.sched.lease(meta.NumDelivered)),
	}
	b.mu.Lock()
	b.latest[job.TransferID] = d
	b.mu.Unlock()
	return d, nil
}

func (b *Broker) remember(job *msg.TransferJob) {
	if job == nil || job.VO == "" {
		return
	}
	b.mu.Lock()
	b.jobs[job.TransferID] = job.VO
	b.mu.Unlock()
}

// releaseJob drops the VO recorded for this delivery once the delivery
// is no longer the latest attempt. A redelivery replaces latest, so a
// late settlement of the old attempt does not delete the new one.
// PublishResult and token refresh look the VO up while the delivery is
// still held, which is before Ack.
func (b *Broker) releaseJob(d *delivery) {
	if d == nil || d.job == nil {
		return
	}
	id := d.job.TransferID
	b.mu.Lock()
	if b.latest[id] == d {
		delete(b.latest, id)
		delete(b.jobs, id)
	}
	b.mu.Unlock()
}

// jobCount is the number of transfer ids whose VO is still recorded.
func (b *Broker) jobCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.jobs)
}

func (b *Broker) lookupVO(transferID string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	vo, ok := b.jobs[transferID]
	return vo, ok && vo != ""
}

func (b *Broker) pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-b.done:
		return false
	case <-timer.C:
		return true
	}
}

// Flush waits until messages already written on this connection have
// reached the server. Heartbeats sent with Progress are confirmed only
// after Flush succeeds.
func (b *Broker) Flush(ctx context.Context) error {
	return b.flush(ctx)
}

func (b *Broker) flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.isClosed() {
		return queue.ErrClosed
	}
	// FlushWithContext rejects a context that has no deadline, and the
	// contract acks with context.Background.
	if _, ok := ctx.Deadline(); !ok {
		flushCtx, cancel := context.WithTimeout(ctx, connectTimeout)
		defer cancel()
		return b.nc.FlushWithContext(flushCtx)
	}
	return b.nc.FlushWithContext(ctx)
}

// waitBlocked reports once a Fetch has found its lane empty and is waiting.
// The contract uses it so a cancel is not observed before that check.
func (b *Broker) waitBlocked() error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		b.mu.Lock()
		n := b.waiters
		b.mu.Unlock()
		if n > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return errors.New("queue: fetch did not block")
		}
		runtime.Gosched()
	}
}

func temporary(err error) bool {
	return errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrConnectionClosed) ||
		errors.Is(err, nats.ErrConnectionDraining) ||
		errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, natsjs.ErrNoStreamResponse) ||
		errors.Is(err, natsjs.ErrServerShutdown) ||
		errors.Is(err, natsjs.ErrConnectionClosed)
}

func validLane(lane msg.Lane) bool {
	switch lane {
	case msg.LaneHigh, msg.LaneNormal, msg.LaneLow:
		return true
	default:
		return false
	}
}

func ctxOK(ctx context.Context) error {
	if ctx == nil {
		return errors.New("queue: nil context")
	}
	return ctx.Err()
}
