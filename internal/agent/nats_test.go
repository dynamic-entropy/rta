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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// These tests run the supervisor against an embedded nats-server. The
// broker here is only enough of JetStream to exercise fetch, heartbeat,
// ack, nak, and result publish. The JetStream broker itself is a separate
// change; the supervisor still depends on queue.Broker.

func TestNATSResultBeforeAck(t *testing.T) {
	js := startJS(t, 32*time.Second)
	h := startWall(t, js, wallConfig(t, time.Hour, 4), Sleep{})
	js.publish(t, testJob(t, "job-order", msg.LaneNormal))
	h.waitEvent(t, js, "ack:job-order")
	assertOrder(t, js.events(), "publish:job-order", "ack:job-order")
	if got := js.results(t); len(got) != 1 || got[0].TransferID != "job-order" || got[0].Delivery != 1 {
		t.Fatalf("results %+v", got)
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
}

func TestNATSLeaseLostFencesWithoutResult(t *testing.T) {
	js := startJS(t, 32*time.Second)
	js.failHB.Store(true)
	hold := newHold(false)
	cfg := wallConfig(t, time.Hour, 1)
	h := startWall(t, js, cfg, hold)
	js.publish(t, testJob(t, "job-lost", msg.LaneNormal))
	hold.waitStart(t)
	before := livenessCount(t, cfg.Agent.LivenessFile)
	// Heartbeats fail immediately. The fence is AckWait-30s, so two
	// one-second ticks are enough. The server lease is still held.
	hold.waitCancel(t)
	if livenessCount(t, cfg.Agent.LivenessFile) <= before {
		t.Fatal("liveness file was not updated")
	}
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if got := js.results(t); len(got) != 0 {
		t.Fatalf("fenced job published %+v", got)
	}
	for _, ev := range js.events() {
		if ev == "publish:job-lost" || ev == "ack:job-lost" || ev == "nak:job-lost" {
			t.Fatalf("settled a fenced job: %v", js.events())
		}
	}
	info := js.consumerInfo(t)
	if info.NumAckPending != 1 {
		t.Fatalf("ack pending %d, want the unacked delivery", info.NumAckPending)
	}
}

func TestNATSDrainFinishesInFlight(t *testing.T) {
	js := startJS(t, 32*time.Second)
	hold := newHold(true)
	h := startWall(t, js, wallConfig(t, 5*time.Second, 2), hold)
	js.publish(t, testJob(t, "job-drain", msg.LaneNormal))
	hold.waitStart(t)
	h.cancel()
	hold.release <- struct{}{}
	if err := h.wait(t); err != nil {
		t.Fatal(err)
	}
	assertOrder(t, js.events(), "publish:job-drain", "ack:job-drain")
	for _, ev := range js.events() {
		if ev == "nak:job-drain" {
			t.Fatalf("released a finished job: %v", js.events())
		}
	}
	if got := js.results(t); len(got) != 1 || got[0].State != msg.StatusDone {
		t.Fatalf("results %+v", got)
	}
	info := js.consumerInfo(t)
	if info.NumAckPending != 0 {
		t.Fatalf("ack pending %d", info.NumAckPending)
	}
}

func TestNATSHandoffOnDeadline(t *testing.T) {
	js := startJS(t, 32*time.Second)
	hold := newHold(false)
	h := startWall(t, js, wallConfig(t, 2*time.Second, 1), hold)
	js.publish(t, testJob(t, "job-hand", msg.LaneNormal))
	js.publish(t, testJob(t, "job-queued", msg.LaneNormal))
	if hold.waitStart(t) != "job-hand" {
		t.Fatal("fetched a second job with one slot")
	}
	select {
	case id := <-hold.started:
		t.Fatalf("started %s while the slot was full", id)
	case <-time.After(200 * time.Millisecond):
	}
	h.cancel()
	hold.waitCancel(t)
	if err := h.wait(t); err != nil {
		t.Fatal(err)
	}
	if got := js.results(t); len(got) != 0 {
		t.Fatalf("results %+v", got)
	}
	if !js.hasEvent("nak:job-hand") {
		t.Fatalf("events %v", js.events())
	}
	first := js.fetch(t, msg.LaneNormal)
	second := js.fetch(t, msg.LaneNormal)
	if first.Job().TransferID != "job-hand" || first.NumDelivered() != 2 {
		t.Fatalf("handoff %s #%d", first.Job().TransferID, first.NumDelivered())
	}
	if second.Job().TransferID != "job-queued" || second.NumDelivered() != 1 {
		t.Fatalf("queued %s #%d", second.Job().TransferID, second.NumDelivered())
	}
	_ = first.Ack(context.Background())
	_ = second.Ack(context.Background())
}

func TestNATSHandoffSecondReplicaClaims(t *testing.T) {
	// Drain cancels Run. abandon must still expire rta_state, or the
	// next replica treats the redelivery as a live owner until AckWait.
	js := startJS(t, 32*time.Second)
	hold := newHold(false)
	cfg := wallConfig(t, 2*time.Second, 1)
	cfg.Agent.ID = "rta-drain"
	first := startWall(t, js, cfg, hold)
	js.publish(t, testJob(t, "job-hand", msg.LaneNormal))
	if hold.waitStart(t) != "job-hand" {
		t.Fatal("first replica did not start the job")
	}
	first.cancel()
	hold.waitCancel(t)
	if err := first.wait(t); err != nil {
		t.Fatal(err)
	}
	st, _, err := js.GetState(context.Background(), "job-hand")
	if err != nil {
		t.Fatal(err)
	}
	if leaseFresh(st.UpdatedAt, time.Now(), 32*time.Second) {
		t.Fatalf("lease still fresh after drain: %+v", st)
	}
	next := newHold(true)
	cfg2 := wallConfig(t, time.Minute, 1)
	cfg2.Agent.ID = "rta-next"
	// jsBroker.Pending can report NumPending 0 after a NAK even when
	// Fetch still returns the redelivery. Pin the lane so the second
	// replica pulls instead of waiting on that snapshot.
	sup, err := New(*cfg2, js, next, WithLane(msg.LaneNormal))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	second := &wallRun{cancel: cancel, errCh: make(chan error, 1)}
	go func() { second.errCh <- sup.Run(ctx) }()
	t.Cleanup(func() {
		if err := second.stop(t); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	started := make(chan string, 1)
	go func() { started <- next.waitStart(t) }()
	select {
	case id := <-started:
		if id != "job-hand" {
			t.Fatalf("second replica started %s", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second replica did not start the handed-off job")
	}
	next.release <- struct{}{}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if got := js.results(t); len(got) == 1 && got[0].TransferID == "job-hand" && got[0].AgentID == "rta-next" {
			if err := second.stop(t); err != nil {
				t.Fatal(err)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("second replica did not finish the handoff: %+v", js.results(t))
}

func TestNATSHeartbeatHoldsServerLease(t *testing.T) {
	// The server lease is 2s. The job runs for 4s. A missed heartbeat
	// would redeliver it; InProgress every second keeps the one delivery.
	js := startJS(t, 2*time.Second)
	var runs atomic.Int32
	exec := executorFunc(func(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
		runs.Add(1)
		return (Sleep{Wait: 4 * time.Second}).Execute(ctx, a)
	})
	h := startWall(t, js, wallConfig(t, time.Hour, 2), exec)
	js.publish(t, testJob(t, "job-hold", msg.LaneNormal))
	h.waitEvent(t, js, "ack:job-hold")
	if err := h.stop(t); err != nil {
		t.Fatal(err)
	}
	if runs.Load() != 1 {
		t.Fatalf("executor ran %d times", runs.Load())
	}
	info := js.consumerInfo(t)
	if info.NumAckPending != 0 || info.NumRedelivered != 0 {
		t.Fatalf("pending %d redelivered %d", info.NumAckPending, info.NumRedelivered)
	}
	if got := js.results(t); len(got) != 1 || got[0].Delivery != 1 {
		t.Fatalf("results %+v", got)
	}
}

type executorFunc func(context.Context, Assignment) (*msg.TransferResult, error)

func (f executorFunc) Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
	return f(ctx, a)
}

func wallConfig(t *testing.T, drain time.Duration, maxActive int) *config.Config {
	t.Helper()
	cfg := testConfig(t)
	cfg.Agent.HeartbeatInterval = config.Duration(time.Second)
	cfg.Agent.DrainTimeout = config.Duration(drain)
	cfg.Agent.MaxActive = maxActive
	// AckWait must clear the 30s fence margin. One-second heartbeats fit.
	cfg.JetStream.Consumer.AckWait = config.Duration(32 * time.Second)
	return cfg
}

type wallRun struct {
	cancel context.CancelFunc
	errCh  chan error
	once   sync.Once
	err    error
}

func startWall(t *testing.T, js *jsBroker, cfg *config.Config, exec Executor) *wallRun {
	t.Helper()
	sup, err := New(*cfg, js, exec)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &wallRun{cancel: cancel, errCh: make(chan error, 1)}
	go func() { h.errCh <- sup.Run(ctx) }()
	t.Cleanup(func() {
		if err := h.stop(t); err != nil {
			t.Errorf("stop: %v", err)
		}
		js.shutdown()
	})
	return h
}

func (h *wallRun) wait(t *testing.T) error {
	t.Helper()
	h.once.Do(func() {
		select {
		case h.err = <-h.errCh:
		case <-time.After(20 * time.Second):
			h.err = errors.New("agent test: supervisor did not return")
		}
	})
	if h.err != nil && h.err.Error() == "agent test: supervisor did not return" {
		t.Fatal(h.err)
	}
	return h.err
}

func (h *wallRun) stop(t *testing.T) error {
	t.Helper()
	h.cancel()
	return h.wait(t)
}

func (h *wallRun) waitEvent(t *testing.T, b *jsBroker, want string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if b.hasEvent(want) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("event %s missing, events %v", want, b.events())
}

type jsBroker struct {
	ns       *server.Server
	nc       *nats.Conn
	js       jetstream.JetStream
	cons     jetstream.Consumer
	resultsS jetstream.Stream
	lane     msg.Lane
	failHB   atomic.Bool
	mu       sync.Mutex
	order    []string
	once     sync.Once
	states   map[string]*jsState
	stateRev uint64
}

type jsState struct {
	raw []byte
	rev uint64
}

func startJS(t *testing.T, ackWait time.Duration) *jsBroker {
	t.Helper()
	opts := &server.Options{
		JetStream: true,
		StoreDir:  t.TempDir(),
		Host:      "127.0.0.1",
		Port:      -1,
		NoLog:     true,
		NoSigs:    true,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		ns.Shutdown()
		t.Fatal("nats server did not start")
	}
	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		ns.Shutdown()
		t.Fatalf("connect: %v", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatalf("jetstream: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:      "RTA_JOBS",
		Subjects:  []string{"rta.v1.jobs.>"},
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.MemoryStorage,
	}); err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatalf("jobs stream: %v", err)
	}
	results, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     "RTA_RESULTS",
		Subjects: []string{"rta.v1.results.>"},
		Storage:  jetstream.MemoryStorage,
	})
	if err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatalf("results stream: %v", err)
	}
	cons, err := js.CreateOrUpdateConsumer(ctx, "RTA_JOBS", jetstream.ConsumerConfig{
		Durable:       "rta-normal",
		FilterSubject: "rta.v1.jobs.normal.>",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    5,
		MaxAckPending: 64,
		MemoryStorage: true,
	})
	if err != nil {
		nc.Close()
		ns.Shutdown()
		t.Fatalf("consumer: %v", err)
	}
	return &jsBroker{
		ns: ns, nc: nc, js: js, cons: cons, resultsS: results, lane: msg.LaneNormal,
		states: make(map[string]*jsState),
	}
}

func (b *jsBroker) shutdown() {
	b.once.Do(func() {
		if b.nc != nil {
			b.nc.Close()
		}
		if b.ns != nil {
			b.ns.Shutdown()
			b.ns.WaitForShutdown()
		}
	})
}

func (b *jsBroker) publish(t *testing.T, job *msg.TransferJob) {
	t.Helper()
	raw, err := msg.Encode(job)
	if err != nil {
		t.Fatal(err)
	}
	subject := "rta.v1.jobs." + string(job.Lane) + "." + job.VO + "." + job.Destination.RSE
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := b.js.Publish(ctx, subject, raw, jetstream.WithMsgID(job.TransferID)); err != nil {
		t.Fatalf("publish %s: %v", job.TransferID, err)
	}
}

func (b *jsBroker) results(t *testing.T) []*msg.TransferResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := b.resultsS.Info(ctx)
	if err != nil {
		t.Fatalf("results info: %v", err)
	}
	if info.State.Msgs == 0 {
		return nil
	}
	var out []*msg.TransferResult
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		raw, err := b.resultsS.GetMsg(ctx, seq)
		if err != nil {
			t.Fatalf("get result %d: %v", seq, err)
		}
		parsed, err := msg.ParseTransferResult(raw.Data)
		if err != nil {
			t.Fatalf("parse result: %v", err)
		}
		out = append(out, parsed)
	}
	return out
}

func (b *jsBroker) consumerInfo(t *testing.T) *jetstream.ConsumerInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	info, err := b.cons.Info(ctx)
	if err != nil {
		t.Fatalf("consumer info: %v", err)
	}
	return info
}

func (b *jsBroker) fetch(t *testing.T, lane msg.Lane) queue.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := b.Fetch(ctx, lane, 1)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("fetch: %d jobs", len(got))
	}
	return got[0]
}

func (b *jsBroker) events() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.order...)
}

func (b *jsBroker) hasEvent(ev string) bool {
	return slices.Contains(b.events(), ev)
}

func (b *jsBroker) record(ev string) {
	b.mu.Lock()
	b.order = append(b.order, ev)
	b.mu.Unlock()
}

func (b *jsBroker) Pending(ctx context.Context) (queue.LanePending, error) {
	if err := ctx.Err(); err != nil {
		return queue.LanePending{}, err
	}
	info, err := b.cons.Info(ctx)
	if err != nil {
		return queue.LanePending{}, err
	}
	n := min(info.NumPending, uint64(math.MaxInt))
	var out queue.LanePending
	switch b.lane {
	case msg.LaneHigh:
		out.High = int(n)
	case msg.LaneLow:
		out.Low = int(n)
	default:
		out.Normal = int(n)
	}
	return out, nil
}

func (b *jsBroker) Fetch(ctx context.Context, lane msg.Lane, limit int) ([]queue.Delivery, error) {
	if lane != b.lane {
		return nil, queue.ErrBadLane
	}
	if limit < 1 {
		return nil, errors.New("agent test: fetch limit must be positive")
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := b.cons.Fetch(limit, jetstream.FetchMaxWait(200*time.Millisecond))
		if err != nil {
			if isFetchTimeout(err) {
				continue
			}
			return nil, err
		}
		var out []queue.Delivery
		for m := range batch.Messages() {
			job, perr := msg.ParseTransferJob(m.Data())
			if perr != nil {
				_ = m.Term()
				return nil, perr
			}
			meta, merr := m.Metadata()
			if merr != nil {
				return nil, merr
			}
			out = append(out, &jsDel{msg: m, job: job, n: meta.NumDelivered, b: b})
		}
		if len(out) > 0 {
			return out, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if berr := batch.Error(); berr != nil && !isFetchTimeout(berr) {
			return nil, berr
		}
	}
}

func (b *jsBroker) PublishResult(ctx context.Context, result *msg.TransferResult) error {
	id := ""
	if result != nil {
		id = result.TransferID
	}
	b.record("publish:" + id)
	raw, err := msg.Encode(result)
	if err != nil {
		return err
	}
	_, err = b.js.Publish(ctx, "rta.v1.results.atlas", raw, jetstream.WithMsgID(id+":"+string(result.State)))
	return err
}

func (b *jsBroker) WatchCancels(context.Context) (<-chan queue.CancelEvent, error) {
	return nil, errors.New("agent test: cancels are not used")
}

func (b *jsBroker) IsCancelled(context.Context, string) (bool, error) { return false, nil }

func (b *jsBroker) GetState(ctx context.Context, id string) (queue.State, uint64, error) {
	if err := ctx.Err(); err != nil {
		return queue.State{}, 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.states[id]
	if entry == nil {
		return queue.State{}, 0, queue.ErrNotFound
	}
	var st queue.State
	if err := json.Unmarshal(entry.raw, &st); err != nil {
		return queue.State{}, 0, err
	}
	return st, entry.rev, nil
}

func (b *jsBroker) SetState(ctx context.Context, id string, st queue.State) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := st.Validate(id); err != nil {
		return 0, err
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.stateRev++
	b.states[id] = &jsState{raw: raw, rev: b.stateRev}
	return b.stateRev, nil
}

func (b *jsBroker) CASState(ctx context.Context, id string, st queue.State, rev uint64) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := st.Validate(id); err != nil {
		return 0, err
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := b.states[id]
	if rev == 0 {
		if entry != nil {
			return 0, queue.ErrConflict
		}
		b.stateRev++
		b.states[id] = &jsState{raw: raw, rev: b.stateRev}
		return b.stateRev, nil
	}
	if entry == nil {
		return 0, queue.ErrNotFound
	}
	if entry.rev != rev {
		return 0, queue.ErrConflict
	}
	b.stateRev++
	entry.raw = raw
	entry.rev = b.stateRev
	return entry.rev, nil
}

func (b *jsBroker) RequestToken(context.Context, *msg.TokenRequest) (*msg.TokenReply, error) {
	return nil, errors.New("agent test: tokens are not used")
}

func (b *jsBroker) Close() error {
	b.shutdown()
	return nil
}

func isFetchTimeout(err error) bool {
	return errors.Is(err, jetstream.ErrNoMessages) ||
		errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, context.DeadlineExceeded)
}

type jsDel struct {
	msg     jetstream.Msg
	job     *msg.TransferJob
	n       uint64
	b       *jsBroker
	settled atomic.Bool
}

func (d *jsDel) Job() *msg.TransferJob { return d.job }

func (d *jsDel) NumDelivered() uint64 { return d.n }

func (d *jsDel) InProgress(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.settled.Load() {
		return queue.ErrSettled
	}
	if d.b.failHB.Load() {
		return errors.New("agent test: heartbeat failed")
	}
	return d.msg.InProgress()
}

func (d *jsDel) Ack(ctx context.Context) error {
	d.b.record("ack:" + d.job.TransferID)
	if err := d.msg.DoubleAck(ctx); err != nil {
		return err
	}
	d.settled.Store(true)
	return nil
}

func (d *jsDel) Nak(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.b.record("nak:" + d.job.TransferID)
	var err error
	if delay <= 0 {
		err = d.msg.Nak()
	} else {
		err = d.msg.NakWithDelay(delay)
	}
	if err != nil {
		return err
	}
	d.settled.Store(true)
	return d.b.nc.FlushTimeout(2 * time.Second)
}

func (d *jsDel) Term(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return d.msg.Term()
}

var (
	_ queue.Broker   = (*jsBroker)(nil)
	_ queue.Delivery = (*jsDel)(nil)
)
