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
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
	"github.com/dynamic-entropy/rta/internal/queue/queuetest"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestContract(t *testing.T) {
	queuetest.Run(t, newContractEnv)
}

// TestLaneAckWaitIsFirstBackoff records the nats-server 2.15 rewrite.
// Creating a lane consumer with AckWait 120s and a backoff list stores
// AckWait as the first backoff entry. A delivery that stops heartbeating
// is redelivered on that entry, not after the configured 120s.
func TestLaneAckWaitIsFirstBackoff(t *testing.T) {
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	backOff := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	provisionLayout(t, js, backOff, time.Hour)
	ctx := t.Context()
	cons, err := js.Consumer(ctx, streamJobs, "rta-normal")
	if err != nil {
		t.Fatal(err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.AckWait != backOff[0] {
		t.Fatalf("stored ack_wait %s, first backoff %s", info.Config.AckWait, backOff[0])
	}
	if info.Config.AckWait == 120*time.Second {
		t.Fatal("stored ack_wait kept the configured 120s")
	}

	b, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	if err := b.PublishJob(ctx, testJob(t, "job-ack-wait", msg.LaneNormal)); err != nil {
		t.Fatal(err)
	}
	got, err := b.Fetch(ctx, msg.LaneNormal, 1)
	if err != nil || len(got) != 1 || got[0].NumDelivered() != 1 {
		t.Fatalf("fetch %d err %v", len(got), err)
	}
	time.Sleep(backOff[0] - 200*time.Millisecond)
	none, cancel := context.WithCancel(ctx)
	blocked := make(chan error, 1)
	go func() {
		batch, ferr := b.Fetch(none, msg.LaneNormal, 1)
		if ferr == nil {
			blocked <- errors.New("redelivered before the backoff entry")
			return
		}
		if len(batch) != 0 {
			blocked <- errors.New("redelivered with an error")
			return
		}
		blocked <- ferr
	}()
	if err := b.waitBlocked(); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-blocked; !errors.Is(err, context.Canceled) {
		t.Fatalf("early fetch: %v", err)
	}
	time.Sleep(200*time.Millisecond + 50*time.Millisecond)
	again, err := b.Fetch(ctx, msg.LaneNormal, 1)
	if err != nil || len(again) != 1 || again[0].NumDelivered() != 2 {
		t.Fatalf("redelivery %d err %v", len(again), err)
	}
	if err := got[0].InProgress(ctx); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("heartbeat after redelivery deadline: %v", err)
	}
}

func TestReconnect(t *testing.T) {
	dir := t.TempDir()
	ns := startServerAt(t, dir, -1)
	port := ns.Addr().(*net.TCPAddr).Port
	cfg := contractConfig(t, ns)
	js, nc := testConn(t, cfg)
	backOff := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	provisionLayout(t, js, backOff, time.Hour)
	nc.Close()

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
	if err := b.PutCancel(ctx, testCancel(t, "job-reconnect")); err != nil {
		t.Fatal(err)
	}
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	ch, err := b.WatchCancels(watchCtx)
	if err != nil {
		t.Fatal(err)
	}
	ev := nextCancel(t, ch)
	if ev.Op != queue.CancelPut || ev.Key != "job-reconnect" {
		t.Fatalf("snapshot %+v", ev)
	}
	if done := nextCancel(t, ch); done.Op != queue.CancelSnapshotDone {
		t.Fatalf("snapshot done %+v", done)
	}

	ns.Shutdown()
	ns.WaitForShutdown()
	startServerAt(t, dir, port)
	// Runs before the server cleanup so Close still has a live server.
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	deadline := time.Now().Add(5 * time.Second)
	var cancelled bool
	for time.Now().Before(deadline) {
		cancelled, err = b.IsCancelled(ctx, "job-reconnect")
		if err == nil && cancelled {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil || !cancelled {
		t.Fatalf("after reconnect cancelled %v err %v", cancelled, err)
	}
	// The watch may be resubscribing for a moment after the connection
	// returns. A put once it is back has to show up on the same watch.
	var got queue.CancelEvent
	found := false
	for i := range 10 {
		id := fmt.Sprintf("job-reconnect-%d", i)
		if err := b.PutCancel(ctx, testCancel(t, id)); err != nil {
			t.Fatal(err)
		}
		timer := time.NewTimer(300 * time.Millisecond)
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("watch closed")
			}
			got = ev
			if got.Op == queue.CancelPut && got.Key == id {
				found = true
			}
		case <-timer.C:
		}
		timer.Stop()
		if found {
			break
		}
	}
	if !found {
		t.Fatalf("watch did not observe a put after reconnect, last %+v", got)
	}
}

func TestTokenRoundTrip(t *testing.T) {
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
	job := testJob(t, "job-token-remote", msg.LaneNormal)
	if err := b.PublishJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	got, err := b.Fetch(ctx, msg.LaneNormal, 1)
	if err != nil || len(got) != 1 {
		t.Fatal(err)
	}
	if err := got[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(cfg.NATS.Servers[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	sub, err := nc.Subscribe("rta.v1.token.atlas", func(m *nats.Msg) {
		if m.Subject != "rta.v1.token.atlas" {
			t.Errorf("subject %s", m.Subject)
		}
		reply, rerr := msg.NewTokenReply("remote-token", 1795770000)
		if rerr != nil {
			t.Errorf("reply: %v", rerr)
			return
		}
		raw, rerr := msg.Encode(reply)
		if rerr != nil {
			t.Errorf("encode: %v", rerr)
			return
		}
		if rerr := m.Respond(raw); rerr != nil {
			t.Errorf("respond: %v", rerr)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	req, err := msg.NewTokenRequest(&msg.TokenRequest{
		TransferID:      job.TransferID,
		RequestID:       "b4d2e8f0a1c2436590ab12cd34ef5678",
		RSEID:           "22222222-2222-4222-8222-222222222222",
		Role:            msg.RoleDestination,
		MinValidSeconds: 3900,
	})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := b.RequestToken(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if string(reply.Token) != "remote-token" || reply.Exp != 1795770000 {
		t.Fatalf("reply %+v", reply)
	}
}

func newContractEnv(t *testing.T) *queuetest.Env {
	t.Helper()
	backOff := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	const (
		maxDeliver = 5
		cancelTTL  = time.Second
	)
	ns := startServer(t)
	cfg := contractConfig(t, ns)
	js := testJS(t, cfg)
	provisionLayout(t, js, backOff, cancelTTL)
	b, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &queuetest.Env{
		Broker:      b,
		AckWait:     backOff[0],
		BackOff:     append([]time.Duration(nil), backOff...),
		MaxDeliver:  maxDeliver,
		CancelTTL:   cancelTTL,
		EarlyMargin: max(backOff[0]/4, 250*time.Millisecond),
		PublishJob:  b.PublishJob,
		PutCancel:   b.PutCancel,
		Advance: func(d time.Duration) {
			time.Sleep(d)
		},
		Results: func() []*msg.TransferResult {
			got, err := b.Results(t.Context())
			if err != nil {
				t.Errorf("results: %v", err)
				return nil
			}
			return got
		},
		SetTokenHandler: func(h func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error)) {
			b.SetTokenHandler(h)
		},
		WaitBlocked: b.waitBlocked,
		Close: func() {
			if err := b.Close(); err != nil {
				t.Errorf("close: %v", err)
			}
		},
	}
}

func provisionLayout(t *testing.T, js natsjs.JetStream, backOff []time.Duration, cancelTTL time.Duration) {
	t.Helper()
	ctx := t.Context()
	if _, err := js.CreateStream(ctx, natsjs.StreamConfig{
		Name:       streamJobs,
		Subjects:   jobsSubjects(),
		Retention:  natsjs.WorkQueuePolicy,
		Storage:    natsjs.FileStorage,
		Duplicates: 15 * time.Minute,
		MaxAge:     time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(ctx, natsjs.StreamConfig{
		Name:       streamResults,
		Subjects:   []string{"rta.v1.results.>"},
		Retention:  natsjs.LimitsPolicy,
		Storage:    natsjs.FileStorage,
		Duplicates: time.Hour,
		MaxAge:     2 * time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	for _, lane := range []string{config.LaneHigh, config.LaneNormal, config.LaneLow} {
		if _, err := js.CreateConsumer(ctx, streamJobs, natsjs.ConsumerConfig{
			Name:          "rta-" + lane,
			Durable:       "rta-" + lane,
			FilterSubject: "rta.v1.jobs." + lane + ".>",
			AckPolicy:     natsjs.AckExplicitPolicy,
			// Sent as 120s. nats-server 2.15 stores BackOff[0].
			AckWait:       120 * time.Second,
			BackOff:       backOff,
			MaxDeliver:    5,
			MaxAckPending: 1000,
			MaxWaiting:    pullMaxWaiting,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// LimitMarkerTTL makes a TTL expiry publish a purge marker, which
	// is what the watcher reports as CancelPurge. A bucket without it
	// drops the key and the watch stays quiet.
	if _, err := js.CreateKeyValue(ctx, natsjs.KeyValueConfig{
		Bucket:         bucketCancel,
		TTL:            cancelTTL,
		History:        1,
		Storage:        natsjs.FileStorage,
		LimitMarkerTTL: time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateKeyValue(ctx, natsjs.KeyValueConfig{
		Bucket:  bucketState,
		TTL:     time.Hour,
		History: 1,
		Storage: natsjs.FileStorage,
	}); err != nil {
		t.Fatal(err)
	}
}

func startServer(t *testing.T) *server.Server {
	t.Helper()
	return startServerAt(t, t.TempDir(), -1)
}

func startServerAt(t *testing.T, dir string, port int) *server.Server {
	t.Helper()
	opts := &server.Options{
		ServerName:         "rta-test",
		Host:               "127.0.0.1",
		Port:               port,
		NoLog:              true,
		NoSigs:             true,
		JetStream:          true,
		JetStreamMaxMemory: 32 * 1024 * 1024,
		JetStreamMaxStore:  64 * 1024 * 1024,
		StoreDir:           dir,
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	ns.Start()
	t.Cleanup(func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server not ready")
	}
	return ns
}

func contractConfig(t *testing.T, ns *server.Server) *config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{ns.ClientURL()}
	cfg.JetStream.Replicas = 1
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return &cfg
}

func testJS(t *testing.T, cfg *config.Config) natsjs.JetStream {
	t.Helper()
	js, _ := testConn(t, cfg)
	return js
}

func testConn(t *testing.T, cfg *config.Config) (natsjs.JetStream, *nats.Conn) {
	t.Helper()
	nc, err := nats.Connect(cfg.NATS.Servers[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := natsjs.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js, nc
}

func testJob(t *testing.T, id string, lane msg.Lane) *msg.TransferJob {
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
		ExpiresAt:  created.Add(12 * time.Hour),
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
		Metadata: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func testCancel(t *testing.T, id string) *msg.Cancel {
	t.Helper()
	cancel, err := msg.NewCancel(&msg.Cancel{
		TransferID: id,
		RequestID:  "b4d2e8f0a1c2436590ab12cd34ef5678",
		Reason:     "rule deleted",
		IssuedAt:   time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	return cancel
}

func nextCancel(t *testing.T, ch <-chan queue.CancelEvent) queue.CancelEvent {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("watch closed")
		}
		return ev
	case <-timer.C:
		t.Fatal("timed out waiting for a cancel event")
		return queue.CancelEvent{}
	}
}
