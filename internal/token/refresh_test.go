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

package token

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
	"github.com/dynamic-entropy/rta/internal/queue/memq"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// testNow is the frozen clock for expiry checks. Context timeouts use
// the process clock, or the synctest clock when a test runs in a bubble.
var testNow = time.Unix(1_700_000_000, 0)

const (
	testVO  = "atlas"
	testRSE = "22222222-2222-4222-8222-222222222222"
	testReq = "11111111-1111-4111-8111-111111111111"
)

func TestEnsureSharesOneRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const jobs = 100
		margin := 300 * time.Second
		estimated := 600 * time.Second
		freshExp := testNow.Add(2 * time.Hour)
		fresh := markedJWT(t, freshExp, "leak-shared")
		var calls atomic.Int32
		var minValid atomic.Int64
		hold := make(chan struct{})
		released := false
		release := func() {
			if !released {
				released = true
				close(hold)
			}
		}
		defer release()

		q := memq.New(memq.Options{})
		defer func() { _ = q.Close() }()
		q.SetTokenHandler(func(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
			calls.Add(1)
			minValid.Store(req.MinValidSeconds)
			if req.RSEID != testRSE || req.Role != msg.RoleSource || req.RequestID != testReq {
				t.Errorf("request rse %s role %s request %s", req.RSEID, req.Role, req.RequestID)
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-hold:
			}
			return msg.NewTokenReply(fresh, freshExp.Unix())
		})
		client := newTestClient(t, q, margin, 5*time.Second, 2, nil)
		short := markedJWT(t, testNow.Add(30*time.Second), "leak-near")

		var wg sync.WaitGroup
		var mu sync.Mutex
		var failures []error
		tokens := make([]msg.Secret, 0, jobs)
		wg.Add(jobs)
		for i := range jobs {
			sub := testSubject("job-"+strconv.Itoa(i), msg.RoleSource)
			go func() {
				defer wg.Done()
				got, err := client.EnsurePickup(context.Background(), sub, msg.Secret(short), estimated)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failures = append(failures, err)
					return
				}
				tokens = append(tokens, got)
			}()
		}
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatalf("in-flight refreshes %d, want 1", calls.Load())
		}
		release()
		wg.Wait()
		if len(failures) != 0 || len(tokens) != jobs {
			t.Fatalf("failures %d tokens %d, first %v", len(failures), len(tokens), firstErr(failures))
		}
		if calls.Load() != 1 {
			t.Fatalf("refreshes %d, want 1", calls.Load())
		}
		if minValid.Load() != int64((estimated+margin)/time.Second) {
			t.Fatalf("min_valid_s %d", minValid.Load())
		}
		for _, tok := range tokens {
			if string(tok) != fresh {
				t.Fatalf("token %q, want the shared refresh", string(tok))
			}
		}

		// A later job on the same RSE reuses the cached token.
		_, err := client.EnsurePickup(context.Background(), testSubject("job-later", msg.RoleSource), msg.Secret(short), estimated)
		if err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 {
			t.Fatalf("cache miss, refreshes %d", calls.Load())
		}
	})
}

func TestEnsureTimeout(t *testing.T) {
	t.Parallel()
	const retries = 2
	var calls atomic.Int32
	q := newTestQueue(t, func(ctx context.Context, _ *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	client := newTestClient(t, q, 300*time.Second, 20*time.Millisecond, retries, nil)
	_, err := client.EnsurePickup(context.Background(), testSubject("job-timeout", msg.RoleSource), msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-timeout")), time.Minute)
	requireExpired(t, err, msg.PhasePreparation)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("timeout returned as a context error")
	}
	if calls.Load() != retries+1 {
		t.Fatalf("attempts %d, want %d", calls.Load(), retries+1)
	}
}

func TestEnsureNoResponders(t *testing.T) {
	t.Parallel()
	q := memq.New(memq.Options{})
	t.Cleanup(func() { _ = q.Close() })
	client := newTestClient(t, q, 300*time.Second, time.Second, 2, nil)
	_, err := client.EnsurePickup(context.Background(), testSubject("job-none", msg.RoleDestination), msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-none")), time.Minute)
	requireExpired(t, err, msg.PhasePreparation)
	if errors.Is(err, queue.ErrNoResponders) {
		t.Fatal("missing responder returned as a broker error")
	}
}

func TestEnsureRefreshedTokenTooShort(t *testing.T) {
	t.Parallel()
	margin := 300 * time.Second
	var calls atomic.Int32
	var minValid atomic.Int64
	shortExp := testNow.Add(10 * time.Second)
	q := newTestQueue(t, func(_ context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		minValid.Store(req.MinValidSeconds)
		return msg.NewTokenReply(markedJWT(t, shortExp, "leak-still-short"), shortExp.Unix())
	})
	client := newTestClient(t, q, margin, time.Second, 2, nil)
	sub := testSubject("job-short", msg.RoleDestination)
	_, err := client.EnsureFinal(context.Background(), sub, msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-before")))
	requireExpired(t, err, msg.PhaseFinalization)
	if calls.Load() != 1 {
		t.Fatalf("attempts %d, want 1", calls.Load())
	}
	if minValid.Load() != int64(margin/time.Second) {
		t.Fatalf("min_valid_s %d, want %d", minValid.Load(), margin/time.Second)
	}
	// The short reply is not cached, so the next job asks again.
	sub.TransferID = "job-short-2"
	_, err = client.EnsureFinal(context.Background(), sub, msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-before-2")))
	requireExpired(t, err, msg.PhaseFinalization)
	if calls.Load() != 2 {
		t.Fatalf("attempts %d, want 2", calls.Load())
	}
}

func TestEnsureLogsOmitTokens(t *testing.T) {
	t.Parallel()
	freshExp := testNow.Add(2 * time.Hour)
	fresh := markedJWT(t, freshExp, "leak-fresh")
	old := markedJWT(t, testNow.Add(time.Second), "leak-old")
	const leakReply = "leak-reply"
	const leakTransport = "leak-transport"
	var step atomic.Int32
	q := newTestQueue(t, func(_ context.Context, _ *msg.TokenRequest) (*msg.TokenReply, error) {
		switch step.Add(1) {
		case 1:
			return msg.NewTokenReply(fresh, freshExp.Unix())
		case 2:
			return msg.NewTokenReplyError(msg.CodeRequestNotActive, leakReply)
		default:
			return nil, errors.New(leakTransport)
		}
	})
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	client := newTestClient(t, q, 300*time.Second, time.Second, 0, log)

	if _, err := client.EnsurePickup(context.Background(), testSubject("job-log", msg.RoleSource), msg.Secret(old), time.Minute); err != nil {
		t.Fatal(err)
	}
	rejected := testSubject("job-log-err", msg.RoleSource)
	rejected.RSEID = "33333333-3333-4333-8333-333333333333"
	_, err := client.EnsurePickup(context.Background(), rejected, msg.Secret(old), time.Minute)
	requireExpired(t, err, msg.PhasePreparation)
	failed := rejected
	failed.RSEID = "44444444-4444-4444-8444-444444444444"
	failed.TransferID = "job-log-transport"
	_, err = client.EnsureFinal(context.Background(), failed, msg.Secret(old))
	requireExpired(t, err, msg.PhaseFinalization)

	out := buf.String()
	if out == "" || !bytes.Contains(buf.Bytes(), []byte("token refreshed")) {
		t.Fatalf("expected a refresh log, got %q", out)
	}
	for _, secret := range []string{fresh, old, leakReply, leakTransport, "leak-fresh", "leak-old"} {
		if bytes.Contains(buf.Bytes(), []byte(secret)) {
			t.Fatalf("log contains %q\n%s", secret, out)
		}
	}
}

func TestEnsureResponderError(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	q := newTestQueue(t, func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		return msg.NewTokenReplyError(msg.CodeRequestNotActive, "request is not active")
	})
	client := newTestClient(t, q, 300*time.Second, time.Second, 2, nil)
	_, err := client.EnsurePickup(context.Background(), testSubject("job-rejected", msg.RoleSource), msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-rejected")), time.Minute)
	requireExpired(t, err, msg.PhasePreparation)
	if calls.Load() != 1 {
		t.Fatalf("attempts %d, want 1", calls.Load())
	}
}

func TestEnsureSkipsFreshAndOpaque(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	q := newTestQueue(t, func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		return nil, errors.New("refresh should not run")
	})
	client := newTestClient(t, q, 300*time.Second, time.Second, 2, nil)
	need := time.Minute + 300*time.Second
	fresh := markedJWT(t, testNow.Add(need), "leak-enough")
	got, err := client.EnsurePickup(context.Background(), testSubject("job-fresh", msg.RoleSource), msg.Secret(fresh), time.Minute)
	if err != nil || string(got) != fresh {
		t.Fatalf("got %q err %v", got, err)
	}
	opaque := msg.Secret("opaque-macaroon-token")
	got, err = client.EnsureFinal(context.Background(), testSubject("job-opaque", msg.RoleDestination), opaque)
	if err != nil || got != opaque {
		t.Fatalf("opaque %q err %v", got, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("refreshes %d, want 0", calls.Load())
	}
}

func TestEnsureFinalUsesMargin(t *testing.T) {
	t.Parallel()
	margin := 300 * time.Second
	estimated := 10 * time.Hour
	// Longer than the margin, shorter than the pickup need.
	held := markedJWT(t, testNow.Add(margin+time.Minute), "leak-held")
	var calls atomic.Int32
	freshExp := testNow.Add(estimated + margin + time.Hour)
	q := newTestQueue(t, func(_ context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		if req.MinValidSeconds != int64((estimated+margin)/time.Second) {
			t.Errorf("min_valid_s %d", req.MinValidSeconds)
		}
		return msg.NewTokenReply(markedJWT(t, freshExp, "leak-final-refresh"), freshExp.Unix())
	})
	client := newTestClient(t, q, margin, time.Second, 2, nil)
	sub := testSubject("job-final", msg.RoleSource)
	got, err := client.EnsureFinal(context.Background(), sub, msg.Secret(held))
	if err != nil || string(got) != held || calls.Load() != 0 {
		t.Fatalf("final got %q err %v calls %d", got, err, calls.Load())
	}
	got, err = client.EnsurePickup(context.Background(), sub, msg.Secret(held), estimated)
	if err != nil || calls.Load() != 1 || string(got) == held {
		t.Fatalf("pickup got %q err %v calls %d", got, err, calls.Load())
	}
}

func TestEnsureRetriesThenSucceeds(t *testing.T) {
	t.Parallel()
	const retries = 2
	var calls atomic.Int32
	freshExp := testNow.Add(2 * time.Hour)
	fresh := markedJWT(t, freshExp, "leak-retry")
	q := newTestQueue(t, func(ctx context.Context, _ *msg.TokenRequest) (*msg.TokenReply, error) {
		n := calls.Add(1)
		if n <= retries {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return msg.NewTokenReply(fresh, freshExp.Unix())
	})
	client := newTestClient(t, q, 300*time.Second, 20*time.Millisecond, retries, nil)
	got, err := client.EnsurePickup(context.Background(), testSubject("job-retry", msg.RoleSource), msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-retry-old")), time.Minute)
	if err != nil || string(got) != fresh {
		t.Fatalf("got %q err %v", got, err)
	}
	if calls.Load() != retries+1 {
		t.Fatalf("attempts %d, want %d", calls.Load(), retries+1)
	}
}

func TestEnsureCallerCancel(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	q := newTestQueue(t, func(ctx context.Context, _ *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		once.Do(func() { close(started) })
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return nil, errors.New("released")
		}
	})
	client := newTestClient(t, q, 300*time.Second, time.Second, 2, nil)
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := client.EnsurePickup(ctx, testSubject("job-cancel", msg.RoleSource), msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-cancel")), time.Minute)
		errc <- err
	}()
	<-started
	cancel()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
		if _, ok := errors.AsType[*ExpiredError](err); ok {
			t.Fatal("cancel reported as TOKEN_EXPIRED")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not return")
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("refresh did not finish after cancel, attempts %d", calls.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}

	done, cancelDone := context.WithCancel(context.Background())
	cancelDone()
	if _, err := client.EnsurePickup(done, testSubject("job-done", msg.RoleSource), msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-done")), time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled: %v", err)
	}
}

func TestEnsureSeparateKeys(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	freshExp := testNow.Add(2 * time.Hour)
	fresh := markedJWT(t, freshExp, "leak-key")
	q := newTestQueue(t, func(_ context.Context, _ *msg.TokenRequest) (*msg.TokenReply, error) {
		calls.Add(1)
		return msg.NewTokenReply(fresh, freshExp.Unix())
	})
	client := newTestClient(t, q, 300*time.Second, time.Second, 2, nil)
	short := msg.Secret(markedJWT(t, testNow.Add(time.Second), "leak-key-old"))
	source := testSubject("job-src", msg.RoleSource)
	if _, err := client.EnsurePickup(context.Background(), source, short, time.Minute); err != nil {
		t.Fatal(err)
	}
	again := source
	again.TransferID = "job-src-2"
	if _, err := client.EnsurePickup(context.Background(), again, short, time.Minute); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("same key refreshes %d", calls.Load())
	}
	dest := source
	dest.Role = msg.RoleDestination
	dest.TransferID = "job-dst"
	if _, err := client.EnsurePickup(context.Background(), dest, short, time.Minute); err != nil {
		t.Fatal(err)
	}
	otherVO := source
	otherVO.VO = "cms"
	otherVO.TransferID = "job-cms"
	if _, err := client.EnsurePickup(context.Background(), otherVO, short, time.Minute); err != nil {
		t.Fatal(err)
	}
	otherRSE := source
	otherRSE.RSEID = "55555555-5555-4555-8555-555555555555"
	otherRSE.TransferID = "job-rse"
	if _, err := client.EnsurePickup(context.Background(), otherRSE, short, time.Minute); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 4 {
		t.Fatalf("refreshes %d, want 4", calls.Load())
	}
}

func TestNewRejectsBadSettings(t *testing.T) {
	t.Parallel()
	q := memq.New(memq.Options{})
	t.Cleanup(func() { _ = q.Close() })
	if _, err := New(nil, Settings{Timeout: time.Second}); err == nil {
		t.Fatal("nil broker accepted")
	}
	if _, err := New(q, Settings{}); err == nil {
		t.Fatal("zero timeout accepted")
	}
	if _, err := New(q, Settings{Timeout: time.Second, Retries: -1}); err == nil {
		t.Fatal("negative retries accepted")
	}
	if _, err := New(q, Settings{Timeout: time.Second, Margin: -time.Second}); err == nil {
		t.Fatal("negative margin accepted")
	}
}

func newTestClient(t *testing.T, broker Requester, margin, timeout time.Duration, retries int, log *slog.Logger) *Client {
	t.Helper()
	client, err := New(broker, Settings{
		Margin:  margin,
		Timeout: timeout,
		Retries: retries,
		Now:     func() time.Time { return testNow },
		Log:     log,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// newTestQueue is the Go stand-in for the Rucio token responder.
// The real responder is RAH-24. Requests still pass through memq,
// which checks them with msg.Encode.
func newTestQueue(t *testing.T, fn memq.TokenHandler) *memq.Queue {
	t.Helper()
	q := memq.New(memq.Options{})
	t.Cleanup(func() { _ = q.Close() })
	q.SetTokenHandler(fn)
	return q
}

func testSubject(transferID string, role msg.Role) Subject {
	return Subject{
		VO:         testVO,
		TransferID: transferID,
		RequestID:  testReq,
		RSEID:      testRSE,
		Role:       role,
	}
}

func requireExpired(t *testing.T, err error, phase msg.Phase) {
	t.Helper()
	expired, ok := errors.AsType[*ExpiredError](err)
	if !ok {
		t.Fatalf("got %v, want TOKEN_EXPIRED", err)
	}
	got := expired.Classification()
	if got.ErrorClass() != "TOKEN_EXPIRED" || got.Error == nil || !got.Error.Recoverable || got.Error.Scope != msg.ScopeTransfer || got.Error.Phase != phase {
		t.Fatalf("classification %+v", got.Error)
	}
	if got.Error.Message != "TRANSFER [TOKEN_EXPIRED] token was too short" || got.Error.HTTPStatus != 0 {
		t.Fatalf("message %q status %d", got.Error.Message, got.Error.HTTPStatus)
	}
}

func markedJWT(t *testing.T, exp time.Time, marker string) string {
	t.Helper()
	return jwt(t, `{"exp":`+strconv.FormatInt(exp.Unix(), 10)+`}`) + marker
}

func firstErr(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	return errs[0]
}
