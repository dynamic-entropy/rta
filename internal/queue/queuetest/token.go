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

package queuetest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

func testRequestToken(t *testing.T, env *Env) {
	req := sampleTokenRequest(t, "job-token")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := env.Broker.RequestToken(ctx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled: %v", err)
	}

	if _, err := env.Broker.RequestToken(context.Background(), req); !errors.Is(err, queue.ErrNoResponders) {
		t.Fatalf("no responder: %v", err)
	}

	invalidCtx, cancelInvalid := context.WithTimeout(context.Background(), time.Second)
	defer cancelInvalid()
	if _, err := env.Broker.RequestToken(invalidCtx, &msg.TokenRequest{}); err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, queue.ErrNoResponders) {
		t.Fatalf("invalid request: %v", err)
	}

	started := make(chan struct{})
	env.SetTokenHandler(func(hctx context.Context, got *msg.TokenRequest) (*msg.TokenReply, error) {
		if got.TransferID != req.TransferID {
			t.Errorf("handler request %s", got.TransferID)
		}
		close(started)
		<-hctx.Done()
		return nil, hctx.Err()
	})

	waitCtx, cancelWait := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := env.Broker.RequestToken(waitCtx, req)
		errc <- err
	}()
	<-started
	cancelWait()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}

	env.SetTokenHandler(func(hctx context.Context, _ *msg.TokenRequest) (*msg.TokenReply, error) {
		<-hctx.Done()
		return nil, hctx.Err()
	})
	timeout, cancelTimeout := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelTimeout()
	if _, err := env.Broker.RequestToken(timeout, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}

	const replyBearer = "sample-reply"
	const exp int64 = 1795770000
	env.SetTokenHandler(func(hctx context.Context, got *msg.TokenRequest) (*msg.TokenReply, error) {
		if err := hctx.Err(); err != nil {
			return nil, err
		}
		if got.TransferID != req.TransferID || got.Role != msg.RoleDestination || got.MinValidSeconds != 3900 {
			t.Errorf("handler request %+v", got)
		}
		return msg.NewTokenReply(replyBearer, exp)
	})
	reply, err := env.Broker.RequestToken(context.Background(), req)
	if err != nil {
		t.Fatalf("reply: %v", err)
	}
	if string(reply.Token) != replyBearer || reply.Exp != exp || reply.Error != nil {
		t.Fatalf("reply token %q exp %d err %+v", string(reply.Token), reply.Exp, reply.Error)
	}

	env.SetTokenHandler(func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error) {
		return msg.NewTokenReplyError(msg.CodeRequestNotActive, "request is not active")
	})
	failed, err := env.Broker.RequestToken(context.Background(), req)
	if err != nil {
		t.Fatalf("error reply: %v", err)
	}
	if failed.Error == nil || failed.Error.Code != msg.CodeRequestNotActive || failed.Token != "" {
		t.Fatalf("error reply %+v", failed.Error)
	}
}
