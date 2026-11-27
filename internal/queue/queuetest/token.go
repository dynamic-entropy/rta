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
)

func testRequestToken(t *testing.T, env *Env) {
	req := sampleTokenRequest(t, "job-token")

	timeout, cancelTimeout := context.WithTimeout(context.Background(), emptyTimeout)
	defer cancelTimeout()
	if _, err := env.Broker.RequestToken(timeout, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v, want deadline exceeded", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := env.Broker.RequestToken(ctx, req)
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v, want canceled", err)
		}
	case <-timer.C:
		t.Fatal("RequestToken did not return on cancel")
	}

	invalidCtx, cancelInvalid := context.WithTimeout(context.Background(), time.Second)
	defer cancelInvalid()
	if _, err := env.Broker.RequestToken(invalidCtx, &msg.TokenRequest{}); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("invalid request: %v", err)
	}

	const replyBearer = "sample-reply"
	const exp int64 = 1795770000
	env.SetTokenHandler(func(ctx context.Context, got *msg.TokenRequest) (*msg.TokenReply, error) {
		if err := ctx.Err(); err != nil {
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
