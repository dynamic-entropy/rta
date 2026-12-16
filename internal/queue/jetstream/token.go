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

	"github.com/nats-io/nats.go"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// TokenHandler answers RequestToken in-process. The contract installs one
// so a canceled request cancels the handler's context. A nil handler
// sends the request on NATS, which is how the agent reaches Rucio.
type TokenHandler func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error)

// SetTokenHandler installs the in-process responder. A nil handler
// clears it, and RequestToken then uses core NATS.
func (b *Broker) SetTokenHandler(h TokenHandler) {
	b.mu.Lock()
	b.tokenHandler = h
	b.mu.Unlock()
}

// RequestToken implements queue.Broker. With a handler installed, the
// handler runs with the caller's context. Otherwise the request is a
// core NATS request on rta.v1.token.<vo>, using the VO remembered from
// the job. A request with no remembered VO uses rta.v1.token._ so a
// cluster with nobody listening still returns ErrNoResponders.
func (b *Broker) RequestToken(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	raw, err := msg.Encode(req)
	if err != nil {
		return nil, fmt.Errorf("queue: token request: %w", err)
	}
	parsed, err := msg.ParseTokenRequest(raw)
	if err != nil {
		return nil, fmt.Errorf("queue: token request: %w", err)
	}
	b.mu.Lock()
	handler := b.tokenHandler
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return nil, queue.ErrClosed
	}
	if handler != nil {
		reply, err := handler(ctx, parsed)
		return finishToken(ctx, reply, err)
	}
	return b.requestToken(ctx, parsed, raw)
}

func finishToken(ctx context.Context, reply *msg.TokenReply, err error) (*msg.TokenReply, error) {
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reply == nil {
		return nil, errors.New("queue: token reply is nil")
	}
	encoded, err := msg.Encode(reply)
	if err != nil {
		return nil, fmt.Errorf("queue: token reply: %w", err)
	}
	parsed, err := msg.ParseTokenReply(encoded)
	if err != nil {
		return nil, fmt.Errorf("queue: token reply: %w", err)
	}
	return parsed, nil
}

func (b *Broker) requestToken(ctx context.Context, req *msg.TokenRequest, raw []byte) (*msg.TokenReply, error) {
	vo, ok := b.lookupVO(req.TransferID)
	subject := "rta.v1.token._"
	if ok {
		subject = "rta.v1.token." + vo
	}
	received, err := b.nc.RequestWithContext(ctx, subject, raw)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, queue.ErrNoResponders
		}
		return nil, err
	}
	reply, err := msg.ParseTokenReply(received.Data)
	if err != nil {
		return nil, fmt.Errorf("queue: token reply: %w", err)
	}
	return reply, nil
}
