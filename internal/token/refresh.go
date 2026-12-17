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
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc/classify"
)

// Requester is the token call on queue.Broker.
// Both broker implementations satisfy it.
type Requester interface {
	RequestToken(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error)
}

// Subject names the transfer and the RSE end that needs a token.
//
// Refreshed tokens are cached and coalesced by VO, RSEID, and Role.
// TransferID and RequestID are the Rucio request the responder checks.
// Concurrent callers for one cache key send one of those requests.
type Subject struct {
	VO         string
	TransferID string
	RequestID  string
	RSEID      string
	Role       msg.Role
}

// Settings is the refresh policy from config.Token.
type Settings struct {
	// Margin is added to the estimated duration at pickup and is the
	// whole requirement before finalization. The config default is 300s.
	Margin time.Duration
	// Timeout is how long one RequestToken attempt waits.
	// The config default is 5s.
	Timeout time.Duration
	// Retries is how many further attempts follow a timed-out or
	// failed call. An error reply, or a token that is still too short,
	// is not retried: the responder already answered. The config default is 2.
	Retries int
	// Now is the clock for the exp check. Nil uses time.Now.
	Now func() time.Time
	// Log receives refresh events. The token is not written.
	// Nil discards the events. The handler is wrapped with Redact.
	Log *slog.Logger
	// Observe records one refresh attempt. result is ok, error,
	// timeout, or still_short. Nil skips the record. The token is
	// not passed.
	Observe func(result string, elapsed time.Duration)
}

// ExpiredError is the fail-fast result when a token cannot be made to
// last long enough. Classification is a recoverable TOKEN_EXPIRED.
type ExpiredError struct {
	class classify.Classification
}

// Error returns the wire message.
func (e *ExpiredError) Error() string {
	if e == nil || e.class.Error == nil {
		return "TOKEN_EXPIRED"
	}
	return e.class.Error.Message
}

// Classification returns the wire error and the metrics label.
func (e *ExpiredError) Classification() classify.Classification {
	if e == nil {
		return classify.Classification{}
	}
	return e.class
}

// Client refreshes a bearer token that will not cover the transfer.
//
// EnsurePickup and EnsureFinal read the unverified exp with Remaining.
// An opaque token is kept as it is. A JWT that is already long enough
// is kept as it is. Otherwise the callers for one VO, RSE, and role
// share a single RequestToken, and the new token is cached for later
// jobs on that RSE. The real responder is Rucio's; tests use a Go fake.
type Client struct {
	broker  Requester
	margin  time.Duration
	timeout time.Duration
	retries int
	now     func() time.Time
	log     *slog.Logger
	observe func(result string, elapsed time.Duration)

	mu    sync.Mutex
	cache map[cacheKey]msg.Secret
	group singleflight.Group
}

type cacheKey struct {
	vo   string
	rse  string
	role msg.Role
}

type flightToken struct {
	token msg.Secret
}

// New returns a client that refreshes tokens through broker.
func New(broker Requester, cfg Settings) (*Client, error) {
	if broker == nil {
		return nil, errors.New("token: broker is nil")
	}
	if cfg.Timeout <= 0 {
		return nil, errors.New("token: request timeout must be positive")
	}
	if cfg.Retries < 0 {
		return nil, errors.New("token: request retries must not be negative")
	}
	if cfg.Margin < 0 {
		return nil, errors.New("token: margin must not be negative")
	}
	log := cfg.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Client{
		broker:  broker,
		margin:  cfg.Margin,
		timeout: cfg.Timeout,
		retries: cfg.Retries,
		now:     cfg.Now,
		log:     slog.New(Redact(log.Handler())),
		observe: cfg.Observe,
		cache:   make(map[cacheKey]msg.Secret),
	}, nil
}

// EnsurePickup returns a token that will last estimated plus the margin.
// estimated is the transfer timeout. A negative estimate counts as zero.
func (c *Client) EnsurePickup(ctx context.Context, sub Subject, tok msg.Secret, estimated time.Duration) (msg.Secret, error) {
	if estimated < 0 {
		estimated = 0
	}
	return c.ensure(ctx, sub, tok, msg.PhasePreparation, estimated+c.margin)
}

// EnsureFinal returns a token that will last the margin, for the
// checks that run after the copy.
func (c *Client) EnsureFinal(ctx context.Context, sub Subject, tok msg.Secret) (msg.Secret, error) {
	return c.ensure(ctx, sub, tok, msg.PhaseFinalization, c.margin)
}

func (c *Client) ensure(ctx context.Context, sub Subject, tok msg.Secret, phase msg.Phase, need time.Duration) (msg.Secret, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if c.enough(tok, need) {
		return tok, nil
	}
	if cached, ok := c.load(sub, need); ok {
		return cached, nil
	}
	// The closure runs once, for the first caller. WithoutCancel keeps
	// that caller's values but not its cancellation, so one canceled
	// job does not abort the refresh the other jobs are waiting for.
	ch := c.group.DoChan(sub.key().flight(), func() (any, error) {
		if cached, ok := c.load(sub, need); ok {
			return flightToken{token: cached}, nil
		}
		refreshed, err := c.refresh(context.WithoutCancel(ctx), sub, phase, need)
		if err != nil {
			return nil, err
		}
		return flightToken{token: refreshed}, nil
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case res := <-ch:
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if res.Err != nil {
			return "", res.Err
		}
		got, ok := res.Val.(flightToken)
		if !ok || !c.enough(got.token, need) {
			return "", c.expired(phase)
		}
		return got.token, nil
	}
}

func (c *Client) refresh(ctx context.Context, sub Subject, phase msg.Phase, need time.Duration) (msg.Secret, error) {
	req, err := msg.NewTokenRequest(&msg.TokenRequest{
		TransferID:      sub.TransferID,
		RequestID:       sub.RequestID,
		RSEID:           sub.RSEID,
		Role:            sub.Role,
		MinValidSeconds: minValidSeconds(need),
	})
	if err != nil {
		return "", err
	}
	attempts := c.retries + 1
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		started := time.Now()
		reply, err := c.request(ctx, req)
		elapsed := time.Since(started)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) {
				c.noteRefresh("timeout", elapsed)
			} else {
				c.noteRefresh("error", elapsed)
			}
			c.logAttempt(sub, attempt)
			continue
		}
		if reply == nil || reply.Error != nil {
			c.noteRefresh("error", elapsed)
			c.logRejected(sub, reply)
			return "", c.expired(phase)
		}
		if !c.enough(reply.Token, need) {
			c.noteRefresh("still_short", elapsed)
			c.log.Warn("token refresh still too short",
				"vo", sub.VO,
				"rse_id", sub.RSEID,
				"role", string(sub.Role),
				"transfer_id", sub.TransferID,
			)
			return "", c.expired(phase)
		}
		c.store(sub.key(), reply.Token)
		c.noteRefresh("ok", elapsed)
		c.log.Info("token refreshed",
			"vo", sub.VO,
			"rse_id", sub.RSEID,
			"role", string(sub.Role),
			"transfer_id", sub.TransferID,
			"exp", reply.Exp,
		)
		return reply.Token, nil
	}
	return "", c.expired(phase)
}

func (c *Client) noteRefresh(result string, elapsed time.Duration) {
	if c.observe == nil {
		return
	}
	c.observe(result, elapsed)
}

func (c *Client) request(ctx context.Context, req *msg.TokenRequest) (*msg.TokenReply, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.broker.RequestToken(ctx, req)
}

func (c *Client) logAttempt(sub Subject, attempt int) {
	c.log.Warn("token refresh attempt failed",
		"vo", sub.VO,
		"rse_id", sub.RSEID,
		"role", string(sub.Role),
		"transfer_id", sub.TransferID,
		"attempt", attempt,
	)
}

func (c *Client) logRejected(sub Subject, reply *msg.TokenReply) {
	code := ""
	if reply != nil && reply.Error != nil {
		code = reply.Error.Code
	}
	c.log.Warn("token refresh rejected",
		"vo", sub.VO,
		"rse_id", sub.RSEID,
		"role", string(sub.Role),
		"transfer_id", sub.TransferID,
		"code", code,
	)
}

func (c *Client) load(sub Subject, need time.Duration) (msg.Secret, bool) {
	key := sub.key()
	c.mu.Lock()
	tok, ok := c.cache[key]
	c.mu.Unlock()
	if !ok {
		return "", false
	}
	if c.enough(tok, need) {
		return tok, true
	}
	c.mu.Lock()
	if c.cache[key] == tok {
		delete(c.cache, key)
	}
	c.mu.Unlock()
	return "", false
}

func (c *Client) store(key cacheKey, tok msg.Secret) {
	c.mu.Lock()
	c.cache[key] = tok
	c.mu.Unlock()
}

func (c *Client) enough(tok msg.Secret, need time.Duration) bool {
	if tok == "" {
		return false
	}
	remaining, known := Remaining(tok, c.clock())
	if !known {
		return true
	}
	return remaining >= need
}

func (c *Client) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Client) expired(phase msg.Phase) error {
	class, err := classify.TokenExpired(phase)
	if err != nil {
		return err
	}
	return &ExpiredError{class: class}
}

func (k cacheKey) flight() string {
	return k.vo + "\x00" + k.rse + "\x00" + string(k.role)
}

func (s Subject) key() cacheKey {
	return cacheKey{vo: s.VO, rse: s.RSEID, role: s.Role}
}

// minValidSeconds is need, rounded up to a whole second.
// The request schema rejects a value below 1.
func minValidSeconds(need time.Duration) int64 {
	if need <= 0 {
		return 1
	}
	sec := int64(need / time.Second)
	if need%time.Second != 0 {
		sec++
	}
	return sec
}
