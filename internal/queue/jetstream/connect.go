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
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/dynamic-entropy/rta/internal/config"
)

const (
	connectTimeout = 10 * time.Second
	reconnectWait  = 100 * time.Millisecond
)

func connect(ctx context.Context, cfg *config.Config) (*nats.Conn, error) {
	// admin init is a short command. A dropped connection should fail
	// the run, not sit in a reconnect loop.
	return dial(ctx, cfg, "rta-admin-init", false)
}

func dial(ctx context.Context, cfg *config.Config, name string, reconnect bool) (*nats.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	timeout := connectTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remain := time.Until(deadline); remain < timeout {
			timeout = remain
		}
	}
	if timeout <= 0 {
		return nil, ctx.Err()
	}
	opts := []nats.Option{
		nats.Name(name),
		nats.Timeout(timeout),
	}
	if reconnect {
		opts = append(opts,
			nats.MaxReconnects(-1),
			nats.ReconnectWait(reconnectWait),
		)
	} else {
		opts = append(opts, nats.MaxReconnects(0))
	}
	switch {
	case cfg.NATS.CredsFile != "":
		opts = append(opts, nats.UserCredentials(cfg.NATS.CredsFile))
	case cfg.NATS.Token != "":
		opts = append(opts, nats.Token(cfg.NATS.Token))
	case cfg.NATS.User != "" || cfg.NATS.Password != "":
		opts = append(opts, nats.UserInfo(cfg.NATS.User, cfg.NATS.Password))
	}
	if tlsOpt := tlsOption(cfg.NATS.TLS); tlsOpt != nil {
		opts = append(opts, tlsOpt)
	}
	if cfg.NATS.TLS.CAFile != "" {
		opts = append(opts, nats.RootCAs(cfg.NATS.TLS.CAFile))
	}
	if cfg.NATS.TLS.CertFile != "" {
		opts = append(opts, nats.ClientCert(cfg.NATS.TLS.CertFile, cfg.NATS.TLS.KeyFile))
	}
	nc, err := nats.Connect(strings.Join(cfg.NATS.Servers, ","), opts...)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	return nc, nil
}

func tlsOption(cfg config.TLS) nats.Option {
	if bool(cfg.InsecureSkipVerify) {
		return nats.Secure(&tls.Config{
			MinVersion: tls.VersionTLS12,
			// The operator set nats.tls.insecure_skip_verify. Config
			// validation rejects combining it with a CA file.
			InsecureSkipVerify: true, //nolint:gosec // explicit operator override
		})
	}
	if !bool(cfg.Enabled) {
		return nil
	}
	return nats.Secure(&tls.Config{MinVersion: tls.VersionTLS12})
}
