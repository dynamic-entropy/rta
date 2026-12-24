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

package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dynamic-entropy/rta/internal/agent"
	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/httpclient"
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/queue/jetstream"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc"
)

func runRun(args []string, stdout, stderr io.Writer, environ []string) int {
	fs := flag.NewFlagSet("rta run", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		if err := fprintf(stderr, "%s", runUsage); err != nil {
			return
		}
	}
	path := fs.String("config", "", "YAML configuration file")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		if err := fprintf(stderr, "unexpected argument %q\n%s", fs.Arg(0), runUsage); err != nil {
			return 1
		}
		return 2
	}
	file := strings.TrimSpace(*path)
	if file == "" {
		file = strings.TrimSpace(environValue(environ, "RTA_CONFIG"))
	}
	cfg, err := config.LoadFile(file, environ)
	if err != nil {
		if ferr := fprintf(stderr, "%s\n", err); ferr != nil {
			return 1
		}
		return 1
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if _, err := startPprof(ctx, log); err != nil {
		if ferr := fprintf(stderr, "%s\n", err); ferr != nil {
			return 1
		}
		return 1
	}
	if err := serve(ctx, cfg, log); err != nil && !errors.Is(err, context.Canceled) {
		if ferr := fprintf(stderr, "%s\n", err); ferr != nil {
			return 1
		}
		return 1
	}
	if err := fprintf(stdout, "stopped\n"); err != nil {
		return 1
	}
	return 0
}

// serve wires one shared HTTP pool, copy engine, and token client into
// the supervisor and runs until ctx is cancelled. Connections close
// after the drain, so an in-flight COPY can still abort cleanly.
func serve(ctx context.Context, cfg *config.Config, log *slog.Logger) error {
	if cfg == nil {
		return errors.New("config is nil")
	}
	broker, err := jetstream.Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = broker.Close() }()

	var set *metrics.Set
	if bool(cfg.Metrics.Enabled) || cfg.Limits.RateLimited() {
		set = metrics.New(metrics.Options{AggregateLinks: bool(cfg.Metrics.AggregateLinks)})
	}
	if cfg.Metrics.Enabled {
		srv, err := metrics.Listen(ctx, cfg.Metrics.Listen, set)
		if err != nil {
			return err
		}
		defer func() { _ = srv.Close(ctx) }()
		log.Info("metrics", "listen", srv.Addr())
	}

	var httpOpts []httpclient.Option
	if set != nil {
		httpOpts = append(httpOpts, httpclient.WithObserver(set))
	}
	httpc, err := httpclient.New(*cfg, httpOpts...)
	if err != nil {
		return err
	}
	defer httpc.Close()

	var engOpts []tpc.Option
	if set != nil {
		engOpts = append(engOpts, tpc.WithStall(set.Stall))
	}
	engOpts = append(engOpts, tpc.WithMetadataTimeout(time.Duration(cfg.HTTP.MetadataTimeout)))
	engOpts = append(engOpts, tpc.WithChecksumTimeout(time.Duration(cfg.HTTP.ChecksumTimeout)))
	eng, err := tpc.New(httpc, cfg.Timeouts, engOpts...)
	if err != nil {
		return err
	}
	tokens, err := token.New(broker, token.Settings{
		Margin:  time.Duration(cfg.Token.Margin),
		Timeout: time.Duration(cfg.Token.RequestTimeout),
		Retries: cfg.Token.RequestRetries,
		Log:     log,
		Observe: observeToken(set),
	})
	if err != nil {
		return err
	}
	exec, err := agent.NewTPC(eng, tokens, *cfg, log, agent.WithTPCMetrics(set))
	if err != nil {
		return err
	}
	opts := []agent.Option{agent.WithLogger(log), agent.WithMetrics(set)}
	if cfg.Limits.Shared() {
		fleet, err := broker.OpenFleet(ctx, cfg.Limits.PerHost, cfg.Limits.PerLink, time.Duration(cfg.JetStream.Consumer.AckWait))
		if err != nil {
			return err
		}
		opts = append(opts, agent.WithFleet(fleet))
	}
	sup, err := agent.New(*cfg, broker, exec, opts...)
	if err != nil {
		return err
	}
	return sup.Run(ctx)
}

func observeToken(set *metrics.Set) func(string, time.Duration) {
	if set == nil {
		return nil
	}
	return set.TokenRefresh
}
