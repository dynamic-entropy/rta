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

package metrics

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	// DefaultListen is the loopback address used when metrics are enabled
	// and the config does not set another one.
	DefaultListen = "127.0.0.1:9464"
	shutdownWait  = 5 * time.Second
)

// Server is the only HTTP listener in rta. It serves GET /metrics and
// answers every other path with 404.
type Server struct {
	ln  net.Listener
	srv *http.Server
}

// Listen binds addr and serves set. addr empty uses DefaultListen.
// The caller Closes the server when the agent exits. A disabled
// configuration must not call Listen: that is what keeps the process
// from opening a socket. ctx is accepted so a canceled caller does
// not leave the socket in the middle of bind.
func Listen(ctx context.Context, addr string, set *Set) (*Server, error) {
	if set == nil {
		return nil, errors.New("metrics: nil set")
	}
	if ctx == nil {
		return nil, errors.New("metrics: nil context")
	}
	if addr == "" {
		addr = DefaultListen
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(set.reg, promhttp.HandlerOpts{
		ErrorHandling: promhttp.ContinueOnError,
	}))
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/metrics" || r.Method != http.MethodGet {
				http.NotFound(w, r)
				return
			}
			mux.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
	out := &Server{ln: ln, srv: srv}
	go func() { _ = srv.Serve(ln) }()
	return out, nil
}

// Addr is the bound address, including the port chosen for :0.
func (s *Server) Addr() string {
	if s == nil || s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Close stops the listener and waits for in-flight scrapes to finish.
// A canceled ctx still gets shutdownWait, so a drain can complete.
func (s *Server) Close(ctx context.Context) error {
	if s == nil || s.srv == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("metrics: nil context")
	}
	shut, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownWait)
	defer cancel()
	err := s.srv.Shutdown(shut)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
