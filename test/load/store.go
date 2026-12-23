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
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// copyStore is a TLS third-party-copy endpoint for the load study.
// A COPY to /fast/ returns one performance marker and success. Any
// other COPY holds the response, emitting a marker on the configured
// interval, until releaseAll or the client hangs up.
type copyStore struct {
	mu      sync.Mutex
	release chan struct{}
	every   atomic.Int64
	active  atomic.Int64
}

func newCopyStore(every time.Duration) *copyStore {
	s := &copyStore{release: make(chan struct{})}
	s.every.Store(int64(every))
	return s
}

func (s *copyStore) setEvery(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.every.Store(int64(d))
}

func (s *copyStore) releaseAll() {
	s.mu.Lock()
	close(s.release)
	s.release = make(chan struct{})
	s.mu.Unlock()
}

func (s *copyStore) current() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.release
}

func (s *copyStore) handler() http.Handler {
	return http.HandlerFunc(s.serve)
}

func (s *copyStore) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	case r.Method == http.MethodGet && r.URL.Path == "/admin/stats":
		s.serveStats(w)
	case r.Method == http.MethodPost && r.URL.Path == "/admin/release":
		s.releaseAll()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{\"released\":true}\n")
	case r.Method == http.MethodPost && r.URL.Path == "/admin/marker":
		s.serveMarker(w, r)
	case r.Method == "COPY":
		if strings.Contains(r.URL.Path, "/fast/") {
			s.serveFast(w)
			return
		}
		s.serveHold(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *copyStore) serveStats(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(struct {
		Active int64 `json:"active"`
	}{Active: s.active.Load()}); err != nil {
		return
	}
}

func (s *copyStore) serveMarker(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Every string `json:"every"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(&body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	every, err := time.ParseDuration(body.Every)
	if err != nil || every < 0 {
		http.Error(w, "bad every", http.StatusBadRequest)
		return
	}
	s.setEvery(every)
	w.WriteHeader(http.StatusOK)
}

func (s *copyStore) serveFast(w http.ResponseWriter) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no flush", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusAccepted)
	_, _ = io.WriteString(w, markerBlock(time.Now().Unix(), 1<<20))
	flusher.Flush()
	_, _ = io.WriteString(w, "success: Created\n")
	flusher.Flush()
}

func (s *copyStore) serveHold(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "no flush", http.StatusInternalServerError)
		return
	}
	s.active.Add(1)
	defer s.active.Add(-1)
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusAccepted)
	flusher.Flush()
	rel := s.current()
	var bytes int64
	for {
		every := time.Duration(s.every.Load())
		var timer *time.Timer
		var tick <-chan time.Time
		if every > 0 {
			timer = time.NewTimer(every)
			tick = timer.C
		}
		select {
		case <-r.Context().Done():
			stopTimer(timer)
			return
		case <-rel:
			stopTimer(timer)
			_, _ = io.WriteString(w, "success: Created\n")
			flusher.Flush()
			return
		case <-tick:
			bytes += 1 << 20
			if _, err := io.WriteString(w, markerBlock(time.Now().Unix(), bytes)); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func stopTimer(timer *time.Timer) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func markerBlock(ts, bytes int64) string {
	return "Perf Marker\nTimestamp: " + strconv.FormatInt(ts, 10) +
		"\nStripe Index: 0\nStripe Bytes Transferred: " + strconv.FormatInt(bytes, 10) +
		"\nTotal Stripe Count: 1\nRemoteConnections: tcp:127.0.0.1:9\nEnd\n"
}

func runStore(args []string) int {
	fs := flag.NewFlagSet("store", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	listen := fs.String("listen", "", "host:port")
	certFile := fs.String("cert", "", "leaf certificate PEM")
	keyFile := fs.String("key", "", "leaf key PEM")
	marker := fs.Duration("marker", 5*time.Second, "performance-marker interval")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *listen == "" || *certFile == "" || *keyFile == "" {
		fmt.Fprintln(os.Stderr, "store: listen, cert, and key are required")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := serveStore(ctx, *listen, *certFile, *keyFile, *marker); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func serveStore(ctx context.Context, listen, certFile, keyFile string, marker time.Duration) error {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return err
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", listen)
	if err != nil {
		return err
	}
	tlsLn := tls.NewListener(ln, &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
		NextProtos:   []string{"http/1.1"},
	})
	store := newCopyStore(marker)
	srv := &http.Server{
		Handler:           store.handler(),
		TLSNextProto:      map[string]func(*http.Server, *tls.Conn, http.Handler){},
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(tlsLn) }()
	select {
	case <-ctx.Done():
		shut, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
		return ctx.Err()
	case err := <-errCh:
		return err
	}
}

type storeClient struct {
	base string
	http *http.Client
}

func (c *storeClient) healthy(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("store health %d", resp.StatusCode)
	}
	return nil
}

func (c *storeClient) release(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/admin/release", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("store release %d", resp.StatusCode)
	}
	return nil
}

func (c *storeClient) setEvery(ctx context.Context, every time.Duration) error {
	body := strings.NewReader(`{"every":"` + every.String() + `"}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/admin/marker", body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("store marker %d", resp.StatusCode)
	}
	return nil
}
