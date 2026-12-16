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

package fakestorage

import (
	"context"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

const (
	// MethodCopy is the HTTP TPC verb. net/http does not define it.
	MethodCopy = "COPY"
	// MethodMkcol creates one collection in the file store.
	MethodMkcol = "MKCOL"
	// MethodPropfind reads one resource. Only Depth 0 is answered.
	MethodPropfind = "PROPFIND"

	maxBody = 32 << 20
)

// Record is one request the server accepted, including a COPY the
// client closed before the scenario finished.
type Record struct {
	Method   string
	Path     string
	RawQuery string
	Header   http.Header
	Body     []byte
	// Status is the status written to the client. It is 0 when the
	// client left before any status line.
	Status int
	// Closed is true when the client went away before the scenario
	// finished this response.
	Closed bool
}

func (r Record) clone() Record {
	r.Header = r.Header.Clone()
	if r.Body != nil {
		r.Body = append([]byte{}, r.Body...)
	}
	return r
}

// Server is an httptest endpoint. Client does not follow redirects, so
// a 307 chain is one recorded request per hop, which is how rta follows
// Location. Raw is the underlying server. EnableHTTP2 is left false:
// a cancelled COPY must close the TCP connection.
type Server struct {
	URL    string
	Client *http.Client
	Raw    *httptest.Server

	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	cond       *sync.Cond
	records    []Record
	closed     []Record
	nextClosed int

	routes []*scenario
	files  *store
}

// New starts a server and registers it to stop when tb finishes.
// The listener is plain HTTP unless TLS is passed.
func New(tb testing.TB, opts ...Option) *Server {
	tb.Helper()
	var cfg settings
	for _, opt := range opts {
		opt(&cfg)
	}
	s := &Server{files: newStore()}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.cond = sync.NewCond(&s.mu)
	for _, file := range cfg.files {
		if err := s.files.seed(file.path, file.info); err != nil {
			tb.Fatalf("fakestorage: %v", err)
		}
	}
	for _, dir := range cfg.dirs {
		if err := s.files.seedDir(dir); err != nil {
			tb.Fatalf("fakestorage: %v", err)
		}
	}
	for _, route := range cfg.routes {
		s.routes = append(s.routes, newScenario(route))
	}

	raw := httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	raw.EnableHTTP2 = false
	raw.Config.ReadHeaderTimeout = 5 * time.Second
	if cfg.tls {
		raw.StartTLS()
	} else {
		raw.Start()
	}
	client := raw.Client()
	client.CheckRedirect = refuseRedirect
	s.URL = raw.URL
	s.Client = client
	s.Raw = raw
	tb.Cleanup(func() {
		s.cancel()
		raw.CloseClientConnections()
		raw.Close()
	})
	return s
}

func refuseRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// Certificate returns the TLS certificate, or nil for a plain server.
func (s *Server) Certificate() *x509.Certificate {
	if s == nil || s.Raw == nil {
		return nil
	}
	return s.Raw.Certificate()
}

// Requests returns a copy of every request in arrival order.
func (s *Server) Requests() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Record, len(s.records))
	for i, rec := range s.records {
		out[i] = rec.clone()
	}
	return out
}

// WaitClosed waits for the next request the client closed early.
// Each call returns a different request. The context bounds the wait.
func (s *Server) WaitClosed(ctx context.Context) (Record, error) {
	if ctx == nil {
		return Record{}, errors.New("nil context")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.nextClosed >= len(s.closed) {
		if err := ctx.Err(); err != nil {
			return Record{}, err
		}
		stop := context.AfterFunc(ctx, func() {
			s.mu.Lock()
			s.cond.Broadcast()
			s.mu.Unlock()
		})
		s.cond.Wait()
		stop()
	}
	rec := s.closed[s.nextClosed].clone()
	s.nextClosed++
	return rec, nil
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	body, tooBig, err := readBody(r)
	cw := &capture{ResponseWriter: w}
	rec := Record{
		Method:   r.Method,
		Path:     cleanPath(r.URL.Path),
		RawQuery: r.URL.RawQuery,
		Header:   r.Header.Clone(),
		Body:     body,
	}
	defer func() {
		rec.Status = cw.status
		s.mu.Lock()
		s.records = append(s.records, rec.clone())
		if rec.Closed {
			s.closed = append(s.closed, rec.clone())
			s.cond.Broadcast()
		}
		s.mu.Unlock()
	}()
	if err != nil {
		http.Error(cw, "fakestorage: read body\n", http.StatusBadRequest)
		return
	}
	if tooBig {
		http.Error(cw, "fakestorage: body too large\n", http.StatusRequestEntityTooLarge)
		return
	}
	if route := s.match(r.Method, rec.Path); route != nil {
		rec.Closed = s.run(cw, r, route)
		return
	}
	if s.files.serve(cw, r, rec.Path, body) {
		return
	}
	if r.Method == MethodCopy {
		http.Error(cw, "fakestorage: no scenario for COPY\n", http.StatusMethodNotAllowed)
		return
	}
	http.Error(cw, "fakestorage: method not handled\n", http.StatusMethodNotAllowed)
}

func (s *Server) match(method, path string) *scenario {
	var best *scenario
	bestLen := -1
	for _, route := range s.routes {
		if route.method != "" && route.method != method {
			continue
		}
		if route.path == "" {
			if best == nil {
				best = route
			}
			continue
		}
		if route.path == path && len(route.path) > bestLen {
			best = route
			bestLen = len(route.path)
		}
	}
	return best
}

func (s *Server) run(w *capture, r *http.Request, route *scenario) bool {
	route.flight.Lock()
	defer route.flight.Unlock()
	q := &stepCtx{srv: s, w: w, r: r}
	for {
		step, ok := route.pop()
		if !ok {
			if !w.wrote {
				http.Error(w, "fakestorage: scenario exhausted\n", http.StatusInternalServerError)
			}
			return false
		}
		done, err := step.run(q)
		switch {
		case errors.Is(err, errClientClosed):
			return true
		case err != nil && !errors.Is(err, errServerClosed):
			if !w.wrote {
				http.Error(w, "fakestorage: "+err.Error()+"\n", http.StatusInternalServerError)
			}
			return false
		case done || errors.Is(err, errServerClosed):
			return false
		}
	}
}

func readBody(r *http.Request) ([]byte, bool, error) {
	if r.Body == nil {
		return nil, false, nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	cerr := r.Body.Close()
	if err != nil {
		return nil, false, err
	}
	if cerr != nil {
		return nil, false, cerr
	}
	if len(body) > maxBody {
		return nil, true, nil
	}
	return body, false, nil
}

type capture struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (c *capture) WriteHeader(code int) {
	if c.wrote {
		return
	}
	c.status = code
	c.wrote = true
	c.ResponseWriter.WriteHeader(code)
}

func (c *capture) Write(p []byte) (int, error) {
	if !c.wrote {
		c.WriteHeader(http.StatusOK)
	}
	return c.ResponseWriter.Write(p)
}

func (c *capture) Unwrap() http.ResponseWriter { return c.ResponseWriter }

func (c *capture) Flush() {
	if f, ok := c.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
