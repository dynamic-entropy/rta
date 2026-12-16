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

package tpc_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc"
)

// traceDoer counts connections returned to the idle pool and dials.
type traceDoer struct {
	inner  *http.Transport
	dials  atomic.Int32
	idleOK atomic.Int32
}

func (d *traceDoer) Do(req *http.Request) (*http.Response, error) {
	ctx := httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		PutIdleConn: func(err error) {
			if err == nil {
				d.idleOK.Add(1)
			}
		},
	})
	cloned := req.Clone(ctx)
	return d.inner.RoundTrip(cloned)
}

func TestCanceledCopyIsNotPooled(t *testing.T) {
	accepted := make(chan struct{}, 1)
	raw := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case accepted <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	raw.EnableHTTP2 = false
	raw.Start()
	t.Cleanup(raw.Close)

	doer := &traceDoer{inner: &http.Transport{DisableKeepAlives: false}}
	doer.inner.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		doer.dials.Add(1)
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	t.Cleanup(doer.inner.CloseIdleConnections)

	eng, err := tpc.New(doer, quietTimeouts())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() {
		_, callErr := eng.Copy(ctx, tpc.Request{
			Mode:             msg.CopyPull,
			Source:           raw.URL + "/src",
			Destination:      raw.URL + "/dst",
			SourceToken:      "src",
			DestinationToken: "dst",
			Size:             10,
		})
		errCh <- callErr
	}()
	select {
	case <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("COPY did not start")
	}
	cancel()
	select {
	case callErr := <-errCh:
		if !errors.Is(callErr, context.Canceled) {
			t.Fatalf("copy err %v", callErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("COPY did not return")
	}
	if doer.idleOK.Load() != 0 {
		t.Fatalf("cancelled COPY returned %d connections to the pool", doer.idleOK.Load())
	}
	dials := doer.dials.Load()
	resp, err := doer.Do(mustGET(t, raw.URL+"/health"))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if doer.dials.Load() <= dials {
		t.Fatalf("next request reused the cancelled connection, dials %d then %d", dials, doer.dials.Load())
	}
}

func TestCopySuccessWinsWhenCancelFollowsTheResponse(t *testing.T) {
	const stream = "Perf Marker\nTimestamp: 1\nStripe Index: 0\nStripe Bytes Transferred: 10\nTotal Stripe Count: 1\nEnd\nsuccess: Created\n"
	tests := []struct {
		name   string
		status int
		body   string
	}{
		{name: "created", status: http.StatusCreated},
		{name: "marker success", status: http.StatusAccepted, body: stream},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "COPY" {
					http.Error(w, "method", http.StatusMethodNotAllowed)
					return
				}
				w.WriteHeader(tt.status)
				if tt.body != "" {
					if _, err := io.WriteString(w, tt.body); err != nil {
						return
					}
				}
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}))
			raw.EnableHTTP2 = false
			raw.Start()
			t.Cleanup(raw.Close)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			doer := &cancelAfterSuccessDoer{
				inner:  raw.Client(),
				cancel: cancel,
			}
			eng, err := tpc.New(doer, quietTimeouts())
			if err != nil {
				t.Fatal(err)
			}
			out, err := eng.Copy(ctx, tpc.Request{
				Mode:             msg.CopyPull,
				Source:           raw.URL + "/src",
				Destination:      raw.URL + "/dst",
				SourceToken:      "src",
				DestinationToken: "dst",
				Size:             10,
			})
			if err != nil || out == nil || out.Error != nil {
				t.Fatalf("out %+v err %v", out, err)
			}
		})
	}
}

// cancelAfterSuccessDoer cancels ctx once the server has reported a
// finished COPY: a synchronous 200/201/204, or the success: line of a
// 202 body. The cancel runs before Copy returns, which is the window
// where a late cancel must not replace that success.
type cancelAfterSuccessDoer struct {
	inner interface {
		Do(*http.Request) (*http.Response, error)
	}
	cancel context.CancelFunc
}

func (d *cancelAfterSuccessDoer) Do(req *http.Request) (*http.Response, error) {
	resp, err := d.inner.Do(req)
	if err != nil || resp == nil || !strings.EqualFold(req.Method, "COPY") {
		return resp, err
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		d.cancel()
	case http.StatusAccepted:
		resp.Body = &cancelOnSuccessLine{ReadCloser: resp.Body, cancel: d.cancel}
	}
	return resp, nil
}

type cancelOnSuccessLine struct {
	io.ReadCloser
	cancel context.CancelFunc
	once   sync.Once
	buf    []byte
}

func (b *cancelOnSuccessLine) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.buf = append(b.buf, p[:n]...)
		if bytes.Contains(bytes.ToLower(b.buf), []byte("success:")) {
			b.once.Do(b.cancel)
		}
	}
	return n, err
}

func mustGET(t *testing.T, rawURL string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}
