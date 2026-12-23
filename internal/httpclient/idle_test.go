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

package httpclient

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/metrics"
)

func TestIdleConnectionsCloseAfterTimeout(t *testing.T) {
	ca := makeCA(t, "idle-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})

	release := make(chan struct{})
	srv := startTLS(t, nil, leaf, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "COPY" {
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("no flush")
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "Perf Marker\nEnd\n")
		flusher.Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "success: Created\n")
		flusher.Flush()
	}), true)

	set := metrics.New(metrics.Options{})
	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IdleConnTimeout = config.Duration(300 * time.Millisecond)
	}, WithObserver(set))

	req, err := http.NewRequestWithContext(WithForceHTTP1(t.Context()), "COPY", srv.URL+"/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	host := "https://" + srv.Listener.Addr().String()
	if got := gaugeOrZero(t, set, "rta_http_conns_idle", host); got != 0 {
		t.Fatalf("idle gauge while COPY is held = %v, want 0", got)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_open", host); got != 1 {
		t.Fatalf("open gauge while COPY is held = %v, want 1", got)
	}
	close(release)
	br := bufio.NewReader(resp.Body)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "success: Created\n" {
			break
		}
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_idle", host); got != 1 {
		t.Fatalf("idle gauge after COPY = %v, want 1", got)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if gaugeOrZero(t, set, "rta_http_conns_open", host) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_open", host); got != 0 {
		t.Fatalf("open gauge %v after idle timeout", got)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_idle", host); got != 0 {
		t.Fatalf("idle gauge %v after idle timeout", got)
	}
}

func TestIdleGaugeStaysZeroWhileCopiesAreHeld(t *testing.T) {
	ca := makeCA(t, "idle-many-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	release := make(chan struct{})
	srv := startTLS(t, nil, leaf, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher := w.(http.Flusher)
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "Perf Marker\nEnd\n")
		flusher.Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "success: Created\n")
		flusher.Flush()
	}), true)
	set := metrics.New(metrics.Options{})
	c := newClient(t, dir, nil, WithObserver(set))
	const n = 40
	var wg sync.WaitGroup
	errc := make(chan error, n)
	for range n {
		wg.Go(func() {
			req, err := http.NewRequestWithContext(WithForceHTTP1(t.Context()), "COPY", srv.URL+"/file", nil)
			if err != nil {
				errc <- err
				return
			}
			resp, err := c.Do(req)
			if err != nil {
				errc <- err
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			errc <- resp.Body.Close()
		})
	}
	host := "https://" + srv.Listener.Addr().String()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if gaugeOrZero(t, set, "rta_http_conns_open", host) == n {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_open", host); got != n {
		t.Fatalf("open %v, want %d", got, n)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_idle", host); got != 0 {
		t.Fatalf("idle while %d COPYs are held = %v, want 0", n, got)
	}
	close(release)
	wg.Wait()
	close(errc)
	for err := range errc {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestIdleGaugeClearsAfterConcurrentHandoffs(t *testing.T) {
	ca := makeCA(t, "idle-handoff-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, nil, leaf, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Error("no flush")
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "Perf Marker\nEnd\n")
		_, _ = io.WriteString(w, "success: Created\n")
		flusher.Flush()
	}), true)

	set := metrics.New(metrics.Options{})
	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IdleConnTimeout = config.Duration(300 * time.Millisecond)
		cfg.Limits.PerHost = 8
	}, WithObserver(set))

	host := "https://" + srv.Listener.Addr().String()
	const n = 40
	runWave := func() {
		t.Helper()
		var wg sync.WaitGroup
		errc := make(chan error, n)
		for range n {
			wg.Go(func() {
				req, err := http.NewRequestWithContext(WithForceHTTP1(t.Context()), "COPY", srv.URL+"/file", nil)
				if err != nil {
					errc <- err
					return
				}
				resp, err := c.Do(req)
				if err != nil {
					errc <- err
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				errc <- resp.Body.Close()
			})
		}
		wg.Wait()
		close(errc)
		for err := range errc {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	runWave()
	runWave()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if gaugeOrZero(t, set, "rta_http_conns_open", host) == 0 && gaugeOrZero(t, set, "rta_http_conns_idle", host) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_open", host); got != 0 {
		t.Fatalf("open gauge %v after idle timeout, want 0", got)
	}
	if got := gaugeOrZero(t, set, "rta_http_conns_idle", host); got != 0 {
		t.Fatalf("idle gauge %v after idle timeout, want 0", got)
	}
}

func gaugeOrZero(t *testing.T, set *metrics.Set, name, host string) float64 {
	t.Helper()
	fams, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.Metric {
			for _, l := range m.Label {
				if l.GetName() == "host" && l.GetValue() == host {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return 0
}
