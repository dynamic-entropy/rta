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
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/config"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestConnectionsAreReused(t *testing.T) {
	ca := makeCA(t, "reuse-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, nil, leaf, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), true)

	obs := &recordingObserver{}
	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.Limits.PerHost = 4
	}, WithObserver(obs))

	var reused []bool
	var mu sync.Mutex
	ctx := WithForceHTTP1(t.Context())
	for range 2 {
		reqCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				mu.Lock()
				reused = append(reused, info.Reused)
				mu.Unlock()
			},
		})
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		drain(t, resp)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reused) != 2 || reused[0] || !reused[1] {
		t.Fatalf("GotConn.Reused = %v, want [false true]", reused)
	}
	got := obs.reused()
	if len(got) != 2 || got[0] || !got[1] {
		t.Fatalf("observer GotConn.Reused = %v, want [false true]", got)
	}
	if obs.idles() < 1 {
		t.Fatal("PutIdleConn was not reported")
	}
}

func TestTLSSessionResumesOnSecondConnection(t *testing.T) {
	ca := makeCA(t, "resume-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startResumingTLS(t, leaf)
	c := newClient(t, dir, nil)

	var resumed []bool
	var mu sync.Mutex
	base := WithForceHTTP1(t.Context())
	handshake := func(ctx context.Context) {
		t.Helper()
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			TLSHandshakeDone: func(state tls.ConnectionState, err error) {
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					resumed = append(resumed, false)
					return
				}
				resumed = append(resumed, state.DidResume)
			},
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		drain(t, resp)
	}

	handshake(base)
	c.CloseIdleConnections()
	handshake(base)

	mu.Lock()
	defer mu.Unlock()
	if len(resumed) != 2 {
		t.Fatalf("handshakes = %d, want 2 (%v)", len(resumed), resumed)
	}
	if resumed[0] {
		t.Fatal("first connection resumed a session")
	}
	if !resumed[1] {
		t.Fatal("second connection did not resume")
	}
}

func TestDialForcesTCP4(t *testing.T) {
	ca := makeCA(t, "v4-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	ln := listen(t, "tcp4", "127.0.0.1:0")
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, ln, leaf, familyHandler(), false)

	v4 := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv4
	})
	if got := getBody(t.Context(), t, v4, srv.URL); got != "v4" {
		t.Fatalf("remote family = %q, want v4", got)
	}

	v6 := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv6
	})
	if err := roundTrip(t.Context(), v6, srv.URL); err == nil {
		t.Fatal("tcp6 dial reached an ipv4 listener")
	}
}

func TestDialForcesTCP6(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("ipv6 unavailable: %v", err)
	}
	ca := makeCA(t, "v6-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("::1")})
	srv := startTLS(t, ln, leaf, familyHandler(), false)

	v6 := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv6
	})
	if got := getBody(t.Context(), t, v6, srv.URL); got != "v6" {
		t.Fatalf("remote family = %q, want v6", got)
	}

	v4 := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv4
	})
	if err := roundTrip(t.Context(), v4, srv.URL); err == nil {
		t.Fatal("tcp4 dial reached an ipv6 listener")
	}
}

func TestDialHostPreferenceOverridesDefault(t *testing.T) {
	ca := makeCA(t, "host-pref-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	ln := listen(t, "tcp4", "127.0.0.1:0")
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, ln, leaf, familyHandler(), false)

	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv6
		cfg.HTTP.IPPreferenceHosts = map[string]string{"127.0.0.1": config.IPv4}
	})
	if got := getBody(t.Context(), t, c, srv.URL); got != "v4" {
		t.Fatalf("remote family = %q, want v4 from the host map", got)
	}
}

func TestIPPreferenceHostKeysAreCaseInsensitive(t *testing.T) {
	ca := makeCA(t, "case-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv6
		cfg.HTTP.IPPreferenceHosts = map[string]string{
			"SE.Example":         config.IPv4,
			"Other.Example:8443": config.IPv4,
			"[2001:DB8::1]":      config.IPv4,
		}
	})
	cases := []struct {
		hostport string
		want     string
	}{
		{hostport: "se.example:443", want: config.IPv4},
		{hostport: "other.example:8443", want: config.IPv4},
		{hostport: "[2001:db8::1]:443", want: config.IPv4},
		{hostport: "unlisted.example:443", want: config.IPv6},
	}
	for _, tc := range cases {
		t.Run(tc.hostport, func(t *testing.T) {
			if got := c.preference(t.Context(), tc.hostport); got != tc.want {
				t.Fatalf("preference = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestDialRequestPreferenceOverridesConfig(t *testing.T) {
	ca := makeCA(t, "req-pref-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abc12345.0", ca.pem)
	ln := listen(t, "tcp4", "127.0.0.1:0")
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, ln, leaf, familyHandler(), false)

	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.HTTP.IPPreference = config.IPv6
	})
	ctx := WithIPPreference(t.Context(), config.IPv4)
	if got := getBody(ctx, t, c, srv.URL); got != "v4" {
		t.Fatalf("remote family = %q, want v4 from the request", got)
	}
}

func TestHashedCADirLoads(t *testing.T) {
	ca := makeCA(t, "igtf-ca")
	other := makeCA(t, "other-ca")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), ca.pem, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("ignore"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "abcdef01.signing_policy"), []byte("access_id_CA X509"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadCADir(dir, false); err == nil {
		t.Fatal("pem and signing_policy files were loaded without a hashed name")
	}
	if err := os.Symlink("ca.pem", filepath.Join(dir, "abcdef01.0")); err != nil {
		t.Fatal(err)
	}

	pool, err := loadCADir(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	leaf := makeLeafCert(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: "127.0.0.1"}); err != nil {
		t.Fatalf("hashed CA did not verify the leaf: %v", err)
	}
	foreign := makeLeafCert(t, other, []net.IP{net.ParseIP("127.0.0.1")})
	if _, err := foreign.Verify(x509.VerifyOptions{Roots: pool, DNSName: "127.0.0.1"}); err == nil {
		t.Fatal("pool trusted a CA that was not in the directory")
	}
}

func TestLoadAppendsSystemRoots(t *testing.T) {
	ca := makeCA(t, "igtf-plus-system")
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", ca.pem)
	only, err := loadCADir(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	both, err := loadCADir(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if only.Equal(both) {
		t.Fatal("append_system_roots did not change the pool")
	}
	leaf := makeLeafCert(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: both, DNSName: "127.0.0.1"}); err != nil {
		t.Fatalf("system pool dropped the IGTF CA: %v", err)
	}
}

func TestSIGHUPSwapsCAPool(t *testing.T) {
	ca1 := makeCA(t, "before-reload")
	ca2 := makeCA(t, "after-reload")
	dir := t.TempDir()
	writeHash(t, dir, "11111111.0", ca1.pem)

	c := newClient(t, dir, nil)
	leaf1 := makeLeaf(t, ca1, []net.IP{net.ParseIP("127.0.0.1")})
	leaf2 := makeLeaf(t, ca2, []net.IP{net.ParseIP("127.0.0.1")})
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	s1 := startTLS(t, nil, leaf1, ok, false)
	s2 := startTLS(t, nil, leaf2, ok, false)
	// s1b is never contacted before the reload, so it cannot resume
	// the session cached for s1.
	s1b := startTLS(t, nil, makeLeaf(t, ca1, []net.IP{net.ParseIP("127.0.0.1")}), ok, false)

	if err := roundTrip(t.Context(), c, s1.URL); err != nil {
		t.Fatalf("ca1 before reload: %v", err)
	}
	if err := roundTrip(t.Context(), c, s2.URL); err == nil {
		t.Fatal("ca2 was trusted before reload")
	}

	if err := os.Remove(filepath.Join(dir, "11111111.0")); err != nil {
		t.Fatal(err)
	}
	writeHash(t, dir, "22222222.0", ca2.pem)
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}

	// Wait on s2 alone. Contacting s1b before the swap would open a
	// connection under the old pool, and one that is busy during the
	// reload stays usable.
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := roundTrip(t.Context(), c, s2.URL)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("new CA is not trusted after the reload: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := roundTrip(t.Context(), c, s1b.URL); err == nil {
		t.Fatal("old CA is still trusted after the reload")
	}
}

func TestReloadKeepsPoolWhenDirectoryIsUnreadable(t *testing.T) {
	ca := makeCA(t, "keep-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", ca.pem)
	c := newClient(t, dir, nil)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, nil, leaf, nil, false)
	if err := roundTrip(t.Context(), c, srv.URL); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if err := c.Reload(); err == nil {
		t.Fatal("reload of a missing directory succeeded")
	}
	if err := roundTrip(t.Context(), c, srv.URL); err != nil {
		t.Fatalf("failed reload dropped the previous pool: %v", err)
	}
}

func TestReloadClosesIdleConnections(t *testing.T) {
	cases := []struct {
		name  string
		http1 bool
		tls12 bool
	}{
		{name: "http1", http1: true, tls12: true},
		{name: "http2", http1: false, tls12: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ca1 := makeCA(t, "idle-before-"+tc.name)
			ca2 := makeCA(t, "idle-after-"+tc.name)
			dir := t.TempDir()
			writeHash(t, dir, "11111111.0", ca1.pem)
			leaf := makeLeaf(t, ca1, []net.IP{net.ParseIP("127.0.0.1")})
			srv := startTLS(t, nil, leaf, nil, tc.tls12)

			c := newClient(t, dir, func(cfg *config.Config) {
				cfg.Limits.PerHost = 4
			})
			ctx := t.Context()
			if tc.http1 {
				ctx = WithForceHTTP1(ctx)
			}
			var reused []bool
			var mu sync.Mutex
			trip := func() error {
				reqCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) {
						mu.Lock()
						reused = append(reused, info.Reused)
						mu.Unlock()
					},
				})
				return roundTrip(reqCtx, c, srv.URL)
			}
			if err := trip(); err != nil {
				t.Fatalf("first request: %v", err)
			}
			if err := trip(); err != nil {
				t.Fatalf("second request: %v", err)
			}
			mu.Lock()
			got := append([]bool(nil), reused...)
			mu.Unlock()
			if len(got) != 2 || got[0] || !got[1] {
				t.Fatalf("before reload GotConn.Reused = %v, want [false true]", got)
			}

			if err := os.Remove(filepath.Join(dir, "11111111.0")); err != nil {
				t.Fatal(err)
			}
			writeHash(t, dir, "22222222.0", ca2.pem)
			if err := c.Reload(); err != nil {
				t.Fatal(err)
			}
			if err := trip(); err == nil {
				t.Fatal("request reused an idle connection after the CA was removed")
			}
		})
	}
}

func TestForceHTTP1(t *testing.T) {
	ca := makeCA(t, "proto-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", ca.pem)
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, nil, leaf, nil, false)
	c := newClient(t, dir, nil)

	resp, err := do(t.Context(), c, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	proto := resp.Proto
	drain(t, resp)
	if proto != "HTTP/2.0" {
		t.Fatalf("default protocol = %s, want HTTP/2.0", proto)
	}

	resp, err = do(WithForceHTTP1(t.Context()), c, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	proto = resp.Proto
	drain(t, resp)
	if proto != "HTTP/1.1" {
		t.Fatalf("forced protocol = %s, want HTTP/1.1", proto)
	}
}

func TestTokensStayOnTheRequest(t *testing.T) {
	ca := makeCA(t, "token-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", ca.pem)
	var mu sync.Mutex
	var got []string
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, nil, leaf, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}), false)
	c := newClient(t, dir, nil)

	for _, token := range []string{"Bearer one", "Bearer two"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", token)
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		drain(t, resp)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0] != "Bearer one" || got[1] != "Bearer two" {
		t.Fatalf("Authorization = %q, want the per-request tokens", got)
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	ca := makeCA(t, "redir-ca")
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", ca.pem)
	var hits int
	leaf := makeLeaf(t, ca, []net.IP{net.ParseIP("127.0.0.1")})
	srv := startTLS(t, nil, leaf, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		if r.URL.Path == "/next" {
			http.Redirect(w, r, "/done", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}), false)
	c := newClient(t, dir, nil)
	resp, err := do(t.Context(), c, srv.URL+"/next")
	if err != nil {
		t.Fatal(err)
	}
	status := resp.StatusCode
	drain(t, resp)
	if status != http.StatusFound {
		t.Fatalf("status = %s, want 302", resp.Status)
	}
	if hits != 1 {
		t.Fatalf("server hits = %d, want 1", hits)
	}
}

func TestTransportUsesConfigCaps(t *testing.T) {
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", makeCA(t, "cap-ca").pem)
	c := newClient(t, dir, func(cfg *config.Config) {
		cfg.Limits.PerHost = 5
	})
	tr := mustTransport(t, c, "https://se.example:8443/file", false)
	if tr.MaxConnsPerHost != 5 || tr.MaxIdleConnsPerHost != 5 || tr.MaxIdleConns != 5 {
		t.Fatalf("caps = conns %d idle-per-host %d idle %d, want 5", tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost, tr.MaxIdleConns)
	}
	if tr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("IdleConnTimeout = %s, want 90s", tr.IdleConnTimeout)
	}
	if tr.ResponseHeaderTimeout != 120*time.Second {
		t.Fatalf("ResponseHeaderTimeout = %s, want 120s", tr.ResponseHeaderTimeout)
	}
	if tr.TLSHandshakeTimeout != 10*time.Second {
		t.Fatalf("TLSHandshakeTimeout = %s, want 10s", tr.TLSHandshakeTimeout)
	}

	open := newClient(t, dir, func(cfg *config.Config) {
		cfg.Limits.PerHost = 0
	})
	unlimited := mustTransport(t, open, "https://se.example/file", false)
	if unlimited.MaxConnsPerHost != 0 {
		t.Fatalf("MaxConnsPerHost = %d, want unlimited", unlimited.MaxConnsPerHost)
	}
	if unlimited.MaxIdleConnsPerHost != config.Defaults().Agent.MaxActive {
		t.Fatalf("MaxIdleConnsPerHost = %d, want max_active", unlimited.MaxIdleConnsPerHost)
	}
	pinned := mustTransport(t, c, "https://se.example:8443/file", true)
	if pinned == tr {
		t.Fatal("HTTP/1.1 pin reused the metadata transport")
	}
	if len(pinned.TLSNextProto) != 0 || pinned.ForceAttemptHTTP2 {
		t.Fatal("HTTP/1.1 transport still attempts HTTP/2")
	}
}

func TestTransportCachedPerEndpoint(t *testing.T) {
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", makeCA(t, "cache-ca").pem)
	c := newClient(t, dir, nil)
	a := mustTransport(t, c, "https://SE.Example/file", false)
	b := mustTransport(t, c, "https://se.example:443/other", false)
	if a != b {
		t.Fatal("same authority allocated two transports")
	}
	other := mustTransport(t, c, "https://se.example:8443/file", false)
	if other == a {
		t.Fatal("different ports share a transport")
	}

	const n = 32
	var wg sync.WaitGroup
	got := make([]*http.Transport, n)
	wg.Add(n)
	for i := range got {
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://se.example/x", nil)
			if err != nil {
				t.Error(err)
				return
			}
			tr, _, err := c.transport(req)
			if err != nil {
				t.Error(err)
				return
			}
			got[i] = tr
		}()
	}
	wg.Wait()
	for i, tr := range got {
		if tr != a {
			t.Fatalf("goroutine %d got a different transport", i)
		}
	}
}

func TestCloseRejectsRequests(t *testing.T) {
	dir := t.TempDir()
	writeHash(t, dir, "abcdef01.0", makeCA(t, "close-ca").pem)
	cfg := config.Defaults()
	cfg.HTTP.CAPath = dir
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	c.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://se.example", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if resp != nil {
		if cerr := resp.Body.Close(); cerr != nil {
			t.Fatal(cerr)
		}
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Do after Close = %v, want ErrClosed", err)
	}
	if err := c.Reload(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Reload after Close = %v, want ErrClosed", err)
	}
}

type recordingObserver struct {
	mu   sync.Mutex
	got  []bool
	idle int
}

func (r *recordingObserver) GotConn(_ string, info httptrace.GotConnInfo) {
	r.mu.Lock()
	r.got = append(r.got, info.Reused)
	r.mu.Unlock()
}

func (r *recordingObserver) TLSHandshakeDone(string, tls.ConnectionState, error) {}

func (r *recordingObserver) PutIdleConn(string, error) {
	r.mu.Lock()
	r.idle++
	r.mu.Unlock()
}

func (r *recordingObserver) reused() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.got...)
}

func (r *recordingObserver) idles() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.idle
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func makeCA(t *testing.T, cn string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{
		cert: cert,
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func makeLeaf(t *testing.T, ca testCA, ips []net.IP) tls.Certificate {
	t.Helper()
	key, cert := leafPair(t, ca, ips)
	return tls.Certificate{Certificate: [][]byte{cert.Raw}, PrivateKey: key}
}

func makeLeafCert(t *testing.T, ca testCA, ips []net.IP) *x509.Certificate {
	t.Helper()
	_, cert := leafPair(t, ca, ips)
	return cert
}

func leafPair(t *testing.T, ca testCA, ips []net.IP) (*ecdsa.PrivateKey, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "endpoint"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return key, cert
}

func writeHash(t *testing.T, dir, name string, pemBytes []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
}

func newClient(t *testing.T, dir string, edit func(*config.Config), opts ...Option) *Client {
	t.Helper()
	cfg := config.Defaults()
	cfg.HTTP.CAPath = dir
	if edit != nil {
		edit(&cfg)
	}
	c, err := New(cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func listen(t *testing.T, network, addr string) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), network, addr)
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func familyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		ip := net.ParseIP(host)
		if ip != nil && ip.To4() != nil {
			_, _ = io.WriteString(w, "v4")
			return
		}
		_, _ = io.WriteString(w, "v6")
	})
}

func startTLS(t *testing.T, ln net.Listener, cert tls.Certificate, h http.Handler, tls12 bool) *httptest.Server {
	t.Helper()
	return serveTLS(t, ln, cert, h, tls12, false)
}

func serveTLS(t *testing.T, ln net.Listener, cert tls.Certificate, h http.Handler, tls12, tickets bool) *httptest.Server {
	t.Helper()
	if h == nil {
		h = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
	}
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	if ln != nil {
		if err := srv.Listener.Close(); err != nil {
			t.Fatal(err)
		}
		srv.Listener = ln
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
		MinVersion:   tls.VersionTLS12,
		// Full handshakes are what the trust tests observe. Resumption
		// would succeed after a CA is removed, because a resumed
		// session does not present the certificate again.
		SessionTicketsDisabled: !tickets,
	}
	if tls12 {
		cfg.MaxVersion = tls.VersionTLS12
	}
	srv.TLS = cfg
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv
}

// startResumingTLS serves TLS 1.2 with session tickets so a second
// connection can resume.
func startResumingTLS(t *testing.T, cert tls.Certificate) *httptest.Server {
	t.Helper()
	return serveTLS(t, nil, cert, nil, true, true)
}

func mustTransport(t *testing.T, c *Client, rawURL string, http1 bool) *http.Transport {
	t.Helper()
	ctx := t.Context()
	if http1 {
		ctx = WithForceHTTP1(ctx)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	tr, _, err := c.transport(req)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func do(ctx context.Context, c *Client, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return c.Do(req)
}

func getBody(ctx context.Context, t *testing.T, c *Client, rawURL string) string {
	t.Helper()
	resp, err := do(ctx, c, rawURL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if cerr := resp.Body.Close(); cerr != nil && err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %s body %s", resp.Status, body)
	}
	return string(body)
}

func roundTrip(ctx context.Context, c *Client, rawURL string) error {
	resp, err := do(ctx, c, rawURL)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	if copyErr != nil {
		return copyErr
	}
	if closeErr != nil {
		return closeErr
	}
	if resp.StatusCode != http.StatusOK {
		return errors.New(resp.Status)
	}
	return nil
}

func drain(t *testing.T, resp *http.Response) {
	t.Helper()
	_, copyErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	if copyErr != nil {
		t.Fatal(copyErr)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
}
