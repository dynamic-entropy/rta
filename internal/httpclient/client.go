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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
)

// ErrClosed is returned when Do or Reload is called after Close.
var ErrClosed = errors.New("http client is closed")

// Observer receives httptrace events for a later metrics registry.
// Methods may be called concurrently. Prometheus is not wired here.
//
// host is the canonical scheme://host:port of the request.
type Observer interface {
	// GotConn reports that a request obtained a connection.
	GotConn(host string, info httptrace.GotConnInfo)
	// TLSHandshakeDone reports a finished TLS handshake.
	// resumed is state.DidResume. err is non-nil when the handshake failed.
	TLSHandshakeDone(host string, state tls.ConnectionState, err error)
	// PutIdleConn reports an attempt to return a connection to the idle pool.
	// err is non-nil when the connection was not kept.
	PutIdleConn(host string, err error)
}

// Option configures a Client.
type Option func(*Client)

// WithObserver installs the connection observer. A nil observer drops events.
func WithObserver(obs Observer) Option {
	return func(c *Client) {
		c.obs = obs
	}
}

type forceHTTP1Key struct{}

// WithForceHTTP1 marks ctx so Do uses an HTTP/1.1 transport.
// COPY uses this: a cancelled transfer must close the TCP connection,
// and an HTTP/2 stream reset does not. Metadata requests leave the
// context unmarked and may negotiate HTTP/2.
func WithForceHTTP1(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, forceHTTP1Key{}, true)
}

func forceHTTP1(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(forceHTTP1Key{}).(bool)
	return v
}

type ipPrefKey struct{}

// WithIPPreference overrides the configured dial preference for one
// request. pref is any, v4, or v6, the same values as http.ip_preference.
// The override selects its own pooled transport so a v4 connection is
// not reused for a v6 request.
func WithIPPreference(ctx context.Context, pref string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ipPrefKey{}, pref)
}

func ipPreferenceFrom(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	pref, ok := ctx.Value(ipPrefKey{}).(string)
	return pref, ok
}

// poolKey identifies a cached transport. network and http1 are part of
// the key so a per-request preference or an HTTP/1.1 pin does not share
// a connection with a different dial or protocol.
type poolKey struct {
	endpoint string
	network  string
	http1    bool
}

// Client is a goroutine-safe pool of storage HTTP transports.
//
// Tokens are not kept here. The caller sets Authorization on each
// request. Do does not follow redirects, so a later hop can resend
// that header itself.
type Client struct {
	connectTimeout time.Duration
	keepalive      time.Duration
	headerTimeout  time.Duration
	idleTimeout    time.Duration
	maxConns       int
	maxIdle        int
	ipPreference   string
	ipHosts        map[string]string
	caPath         string
	systemRoots    bool
	sessions       tls.ClientSessionCache
	roots          atomic.Pointer[x509.CertPool]
	obs            Observer
	log            *slog.Logger

	mu         sync.Mutex
	reloadMu   sync.Mutex
	transports map[poolKey]*http.Transport
	closed     bool

	signals chan os.Signal
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

// New loads the CA directory and starts the SIGHUP reload loop.
// cfg supplies the http and limits settings. Close stops the loop.
func New(cfg config.Config, opts ...Option) (*Client, error) {
	cfg = cfg.Clone()
	if cfg.Limits.PerHost < 0 {
		return nil, errors.New("limits.per_host must be greater than or equal to 0")
	}
	if err := checkPreferences(cfg); err != nil {
		return nil, err
	}
	path := cfg.HTTP.CAPath
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("http.ca_path is empty")
	}
	pool, err := loadCADir(path, bool(cfg.HTTP.AppendSystemRoots))
	if err != nil {
		return nil, err
	}
	c := &Client{
		connectTimeout: time.Duration(cfg.HTTP.ConnectTimeout),
		keepalive:      time.Duration(cfg.HTTP.Keepalive),
		headerTimeout:  time.Duration(cfg.HTTP.ResponseHeaderTimeout),
		idleTimeout:    time.Duration(cfg.HTTP.IdleConnTimeout),
		maxConns:       cfg.Limits.PerHost,
		maxIdle:        idleConns(cfg.Limits.PerHost, cfg.Agent.MaxActive),
		ipPreference:   cfg.HTTP.IPPreference,
		ipHosts:        lowerHostKeys(cfg.HTTP.IPPreferenceHosts),
		caPath:         path,
		systemRoots:    bool(cfg.HTTP.AppendSystemRoots),
		sessions:       tls.NewLRUClientSessionCache(cfg.HTTP.SessionCacheSize),
		log:            slog.Default(),
		transports:     make(map[poolKey]*http.Transport),
		signals:        make(chan os.Signal, 1),
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
	}
	c.roots.Store(pool)
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	signal.Notify(c.signals, syscall.SIGHUP)
	go c.reloadLoop()
	return c, nil
}

// idleConns is MaxIdleConnsPerHost. A positive per-host cap is also the
// idle cap. Zero means unlimited connections, so the idle pool follows
// the agent's max_active: that is as many idle connections as this
// process can have in flight. Go treats a zero MaxIdleConnsPerHost as
// two, which would drop keep-alive under that cap.
func idleConns(perHost, maxActive int) int {
	if perHost > 0 {
		return perHost
	}
	if maxActive > 0 {
		return maxActive
	}
	return http.DefaultMaxIdleConnsPerHost
}

func checkPreferences(cfg config.Config) error {
	if _, err := dialNetwork(cfg.HTTP.IPPreference); err != nil {
		return fmt.Errorf("http.ip_preference: %w", err)
	}
	for host, pref := range cfg.HTTP.IPPreferenceHosts {
		if _, err := dialNetwork(pref); err != nil {
			return fmt.Errorf("http.ip_preference_hosts[%s]: %w", host, err)
		}
	}
	return nil
}

func dialNetwork(pref string) (string, error) {
	switch pref {
	case "", config.IPAny:
		return "tcp", nil
	case config.IPv4:
		return "tcp4", nil
	case config.IPv6:
		return "tcp6", nil
	default:
		return "", fmt.Errorf("%q is not any, v4, or v6", pref)
	}
}

// Do sends req on the transport for its URL.
//
// The request carries its own token. Do does not add or replace
// Authorization, and it does not follow redirects.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("nil request")
	}
	if req.URL == nil {
		return nil, errors.New("nil request url")
	}
	tr, host, err := c.transport(req)
	if err != nil {
		return nil, err
	}
	if c.obs != nil {
		// WithClientTrace also runs hooks already on the context.
		ctx := httptrace.WithClientTrace(req.Context(), traceFor(host, c.obs))
		req = req.WithContext(ctx)
	}
	return tr.RoundTrip(req)
}

// Reload reads the CA directory and swaps the trust pool.
// A failed read leaves the previous pool in place. SIGHUP calls Reload.
// The swap is atomic: a handshake uses either the old pool or the new
// one, never a partial mix. After a successful swap, idle connections
// are closed so the next request handshakes with the new pool. A
// connection that is already in a transfer stays up.
func (c *Client) Reload() error {
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()
	if c.isClosed() {
		return ErrClosed
	}
	pool, err := loadCADir(c.caPath, c.systemRoots)
	if err != nil {
		return err
	}
	if c.isClosed() {
		return ErrClosed
	}
	c.roots.Store(pool)
	c.CloseIdleConnections()
	return nil
}

// CloseIdleConnections closes idle connections on every cached transport.
// Close does this too. Call it when a process is draining and will keep
// the client for a later request.
func (c *Client) CloseIdleConnections() {
	for _, tr := range c.snapshot() {
		tr.CloseIdleConnections()
	}
}

// Close stops the SIGHUP loop and closes idle connections.
// It is safe to call more than once.
func (c *Client) Close() {
	c.once.Do(func() {
		c.mu.Lock()
		c.closed = true
		list := transportsOf(c.transports)
		c.transports = nil
		c.mu.Unlock()
		close(c.stop)
		<-c.done
		signal.Stop(c.signals)
		for _, tr := range list {
			tr.CloseIdleConnections()
		}
	})
}

func (c *Client) reloadLoop() {
	defer close(c.done)
	for {
		select {
		case <-c.stop:
			return
		case <-c.signals:
			if err := c.Reload(); err != nil && !errors.Is(err, ErrClosed) {
				c.log.Error("grid CA reload failed", "path", c.caPath, "err", err)
			}
		}
	}
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Client) snapshot() []*http.Transport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return transportsOf(c.transports)
}

func transportsOf(m map[poolKey]*http.Transport) []*http.Transport {
	out := make([]*http.Transport, 0, len(m))
	for _, tr := range m {
		out = append(out, tr)
	}
	return out
}

func (c *Client) transport(req *http.Request) (*http.Transport, string, error) {
	endpoint, hostport, err := endpointOf(req.URL)
	if err != nil {
		return nil, "", err
	}
	pref := c.preference(req.Context(), hostport)
	network, err := dialNetwork(pref)
	if err != nil {
		return nil, "", err
	}
	key := poolKey{
		endpoint: endpoint,
		network:  network,
		http1:    forceHTTP1(req.Context()),
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, "", ErrClosed
	}
	if tr := c.transports[key]; tr != nil {
		return tr, endpoint, nil
	}
	tr := c.newTransport(network, key.http1, endpoint)
	c.transports[key] = tr
	return tr, endpoint, nil
}

func (c *Client) preference(ctx context.Context, hostport string) string {
	if pref, ok := ipPreferenceFrom(ctx); ok {
		return pref
	}
	if pref, ok := c.hostPreference(hostport); ok {
		return pref
	}
	return c.ipPreference
}

// hostPreference matches http.ip_preference_hosts. Keys are host,
// host:port, or [ipv6]:port, stored in lowercase so they match the
// host endpointOf already folded. The full address wins over the host.
func (c *Client) hostPreference(hostport string) (string, bool) {
	if len(c.ipHosts) == 0 {
		return "", false
	}
	if pref, ok := c.ipHosts[hostport]; ok {
		return pref, true
	}
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		return "", false
	}
	if pref, ok := c.ipHosts[host]; ok {
		return pref, true
	}
	if strings.Contains(host, ":") {
		if pref, ok := c.ipHosts["["+host+"]:"+port]; ok {
			return pref, true
		}
		if pref, ok := c.ipHosts["["+host+"]"]; ok {
			return pref, true
		}
	}
	return "", false
}

// lowerHostKeys folds ip_preference_hosts keys. Request hosts are
// already lowercase, and DNS names and IP text are case-insensitive.
// A key the config accepts, such as SE.Example, would otherwise never
// match.
func lowerHostKeys(in map[string]string) map[string]string {
	if len(in) == 0 {
		return in
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[strings.ToLower(k)] = v
	}
	return out
}

func (c *Client) newTransport(network string, http1 bool, endpoint string) *http.Transport {
	dialer := &net.Dialer{
		Timeout:   c.connectTimeout,
		KeepAlive: c.keepalive,
	}
	wrap := c.wrapConn(endpoint)
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			raw, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return wrap(raw), nil
		},
		DialTLSContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			return c.dialTLS(ctx, dialer, network, addr, http1, wrap)
		},
		MaxConnsPerHost:       c.maxConns,
		MaxIdleConnsPerHost:   c.maxIdle,
		MaxIdleConns:          c.maxIdle,
		IdleConnTimeout:       c.idleTimeout,
		ResponseHeaderTimeout: c.headerTimeout,
		TLSHandshakeTimeout:   c.connectTimeout,
		ForceAttemptHTTP2:     !http1,
	}
	if http1 {
		// A non-nil empty map is the documented way to disable HTTP/2
		// on a Transport that has a custom dialer.
		tr.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
		tr.ForceAttemptHTTP2 = false
	}
	return tr
}

func (c *Client) wrapConn(endpoint string) func(net.Conn) net.Conn {
	tracker, ok := c.obs.(connTracker)
	if !ok {
		return func(raw net.Conn) net.Conn { return raw }
	}
	return func(raw net.Conn) net.Conn {
		if raw == nil {
			return nil
		}
		return tracker.Track(endpoint, raw)
	}
}

func (c *Client) dialTLS(ctx context.Context, dialer *net.Dialer, network, addr string, http1 bool, wrap func(net.Conn) net.Conn) (net.Conn, error) {
	raw, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if wrap != nil {
		raw = wrap(raw)
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, errors.Join(err, raw.Close())
	}
	pool := c.roots.Load()
	if pool == nil {
		return nil, errors.Join(errors.New("http ca pool is not loaded"), raw.Close())
	}
	next := []string{"h2", "http/1.1"}
	if http1 {
		next = []string{"http/1.1"}
	}
	cfg := &tls.Config{
		ServerName:         host,
		RootCAs:            pool,
		MinVersion:         tls.VersionTLS12,
		NextProtos:         next,
		ClientSessionCache: c.sessions,
	}
	conn := tls.Client(raw, cfg)
	hctx := ctx
	if c.connectTimeout > 0 {
		var cancel context.CancelFunc
		hctx, cancel = context.WithTimeout(ctx, c.connectTimeout)
		defer cancel()
	}
	if err := conn.HandshakeContext(hctx); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	return conn, nil
}

func endpointOf(u *url.URL) (endpoint, hostport string, err error) {
	if u == nil {
		return "", "", errors.New("nil request url")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", "", errors.New("missing host")
	}
	port := u.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	} else if n, conv := strconv.Atoi(port); conv != nil || n < 1 || n > 65535 {
		return "", "", fmt.Errorf("invalid port %q", port)
	}
	hostport = net.JoinHostPort(host, port)
	return scheme + "://" + hostport, hostport, nil
}

// connTracker is the optional half of an Observer that counts sockets.
// Track wraps a connection the dialer just opened. NoteIdle marks the
// connection the transport is about to return to the idle pool.
// host is the same scheme://host:port string passed to Observer.
type connTracker interface {
	Track(host string, c net.Conn) net.Conn
	NoteIdle(c net.Conn)
}

// traceFor reports connection events to obs.
// httptrace.WithClientTrace runs these hooks and any already on the context.
func traceFor(host string, obs Observer) *httptrace.ClientTrace {
	var conn net.Conn
	return &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			conn = info.Conn
			obs.GotConn(host, info)
		},
		TLSHandshakeDone: func(state tls.ConnectionState, err error) {
			obs.TLSHandshakeDone(host, state, err)
		},
		PutIdleConn: func(err error) {
			if err == nil {
				if n, ok := obs.(connTracker); ok {
					n.NoteIdle(conn)
				}
			}
			obs.PutIdleConn(host, err)
		},
	}
}
