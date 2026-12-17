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
	"crypto/tls"
	"net"
	"net/http/httptrace"
	"strconv"
	"sync"
	"sync/atomic"
)

// GotConn implements the HTTP connection observer.
// host is scheme://host:port. The path and the query are not labels.
func (s *Set) GotConn(host string, info httptrace.GotConnInfo) {
	if s == nil {
		return
	}
	if info.Reused {
		s.connReused.WithLabelValues(host).Inc()
	}
	if !info.WasIdle {
		return
	}
	if t := unwrapTracked(info.Conn); t != nil && t.idle.Swap(false) {
		s.connsIdle.WithLabelValues(host).Dec()
	}
}

// TLSHandshakeDone implements the HTTP connection observer.
// A failed handshake is not counted. resumed is the TLS session flag.
func (s *Set) TLSHandshakeDone(host string, state tls.ConnectionState, err error) {
	if s == nil || err != nil {
		return
	}
	s.tlsHands.WithLabelValues(host, strconv.FormatBool(state.DidResume)).Inc()
}

// PutIdleConn implements the HTTP connection observer.
// A non-nil err means the transport discarded the connection.
func (s *Set) PutIdleConn(host string, err error) {
	if s == nil || err != nil {
		return
	}
	s.connsIdle.WithLabelValues(host).Inc()
}

// Track wraps a newly dialed connection so Close updates the open gauge,
// including an idle connection the pool drops without a trace hook.
func (s *Set) Track(host string, c net.Conn) net.Conn {
	if s == nil || c == nil {
		return c
	}
	s.connsOpen.WithLabelValues(host).Inc()
	return &tracked{Conn: c, host: host, onClose: s.connClosed}
}

// NoteIdle marks the connection the transport is about to pool.
func (s *Set) NoteIdle(c net.Conn) {
	if t := unwrapTracked(c); t != nil {
		t.idle.Store(true)
	}
}

func (s *Set) connClosed(host string, wasIdle bool) {
	if s == nil {
		return
	}
	s.connsOpen.WithLabelValues(host).Dec()
	if wasIdle {
		s.connsIdle.WithLabelValues(host).Dec()
	}
}

// tracked counts one dialed connection. Close is idempotent.
type tracked struct {
	net.Conn
	host    string
	idle    atomic.Bool
	once    sync.Once
	onClose func(host string, wasIdle bool)
}

func (t *tracked) Close() error {
	if t == nil || t.Conn == nil {
		return nil
	}
	t.once.Do(func() {
		if t.onClose != nil {
			t.onClose(t.host, t.idle.Swap(false))
		}
	})
	return t.Conn.Close()
}

func unwrapTracked(c net.Conn) *tracked {
	seen := 0
	for c != nil && seen < 4 {
		if t, ok := c.(*tracked); ok {
			return t
		}
		type netConner interface{ NetConn() net.Conn }
		n, ok := c.(netConner)
		if !ok {
			return nil
		}
		next := n.NetConn()
		if next == c {
			return nil
		}
		c = next
		seen++
	}
	return nil
}
