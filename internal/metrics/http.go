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
)

// GotConn implements the HTTP connection observer.
// host is scheme://host:port. The path and the query are not labels.
// Every tracked connection is marked in-flight, including a late-binding
// handoff that reports WasIdle false.
func (s *Set) GotConn(host string, info httptrace.GotConnInfo) {
	if s == nil {
		return
	}
	if info.Reused {
		s.connReused.WithLabelValues(host).Inc()
	}
	t := unwrapTracked(info.Conn)
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inFlight++
	if t.idle {
		t.idle = false
		s.connsIdle.WithLabelValues(t.host).Dec()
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
// Idle accounting lives on NoteIdle so a late-binding handoff cannot
// increment the idle gauge twice. A non-nil err means the transport
// discarded the connection.
func (s *Set) PutIdleConn(string, error) {}

// Track wraps a newly dialed connection so Close updates the open gauge,
// including an idle connection the pool drops without a trace hook.
func (s *Set) Track(host string, c net.Conn) net.Conn {
	if s == nil || c == nil {
		return c
	}
	s.connsOpen.WithLabelValues(host).Inc()
	return &tracked{Conn: c, host: host, set: s}
}

// NoteIdle marks the connection the transport is about to pool.
// The idle gauge increments only when no request still holds the
// connection, so a concurrent GotConn or Close cannot leak a count.
func (s *Set) NoteIdle(c net.Conn) {
	if s == nil {
		return
	}
	t := unwrapTracked(c)
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inFlight > 0 {
		t.inFlight--
	}
	if !t.closed && t.inFlight == 0 && !t.idle {
		t.idle = true
		s.connsIdle.WithLabelValues(t.host).Inc()
	}
}

// tracked counts one dialed connection. Close is idempotent.
type tracked struct {
	net.Conn
	host     string
	set      *Set
	mu       sync.Mutex
	inFlight int
	idle     bool
	closed   bool
}

func (t *tracked) Close() error {
	if t == nil || t.Conn == nil {
		return nil
	}
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		if t.set != nil {
			t.set.connsOpen.WithLabelValues(t.host).Dec()
			if t.idle {
				t.idle = false
				t.set.connsIdle.WithLabelValues(t.host).Dec()
			}
		} else {
			t.idle = false
		}
	}
	t.mu.Unlock()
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
