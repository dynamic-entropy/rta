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

// Package httpclient is the storage HTTP client.
//
// One http.Transport is created on first use for each
// scheme://host:port and then shared. The pool is safe for concurrent
// callers. MaxConnsPerHost is limits.per_host (zero means unlimited).
// IdleConnTimeout and ResponseHeaderTimeout come from the http
// settings, 90s and 120s by default. COPY passes [WithForceHTTP1] so
// the transfer stays on HTTP/1.1; that uses a second transport for the
// same authority, and metadata requests can still negotiate HTTP/2.
//
// Trust anchors are the IGTF hashed directory in http.ca_path. Files
// named hhhhhhhh.d, including symlinks to a PEM, are loaded into an
// x509.CertPool. SIGHUP reloads the directory, swaps the pool, and
// closes idle connections so the next request uses the new roots.
// http.append_system_roots adds the system roots. The client does not
// use a client certificate.
//
// Transports share an LRU TLS session cache. The dialer follows
// http.ip_preference and http.ip_preference_hosts. [WithIPPreference]
// overrides both for one request. A bearer token is set by the caller
// on the request; the transport does not store one.
//
// [Client.Do] does not follow redirects and does not impose a body
// read deadline. [Client.Close] stops the SIGHUP goroutine and closes
// idle connections.
package httpclient
