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

// Package tpc runs one WLCG HTTPS third-party copy.
//
// [Engine.Copy] sends the COPY. davs and dav are rewritten to https and
// http before the request is built. The header set is the one gfal and
// davix send: Source or Destination, Credential: none, X-No-Delegate,
// the bearer pair from internal/token, Overwrite, RequireChecksumVerification,
// SciTag when one is set, and X-Number-Of-Streams when the count is
// above one or the caller asks for the header. The request context is
// pinned to HTTP/1.1 so a cancelled transfer closes the TCP connection
// instead of resetting an HTTP/2 stream. The body is not drained after
// that cancel, so the connection is not returned to the pool.
//
// Redirects go through internal/webdav. That client reissues COPY with
// the same headers, refuses an http target, and stops on a loop.
//
// 201 and 204 are synchronous success. A 202 body is parsed by
// internal/tpc/perfmarker. The deadline is the configured base plus
// the per-MiB term, unless the request sets its own timeout. A gap
// with no marker, or markers whose byte count does not move, is
// STALLED. HTTP statuses, transport errors, marker terminal lines,
// the deadline, and stalls are classified by internal/tpc/classify.
//
// [Engine.Transfer] runs the pre- and post-transfer steps around
// [Engine.Copy]: source checksum, destination existence, parent
// MKCOL, the size check, the destination checksum, and cleanup.
// A checksum the server does not support is skipped. strict_copy
// runs only the COPY.
//
// A job may list several sources. They are tried in order. The next
// source is used only after a recoverable source failure, or after
// the source reported ENOENT. Destination failures and cancellation
// stop the loop. Destination preparation is not repeated once it has
// succeeded, and a partial file is removed before the next attempt
// when cleanup is enabled. fallback_push, off unless the job sets it,
// retries a failed pull as push except for EACCES, EPERM, ENOENT, and
// ECANCELED. The report names the source URL and the copy mode that
// were actually used. Every attempt uses the engine's HTTP client.
package tpc
