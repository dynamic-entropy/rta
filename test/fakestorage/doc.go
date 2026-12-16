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

// Package fakestorage is an httptest WebDAV and HTTP TPC endpoint for
// tests. A scenario is an ordered list of steps: synchronous 201 or
// 204, a 202 performance-marker stream, a stall, a failure or abort
// line, a 307 chain, or an immediate 409 or 412. The package README
// documents the scenario DSL.
//
// The server also keeps a file store for GET, HEAD, PUT, DELETE,
// MKCOL, and Depth-0 PROPFIND. HEAD and GET honour Want-Digest.
// HTTP/2 stays off, so a cancelled COPY is a closed TCP connection.
// WaitClosed reports that close.
package fakestorage
