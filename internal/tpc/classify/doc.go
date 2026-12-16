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

// Package classify decides whether a transfer failure is recoverable
// and which stable error_class label it carries.
//
// Retry ports FTS retryTransfer (src/url-copy/heuristics.cpp): Linux
// errno, scope, and message substrings, checked in that function's
// order. Classify formats the wire message "<SCOPE> [<errno>] <text>"
// so Rucio suspicious_pattern regexes and the overwrite sentence keep
// matching. FromHTTP maps the TPC status codes. TokenExpired,
// Stalled, and LeaseLost are rta classes. Label is the error_class
// value for rta_transfers_finished_total.
package classify
