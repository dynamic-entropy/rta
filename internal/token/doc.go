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

// Package token builds COPY bearer headers, reads an unverified JWT exp,
// redacts tokens in logs, and refreshes a token that will not last the
// transfer.
//
// Client asks queue.Broker for a replacement when Remaining is shorter
// than the pickup or finalization need. Refreshed tokens are cached per
// VO, RSE, and role, and concurrent callers share one request. A timeout,
// an error reply, or a token that is still too short is a recoverable
// TOKEN_EXPIRED. Opaque tokens skip the lifetime check. Logs go through
// Redact, and the refresh path does not write the token.
package token
