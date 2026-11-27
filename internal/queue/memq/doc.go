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

// Package memq is an in-memory queue.Broker for tests.
//
// Leases expire on an injected Clock, so redelivery does not depend on
// the wall clock. Jobs, results, cancels, and token messages pass through
// msg.Encode, the same bytes a JetStream broker puts on the wire.
package memq
