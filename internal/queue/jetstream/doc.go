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

// Package jetstream is the NATS JetStream broker and its durable layout.
//
// Init creates the RTA_JOBS work queue, the three lane consumers, the
// RTA_RESULTS stream, one rucio-<vo> consumer per Options.VOs entry, and
// the rta_cancel, rta_state, and rta_limits buckets. A second call with the same
// config does not update objects that already match. An existing object
// that differs is reported and left in place unless Options.Apply is set.
//
// Open connects to a layout Init already created and implements queue.Broker.
package jetstream
