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

// Package agent supervises in-flight transfers.
//
// One fetch loop asks the lane scheduler which of high, normal, and low
// to serve, then pulls up to that lane's deficit, bounded by max_active
// and by room in the holding queue. Pending counts come from the broker
// and are cached, so a job completion does not call ConsumerInfo. Each
// job runs on its own goroutine with its own context. One ticker
// heartbeats every lease. A lease that cannot be extended for AckWait
// minus 30s is fenced: the transfer is aborted and no result is
// published, so the broker can redeliver it. Cancelling Run is the
// SIGTERM path. Fetching stops, in-flight work may finish until
// drain_timeout, and whatever remains is aborted and released with Nak(0).
//
// The result is published before the delivery is acked. Per-host and
// per-link caps sit in front of the transfer: a job whose host or link
// is full waits in a bounded holding queue, still heartbeated, and a
// full queue stops the fetch. One saturated link does not hold up a
// job for a different link. The holding queue drains by the same lane
// weights.
//
// One watch on rta_cancel aborts an in-flight transfer by cancelling
// its context. The id is registered before IsCancelled, so a tombstone
// that arrives as the job is picked up cannot be missed. A cancel after
// COPY has succeeded does not change the result: DONE is published and
// the destination is kept. Shutdown still releases the lease and does
// not publish CANCELED. A watch that is recreated after a disconnect
// checks IsCancelled for every id still in flight.
//
// Before the copy, the supervisor compare-and-swaps rta_state to
// ACTIVE. A fresh lease held by another owner releases the delivery
// instead of copying. The same heartbeat that extends the JetStream
// lease refreshes that record. DONE or FAILED is written after the
// result publish. TPC is the executor that runs the copy.
//
// WithMetrics records the §7.5 series on a private registry. Queue
// depth comes from consumer info on metrics.queue_poll_interval, not
// from the fetch loop's cached backlog.
package agent
