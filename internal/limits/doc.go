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

// Package limits enforces the static per-host and per-link caps and
// the optional per-RSE throughput admission caps.
//
// Rucio's throttler is the real admission control. These caps are a
// safety net: one limit per endpoint authority and one per
// source/destination link, both taken from config, plus optional
// incoming, outgoing, and combined bytes/sec caps per RSE. With a
// Fleet installed, the cap is shared by every replica. Without one,
// the semaphore is per process, which is what unit tests use. A job
// that fits runs immediately. A job whose host, link, or site
// throughput is full waits in one bounded holding queue, and Beat
// keeps extending its lease so the broker does not redeliver it.
// The job is not NAK'd; a NAK would burn a delivery count.
// Throughput caps admit or hold jobs. They do not shape packets
// and they do not interrupt a transfer that is already running.
//
// The queue is not a single FIFO. A waiter is granted when its own
// host and link have a free slot, even if an older waiter for a
// saturated link is still queued. Inside one link the waiters are
// drained by lane weight, work-conserving, with the same low-lane floor
// the fetch loop uses, so a full link does not serve only high forever.
// When the queue is at its bound, Acquire returns ErrFull for a job
// that would have to wait, and Full is how the fetch loop stops pulling.
// A job that fits is still admitted, so a full queue of one link does
// not block a transfer on another.
package limits
