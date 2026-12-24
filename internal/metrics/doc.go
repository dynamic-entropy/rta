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

// Package metrics is the Prometheus registry for one agent process.
//
// Each Set owns a private registry, so tests and a second agent in the
// same process do not share series with the global default registry.
// The registry also exports the standard Go runtime and process
// collectors (go_* and process_*) next to the rta_* series.
// The listener is not started here. The process starts it only when
// metrics.enabled is set, and it serves nothing but /metrics.
//
// Link series use src_rse and dst_rse. AggregateLinks blanks src_rse
// so a large source fan-in keeps one series per destination. Site
// throughput uses site and direction (in, out, total). Labels are
// RSE names, lanes, hosts, and short result classes. A bearer
// token, a transfer id, or a full object URL is never a label.
package metrics
