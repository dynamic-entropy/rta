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

package main

import (
	"strconv"
	"strings"
)

// agentYAML is the study config. Omitted fields keep config.Defaults,
// including session cache, timeouts, and lane weights. max_active is the
// ladder ceiling so the configured cap is not what saturates the replica.
func agentYAML(servers []string, caDir string, maxActive int, metrics string) string {
	var b strings.Builder
	b.WriteString("nats:\n  servers:\n")
	for _, s := range servers {
		b.WriteString("    - ")
		b.WriteString(s)
		b.WriteByte('\n')
	}
	b.WriteString("agent:\n  id: rta-load\n  max_active: ")
	b.WriteString(strconv.Itoa(maxActive))
	b.WriteString("\nlimits:\n  holding_queue: ")
	b.WriteString(strconv.Itoa(maxActive))
	b.WriteString("\nhttp:\n  ca_path: ")
	b.WriteString(caDir)
	b.WriteString("\nmetrics:\n  enabled: true\n  listen: ")
	b.WriteString(metrics)
	b.WriteString("\njetstream:\n  consumer:\n    max_ack_pending: ")
	b.WriteString(strconv.Itoa(maxActive))
	b.WriteByte('\n')
	return b.String()
}
