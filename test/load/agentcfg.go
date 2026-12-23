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
	return agentFile(agentSpec{
		servers:    servers,
		caDir:      caDir,
		id:         "rta-load",
		maxActive:  maxActive,
		holding:    maxActive,
		ackPending: maxActive,
		metrics:    metrics,
	})
}

// agentSpec is one replica in the scale study. Drain and per-link are
// set only when the phase needs them; zero keeps the process default.
type agentSpec struct {
	servers    []string
	caDir      string
	id         string
	maxActive  int
	holding    int
	ackPending int
	metrics    string
	drain      string
	perLink    int
	perHost    int
	heartbeat  string
}

func agentFile(spec agentSpec) string {
	var b strings.Builder
	b.WriteString("nats:\n  servers:\n")
	for _, s := range spec.servers {
		b.WriteString("    - ")
		b.WriteString(s)
		b.WriteByte('\n')
	}
	b.WriteString("agent:\n  id: ")
	b.WriteString(spec.id)
	b.WriteString("\n  max_active: ")
	b.WriteString(strconv.Itoa(spec.maxActive))
	if spec.drain != "" {
		b.WriteString("\n  drain_timeout: ")
		b.WriteString(spec.drain)
	}
	if spec.heartbeat != "" {
		b.WriteString("\n  heartbeat_interval: ")
		b.WriteString(spec.heartbeat)
	}
	b.WriteString("\nlimits:\n  holding_queue: ")
	b.WriteString(strconv.Itoa(spec.holding))
	if spec.perHost > 0 {
		b.WriteString("\n  per_host: ")
		b.WriteString(strconv.Itoa(spec.perHost))
	}
	if spec.perLink > 0 {
		b.WriteString("\n  per_link: ")
		b.WriteString(strconv.Itoa(spec.perLink))
	}
	b.WriteString("\nhttp:\n  ca_path: ")
	b.WriteString(spec.caDir)
	b.WriteString("\nmetrics:\n  enabled: true\n  listen: ")
	b.WriteString(spec.metrics)
	b.WriteString("\njetstream:\n  consumer:\n    max_ack_pending: ")
	b.WriteString(strconv.Itoa(spec.ackPending))
	b.WriteByte('\n')
	return b.String()
}
