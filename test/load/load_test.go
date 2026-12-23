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
	"bytes"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

func TestParsePoints(t *testing.T) {
	got, err := parsePoints("100,1k,5k,10k,20k")
	if err != nil {
		t.Fatal(err)
	}
	want := []int{100, 1000, 5000, 10000, 20000}
	if len(got) != len(want) {
		t.Fatalf("%v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("point %d = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestParseCPUTicks(t *testing.T) {
	// field 14 (utime) is 10 and field 15 (stime) is 20. Field 3 is the first token after comm.
	line := "1 (rta load) S 0 0 0 0 0 0 0 0 0 0 10 20"
	ticks, err := parseCPUTicks(line)
	if err != nil {
		t.Fatal(err)
	}
	if ticks != 30 {
		t.Fatalf("ticks %d", ticks)
	}
}

func TestParseRSS(t *testing.T) {
	got, err := parseRSS("Name:\trta\nVmRSS:\t  2048 kB\nVmSize:\t 4096 kB\n")
	if err != nil {
		t.Fatal(err)
	}
	if got != 2048*1024 {
		t.Fatalf("rss %d", got)
	}
}

func TestParseMetricsQuantile(t *testing.T) {
	text := `
# TYPE rta_queue_wait_seconds histogram
rta_queue_wait_seconds_bucket{lane="normal",le="0.1"} 0
rta_queue_wait_seconds_bucket{lane="normal",le="1"} 10
rta_queue_wait_seconds_bucket{lane="normal",le="+Inf"} 10
rta_queue_wait_seconds_sum{lane="normal"} 5
rta_queue_wait_seconds_count{lane="normal"} 10
rta_transfers_active{lane="normal"} 4
rta_transfers_active{lane="low"} 1
rta_tls_handshakes_total{host="https://127.0.0.1:9",resumed="true"} 3
rta_token_refresh_seconds_bucket{le="0.01"} 2
rta_token_refresh_seconds_sum 0.01
rta_token_refresh_seconds_count 2
`
	snap := parseMetrics(text)
	if snap.gauges["rta_transfers_active"] != 5 {
		t.Fatalf("active %v", snap.gauges["rta_transfers_active"])
	}
	if snap.gauges[`rta_tls_handshakes_total{host=https://127.0.0.1:9,resumed=true}`] != 3 {
		t.Fatalf("handshake key missing: %v", snap.gauges)
	}
	if sumResumed(snap.gauges) != 3 {
		t.Fatalf("resumed sum %v", sumResumed(snap.gauges))
	}
	h := snap.histograms["rta_queue_wait_seconds"]
	if h.count != 10 || h.sum != 5 {
		t.Fatalf("hist %+v", h)
	}
	if q := quantile(0.5, h); q < 0.1 || q > 1 {
		t.Fatalf("p50 %v", q)
	}
	if snap.histograms["rta_token_refresh_seconds"].count != 2 {
		t.Fatalf("token hist %+v", snap.histograms["rta_token_refresh_seconds"])
	}
	delta := subHist(h, histogram{buckets: []sample{{le: 0.1, count: 0}, {le: 1, count: 4}, {le: math.Inf(1), count: 4}}, count: 4, sum: 2})
	if delta.count != 6 {
		t.Fatalf("delta count %v", delta.count)
	}
}

func TestIDsAndJob(t *testing.T) {
	ids, err := newIDs(3)
	if err != nil {
		t.Fatal(err)
	}
	if ids[0] == ids[1] || len(ids[0]) != 32 {
		t.Fatalf("%v", ids)
	}
	job, err := buildJob(jobSpec{
		id: ids[0], src: "https://127.0.0.1:9/src/a", dst: "https://127.0.0.1:9/hold/a",
		token: opaqueToken(), when: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := job.Validate(); err != nil {
		t.Fatal(err)
	}
	raw, err := msg.Encode(job)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := msg.ParseTransferJob(raw)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Options.TimeoutSeconds != 7200 {
		t.Fatalf("timeout_s %d", parsed.Options.TimeoutSeconds)
	}
	if _, err := perfmarker.Parse(bytes.NewReader([]byte(markerBlock(1_700_000_000, 1024)+"success: Created\n")), nil); err != nil {
		t.Fatal(err)
	}
}

func TestAgentYAMLParses(t *testing.T) {
	dir := t.TempDir()
	text := agentYAML([]string{"nats://127.0.0.1:4222"}, dir, 20000, "127.0.0.1:19464")
	cfg, err := config.Parse([]byte(text), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.MaxActive != 20000 || cfg.JetStream.Consumer.MaxAckPending != 20000 {
		t.Fatalf("max %d ack %d", cfg.Agent.MaxActive, cfg.JetStream.Consumer.MaxAckPending)
	}
	if cfg.HTTP.SessionCacheSize != config.Defaults().HTTP.SessionCacheSize {
		t.Fatalf("session cache %d", cfg.HTTP.SessionCacheSize)
	}
}

func TestAgentFileScaleFields(t *testing.T) {
	dir := t.TempDir()
	text := agentFile(agentSpec{
		servers: []string{"nats://127.0.0.1:4222"}, caDir: dir, id: "rta-scale-1",
		maxActive: 200, holding: 200, ackPending: 800, metrics: "127.0.0.1:19465",
		drain: "15s", perLink: 50,
	})
	cfg, err := config.Parse([]byte(text), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.ID != "rta-scale-1" || cfg.Agent.MaxActive != 200 {
		t.Fatalf("id %s max %d", cfg.Agent.ID, cfg.Agent.MaxActive)
	}
	if time.Duration(cfg.Agent.DrainTimeout) != 15*time.Second {
		t.Fatalf("drain %s", time.Duration(cfg.Agent.DrainTimeout))
	}
	if cfg.Limits.PerLink != 50 {
		t.Fatalf("per_link %d", cfg.Limits.PerLink)
	}
}

func TestRecommendKeepsDefaultInsideRange(t *testing.T) {
	// CPU climbs fast enough that one extra core of budget lands near 2000.
	s := &Study{Ladder: []Point{
		{Target: 100, Reached: 100, Stable: true, Agent: ResourceSummary{CPUMedian: 0.1, RSSMedian: 50 << 20}},
		{Target: 10000, Reached: 10000, Stable: true, Agent: ResourceSummary{CPUMedian: 3.5, RSSMedian: 2 << 30}},
	}}
	got := recommend(s)
	if got.MaxActive != 2000 || got.ChangeDefaults {
		t.Fatalf("max_active %d change %v notes %v", got.MaxActive, got.ChangeDefaults, got.Notes)
	}
	text := renderReport(s)
	if !strings.Contains(text, "50.0") {
		t.Fatalf("report dropped the measured RSS:\n%s", text)
	}
}

func TestRecommendRaisesWhenCheap(t *testing.T) {
	s := &Study{Ladder: []Point{
		{Target: 100, Reached: 100, Stable: true, Agent: ResourceSummary{CPUMedian: 0.02, RSSMedian: 40 << 20}},
		{Target: 20000, Reached: 20000, Stable: true, Agent: ResourceSummary{CPUMedian: 0.4, RSSMedian: 400 << 20}},
	}}
	got := recommend(s)
	if !got.ChangeDefaults || got.MaxActive != 20000 {
		t.Fatalf("%+v", got)
	}
}

func TestPeakOf(t *testing.T) {
	peak, reason := peakOf([]Point{{Target: 100, Stable: true}, {Target: 1000, Stable: false, Reason: "reached 10 of 1000"}})
	if peak != 100 || !strings.Contains(reason, "reached 10") {
		t.Fatalf("peak %d reason %s", peak, reason)
	}
}

func TestClusterReady(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	cl, err := startCluster(t.Context(), t.TempDir(), "", 16<<20, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.close)
	if err := cl.waitReady(t.Context()); err != nil {
		t.Fatal(err)
	}
	view, err := fetchJSZ(t.Context(), cl.monitorAddr(0))
	if err != nil {
		t.Fatal(err)
	}
	if view.ClusterSize != 3 || view.Leader == "" {
		t.Fatalf("%+v", view)
	}
}
