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

package agent

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue/memq"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

const (
	markerPartial = 4_000_000.0
	markerFull    = 9_000_000.0
	markerBoth    = markerPartial + markerFull
)

func TestMultiSourceMarkersFollowTheActiveRSE(t *testing.T) {
	t.Run("per source", func(t *testing.T) {
		testMultiSourceMarkers(t, false)
	})
	t.Run("aggregate", func(t *testing.T) {
		testMultiSourceMarkers(t, true)
	})
}

func testMultiSourceMarkers(t *testing.T, aggregate bool) {
	t.Helper()
	base := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	release := make(chan struct{})
	var once sync.Once
	letGo := func() { once.Do(func() { close(release) }) }
	copier := &scriptCopy{
		base:    base,
		started: make(chan struct{}, 1),
		release: release,
	}
	set := metrics.New(metrics.Options{
		AggregateLinks: aggregate,
		Now:            func() time.Time { return base },
	})
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	exec, err := openTPC(copier, mustTokens(t, q), *cfg, slog.New(slog.DiscardHandler), WithTPCMetrics(set))
	if err != nil {
		t.Fatal(err)
	}
	sup, err := New(*cfg, q, exec, WithMetrics(set))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	run := &agentRun{t: t, q: q, cancel: cancel, errCh: make(chan error, 1)}
	go func() { run.errCh <- sup.Run(ctx) }()
	t.Cleanup(func() {
		letGo()
		run.stop()
	})

	job := multiSourceJob(t)
	run.publish(t, job)

	select {
	case <-copier.started:
	case <-time.After(10 * time.Second):
		t.Fatal("source 2 did not start")
	}

	src := "SRC1"
	if aggregate {
		src = ""
	}
	if aggregate {
		assertNoSourceLabel(t, set, "SRC1")
		assertNoSourceLabel(t, set, "SRC2")
		if got := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("")); got != markerBoth {
			t.Fatalf("aggregate bytes %v, want %v", got, markerBoth)
		}
		if got := gaugeOf(t, gatherSet(t, set), "rta_link_transfers_active", rseLabels("")); got != 1 {
			t.Fatalf("aggregate active %v", got)
		}
		if got := gaugeOf(t, gatherSet(t, set), "rta_link_throughput_bytes_per_second", rseLabels("")); got <= 0 {
			t.Fatalf("aggregate throughput %v", got)
		}
	} else {
		fams := gatherSet(t, set)
		if got := counterOf(t, fams, "rta_bytes_transferred_total", byteLabels("SRC1")); got != markerPartial {
			t.Fatalf("SRC1 bytes %v, want %v", got, markerPartial)
		}
		if got := counterOf(t, fams, "rta_bytes_transferred_total", byteLabels("SRC2")); got != markerFull {
			t.Fatalf("SRC2 bytes %v, want %v", got, markerFull)
		}
		if got := counterOf(t, fams, "rta_bytes_transferred_total", nil); got != markerBoth {
			t.Fatalf("total bytes %v, want %v", got, markerBoth)
		}
		if got := gaugeOf(t, fams, "rta_link_transfers_active", rseLabels("SRC2")); got != 1 {
			t.Fatalf("SRC2 active %v", got)
		}
		if got := gaugeOf(t, fams, "rta_link_transfers_active", rseLabels("SRC1")); got != 0 {
			t.Fatalf("SRC1 active %v", got)
		}
		if got := gaugeOf(t, fams, "rta_link_throughput_bytes_per_second", rseLabels("SRC1")); got <= 0 {
			t.Fatalf("SRC1 throughput %v", got)
		}
		if got := gaugeOf(t, fams, "rta_link_throughput_bytes_per_second", rseLabels("SRC2")); got <= 0 {
			t.Fatalf("SRC2 throughput %v", got)
		}
	}

	letGo()
	got := run.waitResults(t, 1)[0]
	if got.State != msg.StatusDone || got.CopyModeUsed != msg.CopyPull || got.SourceURLUsed != job.Sources[1].URL {
		t.Fatalf("result state %s mode %s source %s", got.State, got.CopyModeUsed, got.SourceURLUsed)
	}
	if gaugeOf(t, gatherSet(t, set), "rta_link_transfers_active", rseLabels(src)) != 0 {
		t.Fatal("active link was not cleared")
	}
	if !aggregate {
		if gaugeOf(t, gatherSet(t, set), "rta_link_transfers_active", rseLabels("SRC1")) != 0 {
			t.Fatal("SRC1 link was not cleared")
		}
		if gaugeOf(t, gatherSet(t, set), "rta_link_transfers_active", rseLabels("SRC2")) != 0 {
			t.Fatal("SRC2 link was not cleared")
		}
	}

	// A cursor left behind would still sit on the previous watermark, so
	// this sample would add nothing. A fresh cursor counts the whole value.
	probe := set.Marker(job.TransferID, "OTHER", "DST", "normal")
	probe(int64(markerFull), base.Add(10*time.Second))
	if got := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", nil); got != markerBoth+markerFull {
		t.Fatalf("after EndMarker, probe bytes %v", got)
	}
	set.EndMarker(job.TransferID)
}

func TestPushFallbackResetsByteWatermark(t *testing.T) {
	base := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: base, Bytes: 1_000_000, Remote: "tcp:192.0.2.10:443"},
				fakestorage.Marker{Time: base.Add(time.Second), Bytes: int64(markerPartial), Remote: "tcp:192.0.2.10:443"},
			),
			fakestorage.Failure("unavailable"),
		),
		fakestorage.Copy("/src/f",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: base.Add(2 * time.Second), Bytes: int64(markerPartial), Remote: "tcp:192.0.2.11:443"},
				fakestorage.Marker{Time: base.Add(3 * time.Second), Bytes: int64(markerFull), Remote: "tcp:192.0.2.11:443"},
			),
			fakestorage.Success(),
		),
	)
	cfg := testConfig(t)
	q := memq.New(memq.Options{AckWait: time.Duration(cfg.JetStream.Consumer.AckWait)})
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	eng, err := tpc.New(srv.Client, cfg.Timeouts, tpc.WithMetadataTimeout(time.Duration(cfg.HTTP.MetadataTimeout)), tpc.WithChecksumTimeout(time.Duration(cfg.HTTP.ChecksumTimeout)))
	if err != nil {
		t.Fatal(err)
	}
	set := metrics.New(metrics.Options{Now: func() time.Time { return base }})
	exec, err := NewTPC(eng, mustTokens(t, q), *cfg, slog.New(slog.DiscardHandler), WithTPCMetrics(set))
	if err != nil {
		t.Fatal(err)
	}
	job := storageJob(t, "job-push-mark", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", []byte("0123456789"), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.CopyMode = msg.CopyPull
	job.Options.FallbackPush = true
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	job.Options.CleanupOnFailure = false

	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusDone || got.CopyModeUsed != msg.CopyPush || got.SourceURLUsed != job.Sources[0].URL {
		t.Fatalf("result state %s mode %s source %s", got.State, got.CopyModeUsed, got.SourceURLUsed)
	}
	fams := gatherSet(t, set)
	if n := counterOf(t, fams, "rta_bytes_transferred_total", byteLabels("SRC1")); n != markerBoth {
		t.Fatalf("bytes %v, want %v", n, markerBoth)
	}
	if n := gaugeOf(t, fams, "rta_link_throughput_bytes_per_second", rseLabels("SRC1")); n <= 0 {
		t.Fatalf("throughput %v", n)
	}
	probe := set.Marker(job.TransferID, "SRC1", "DST", "normal")
	probe(int64(markerFull), base.Add(10*time.Second))
	if n := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", nil); n != markerBoth+markerFull {
		t.Fatalf("watermark survived the attempt: probe total %v", n)
	}
	set.EndMarker(job.TransferID)
}

// scriptCopy emits partial markers and a recoverable SOURCE error, then
// holds the second source open so the active-link gauge can be read.
// A 202 failure from storage stays TRANSFER, so the real engine would
// not change source after those markers.
type scriptCopy struct {
	base    time.Time
	started chan struct{}
	release <-chan struct{}

	mu sync.Mutex
	n  int
}

func (s *scriptCopy) Transfer(ctx context.Context, job tpc.Job) (*tpc.Report, error) {
	s.mu.Lock()
	n := s.n
	s.n++
	s.mu.Unlock()
	if job.Copy.OnProgress == nil {
		return nil, errNoProgress
	}
	switch n {
	case 0:
		job.Copy.OnProgress(perfmarker.Progress{Bytes: 1_000_000, Time: s.base})
		job.Copy.OnProgress(perfmarker.Progress{Bytes: int64(markerPartial), Time: s.base.Add(time.Second)})
		terr, err := msg.NewTransferError(msg.ScopeSource, msg.PhaseTransfer, msg.CodeEIO, http.StatusBadGateway, true, "")
		if err != nil {
			return nil, err
		}
		return &tpc.Report{Outcome: &tpc.Outcome{Bytes: int64(markerPartial)}, Error: terr}, nil
	case 1:
		job.Copy.OnProgress(perfmarker.Progress{Bytes: int64(markerPartial), Time: s.base.Add(2 * time.Second)})
		job.Copy.OnProgress(perfmarker.Progress{Bytes: int64(markerFull), Time: s.base.Add(3 * time.Second)})
		select {
		case s.started <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &tpc.Report{Outcome: &tpc.Outcome{Bytes: int64(markerFull)}}, nil
	default:
		return nil, errExtraAttempt
	}
}

func (s *scriptCopy) DeleteDestination(context.Context, tpc.Job) {}

type markerErr string

func (e markerErr) Error() string { return string(e) }

const (
	errNoProgress   markerErr = "script copy: progress hook is nil"
	errExtraAttempt markerErr = "script copy: unexpected attempt"
)

func multiSourceJob(t *testing.T) *msg.TransferJob {
	t.Helper()
	job := testJob(t, "job-src", msg.LaneNormal)
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.CopyMode = msg.CopyPull
	job.Options.FallbackPush = false
	job.Options.ChecksumMode = msg.ChecksumNone
	job.Sources = append(job.Sources, msg.Endpoint{ //nolint:gosec // G101: fixture token, not a secret
		URL:   "davs://se3.example:443/atlas/file",
		RSE:   "SRC2",
		RSEID: "33333333-3333-4333-8333-333333333333",
		Token: "src-token-b",
	})
	return job
}

func gatherSet(t *testing.T, set *metrics.Set) map[string]*dto.MetricFamily {
	t.Helper()
	fams, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	return indexFamilies(fams)
}

func byteLabels(src string) map[string]string {
	return map[string]string{"src_rse": src, "dst_rse": "DST", "lane": "normal"}
}

func rseLabels(src string) map[string]string {
	return map[string]string{"src_rse": src, "dst_rse": "DST"}
}

func assertNoSourceLabel(t *testing.T, set *metrics.Set, src string) {
	t.Helper()
	fams := gatherSet(t, set)
	for _, name := range []string{
		"rta_bytes_transferred_total",
		"rta_link_throughput_bytes_per_second",
		"rta_link_transfers_active",
	} {
		fam := fams[name]
		if fam == nil {
			continue
		}
		for _, m := range fam.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "src_rse" && label.GetValue() == src {
					t.Fatalf("%s still has src_rse=%s", name, src)
				}
			}
		}
	}
}
