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
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

const shortTransferBytes = 16 << 20

func TestShortTransferCountsFinalBytes(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Path:   "/dst/f",
			Loop:   true,
			Steps: []fakestorage.Step{
				fakestorage.Accepted(),
				fakestorage.Success(),
			},
		}),
	)
	exec, set := metricsTPC(t, srv)
	const n = 4
	var resultBytes int64
	for i := range n {
		job := storageJob(t, "job-short-"+strconv.Itoa(i), msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, shortTransferBytes), "")
		job.Sources[0].RSE = "SRC1"
		job.Destination.RSE = "DST"
		job.Options.StrictCopy = true
		job.Options.CreateParent = false
		got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
		if err != nil {
			t.Fatal(err)
		}
		if got.State != msg.StatusDone {
			t.Fatalf("state %s error %+v", got.State, got.Error)
		}
		if got.Bytes != shortTransferBytes {
			t.Fatalf("result bytes %d, want %d", got.Bytes, shortTransferBytes)
		}
		resultBytes += got.Bytes
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	t.Logf("short transfers=%d result_bytes=%d rta_bytes_transferred_total=%v", n, resultBytes, counter)
	if counter != float64(resultBytes) {
		t.Fatalf("rta_bytes_transferred_total %v, want %d", counter, resultBytes)
	}
}

func TestMarkerTransferDoesNotDoubleCount(t *testing.T) {
	base := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: base, Bytes: int64(markerPartial), Remote: "tcp:192.0.2.10:443"},
				fakestorage.Marker{Time: base.Add(time.Second), Bytes: int64(markerFull), Remote: "tcp:192.0.2.10:443"},
			),
			fakestorage.Success(),
		),
	)
	exec, set := metricsTPC(t, srv)
	job := storageJob(t, "job-marked", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, int(markerFull)), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusDone || got.Bytes != int64(markerFull) {
		t.Fatalf("result state %s bytes %d", got.State, got.Bytes)
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	t.Logf("marker transfer result_bytes=%d rta_bytes_transferred_total=%v", got.Bytes, counter)
	if counter != markerFull {
		t.Fatalf("rta_bytes_transferred_total %v, want %v", counter, markerFull)
	}
}

func TestPartialMarkerSuccessKeepsMarkerTotal(t *testing.T) {
	base := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: base, Bytes: int64(markerPartial), Remote: "tcp:192.0.2.10:443"},
			),
			fakestorage.Success(),
		),
	)
	exec, set := metricsTPC(t, srv)
	job := storageJob(t, "job-partial", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, int(markerFull)), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusDone {
		t.Fatalf("state %s error %+v", got.State, got.Error)
	}
	if got.Bytes != int64(markerFull) {
		t.Fatalf("result bytes %d, want file size %d", got.Bytes, int64(markerFull))
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	t.Logf("partial-marker transfer result_bytes=%d rta_bytes_transferred_total=%v", got.Bytes, counter)
	if counter != markerFull {
		t.Fatalf("rta_bytes_transferred_total %v, want %v", counter, markerFull)
	}
}

func TestMarkedTransferCreditsBytesAfterLastMarker(t *testing.T) {
	const fileSize = 10_000_000
	const lastMarker = 9_800_000
	base := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: base, Bytes: 4_000_000, Remote: "tcp:192.0.2.10:443"},
				fakestorage.Marker{Time: base.Add(time.Second), Bytes: lastMarker, Remote: "tcp:192.0.2.10:443"},
			),
			fakestorage.Success(),
		),
	)
	exec, set := metricsTPC(t, srv)
	job := storageJob(t, "job-tail", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, fileSize), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusDone || got.Bytes != fileSize {
		t.Fatalf("result state %s bytes %d, want %d", got.State, got.Bytes, fileSize)
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	if counter != float64(fileSize) {
		t.Fatalf("rta_bytes_transferred_total %v, want %d", counter, fileSize)
	}
}

func TestFailedPartialMarkerDoesNotCreditFileSize(t *testing.T) {
	base := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Markers(0,
				fakestorage.Marker{Time: base, Bytes: int64(markerPartial), Remote: "tcp:192.0.2.10:443"},
			),
			fakestorage.Failure("disk full"),
		),
	)
	exec, set := metricsTPC(t, srv)
	job := storageJob(t, "job-fail-partial", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, int(markerFull)), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	job.Options.CleanupOnFailure = false
	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusFailed {
		t.Fatalf("state %s", got.State)
	}
	if got.Bytes != int64(markerPartial) {
		t.Fatalf("failed result bytes %d, want marker total %d", got.Bytes, int64(markerPartial))
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	if counter != markerPartial {
		t.Fatalf("failed transfer counted %v, want marker total %v", counter, markerPartial)
	}
}

func TestFailedShortTransferDoesNotCreditFileSize(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f",
			fakestorage.Accepted(),
			fakestorage.Failure("disk full"),
		),
	)
	exec, set := metricsTPC(t, srv)
	job := storageJob(t, "job-fail-short", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, shortTransferBytes), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	job.Options.CleanupOnFailure = false
	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusFailed {
		t.Fatalf("state %s", got.State)
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	if counter != 0 {
		t.Fatalf("failed short transfer counted %v bytes", counter)
	}
}

func TestSyncCopyCountsFileSize(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/dst/f", fakestorage.Created()),
	)
	exec, set := metricsTPC(t, srv)
	job := storageJob(t, "job-sync", msg.LaneNormal, srv.URL+"/src/f", srv.URL+"/dst/f", make([]byte, shortTransferBytes), "")
	job.Sources[0].RSE = "SRC1"
	job.Destination.RSE = "DST"
	job.Options.StrictCopy = true
	job.Options.CreateParent = false
	got, err := exec.Execute(t.Context(), Assignment{Job: job, Delivery: 1, AgentID: "rta-test"})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != msg.StatusDone || got.Bytes != shortTransferBytes {
		t.Fatalf("result state %s bytes %d", got.State, got.Bytes)
	}
	counter := counterOf(t, gatherSet(t, set), "rta_bytes_transferred_total", byteLabels("SRC1"))
	t.Logf("sync copy result_bytes=%d rta_bytes_transferred_total=%v", got.Bytes, counter)
	if counter != float64(shortTransferBytes) {
		t.Fatalf("rta_bytes_transferred_total %v, want %d", counter, shortTransferBytes)
	}
}

func metricsTPC(t *testing.T, srv *fakestorage.Server) (*TPC, *metrics.Set) {
	t.Helper()
	cfg := testConfig(t)
	eng, err := tpc.New(srv.Client, cfg.Timeouts)
	if err != nil {
		t.Fatal(err)
	}
	set := metrics.New(metrics.Options{})
	exec, err := NewTPC(eng, mustTokens(t, discardBroker(t)), *cfg, slog.New(slog.DiscardHandler), WithTPCMetrics(set))
	if err != nil {
		t.Fatal(err)
	}
	return exec, set
}
