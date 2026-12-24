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
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/httpclient"
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
	"github.com/dynamic-entropy/rta/internal/queue/jetstream"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

const markerRate = 10_000_000.0

func TestScrapeReportsTheMetricSet(t *testing.T) {
	ns := startMetricsNATS(t)
	ch := storageSignals{
		cancelReady: make(chan struct{}),
		markerReady: make(chan struct{}),
		markerHold:  make(chan struct{}),
	}
	srv := metricsStorage(t, ch)
	cfg := metricsConfig(t, ns, trustCert(t, srv.Certificate()))
	if _, err := jetstream.Init(t.Context(), cfg, jetstream.Options{}); err != nil {
		t.Fatal(err)
	}
	broker, err := jetstream.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := broker.Close(); err != nil {
			t.Errorf("broker: %v", err)
		}
	})
	broker.SetTokenHandler(func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error) {
		exp := time.Now().Add(2 * time.Hour).Unix()
		return msg.NewTokenReply(metricsJWT(exp), exp)
	})

	set := metrics.New(metrics.Options{})
	listener, err := metrics.Listen(t.Context(), "127.0.0.1:0", set)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := listener.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("metrics: %v", err)
		}
	})
	httpc, err := httpclient.New(*cfg, httpclient.WithObserver(set))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(httpc.Close)
	eng, err := tpc.New(httpc, cfg.Timeouts, tpc.WithStall(set.Stall), tpc.WithMetadataTimeout(time.Duration(cfg.HTTP.MetadataTimeout)), tpc.WithChecksumTimeout(time.Duration(cfg.HTTP.ChecksumTimeout)))
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := token.New(broker, token.Settings{
		Margin:  time.Second,
		Timeout: time.Second,
		Retries: 1,
		Observe: set.TokenRefresh,
	})
	if err != nil {
		t.Fatal(err)
	}
	exec, err := NewTPC(eng, tokens, *cfg, nil, WithTPCMetrics(set))
	if err != nil {
		t.Fatal(err)
	}
	sup, err := New(*cfg, broker, exec, WithMetrics(set), withQueuePoll(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- sup.Run(runCtx) }()
	t.Cleanup(func() {
		cancelRun()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("run: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("supervisor did not stop")
		}
	})

	short := msg.Secret(metricsJWT(time.Now().Add(time.Second).Unix()))
	publish := func(id, path string) {
		t.Helper()
		job := storageJob(t, id, msg.LaneNormal, srv.URL+"/src", srv.URL+path, []byte("0123456789"), "")
		job.Options.StrictCopy = true
		job.Options.CleanupOnFailure = false
		job.Destination.Token = short
		if err := broker.PublishJob(t.Context(), job); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}

	publish("job-done", "/done")
	waitTerminal(t, broker, "job-done", stateDone)
	publish("job-fail", "/fail")
	waitTerminal(t, broker, "job-fail", stateFailed)
	publish("job-stall", "/stall")
	waitTerminal(t, broker, "job-stall", stateFailed)

	publish("job-cancel", "/cancel")
	waitSignal(t, ch.cancelReady, "cancel did not reach COPY")
	cancelMsg, err := msg.NewCancel(&msg.Cancel{
		TransferID: "job-cancel",
		RequestID:  requestID,
		Reason:     "rule deleted",
		IssuedAt:   time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := broker.PutCancel(t.Context(), cancelMsg); err != nil {
		t.Fatal(err)
	}
	waitTerminal(t, broker, "job-cancel", stateCanceled)

	publish("job-marker", "/marker")
	waitSignal(t, ch.markerReady, "markers were not delivered")
	publish("job-hold", "/hold")
	publish("job-extra", "/extra")
	waitGauge(t, set, "rta_holding_queue_jobs", map[string]string{"lane": "normal"}, 1)
	waitGauge(t, set, "rta_queue_pending", map[string]string{"lane": "normal"}, 1)
	waitCounter(t, set, "rta_lease_extensions_total", nil, 1)

	other := httpGetStatus(t, "http://"+listener.Addr()+"/healthz")
	if other != http.StatusNotFound {
		t.Fatalf("/healthz status %d", other)
	}
	body := httpGetBody(t, "http://"+listener.Addr()+"/metrics")
	fams := parseExposition(t, body)
	for _, name := range metricNames {
		if _, ok := fams[name]; !ok {
			t.Fatalf("scrape missing %s\n%s", name, body)
		}
	}
	assertLabels(t, fams)

	link := gaugeOf(t, fams, "rta_link_throughput_bytes_per_second", map[string]string{
		"src_rse": "SITE_A_DATADISK",
		"dst_rse": "SITE_B_DATADISK",
	})
	total := gaugeOf(t, fams, "rta_throughput_bytes_per_second", nil)
	if math.Abs(link-markerRate)/markerRate > 0.10 {
		t.Fatalf("link throughput %v, want within 10%% of %v", link, markerRate)
	}
	if math.Abs(total-link) > 1 {
		t.Fatalf("total %v link %v", total, link)
	}
	if got := counterOf(t, fams, "rta_bytes_transferred_total", map[string]string{
		"src_rse": "SITE_A_DATADISK",
		"dst_rse": "SITE_B_DATADISK",
		"lane":    "normal",
	}); got != markerBytes+doneBytes {
		t.Fatalf("bytes %v want %v", got, markerBytes+doneBytes)
	}
	if got := gaugeOf(t, fams, "rta_transfers_active", map[string]string{"lane": "normal"}); got < 1 {
		t.Fatalf("active %v", got)
	}
	if got := gaugeOf(t, fams, "rta_queue_ack_pending", map[string]string{"lane": "normal"}); got < 1 {
		t.Fatalf("ack pending %v", got)
	}
	if got := counterOf(t, fams, "rta_transfers_finished_total", map[string]string{
		"state": "DONE", "error_class": "", "lane": "normal",
	}); got < 1 {
		t.Fatalf("done %v", got)
	}
	if got := counterOf(t, fams, "rta_transfers_finished_total", map[string]string{
		"state": "FAILED", "error_class": "EIO", "lane": "normal",
	}); got < 1 {
		t.Fatalf("failed %v", got)
	}
	if got := counterOf(t, fams, "rta_transfers_finished_total", map[string]string{
		"state": "FAILED", "error_class": "STALLED", "lane": "normal",
	}); got < 1 {
		t.Fatalf("stalled result %v", got)
	}
	if got := counterOf(t, fams, "rta_transfers_finished_total", map[string]string{
		"state": "CANCELED", "error_class": "", "lane": "normal",
	}); got < 1 {
		t.Fatalf("canceled %v", got)
	}
	if got := counterOf(t, fams, "rta_cancels_applied_total", map[string]string{"phase": "copy"}); got < 1 {
		t.Fatalf("cancel applied %v", got)
	}
	if got := counterOf(t, fams, "rta_cancels_received_total", nil); got < 1 {
		t.Fatalf("cancels received %v", got)
	}
	if got := counterOf(t, fams, "rta_token_refresh_total", map[string]string{"result": "ok"}); got < 1 {
		t.Fatalf("token refresh %v", got)
	}
	if got := counterOf(t, fams, "rta_stalls_total", map[string]string{"kind": "marker_idle"}); got < 1 {
		t.Fatalf("stalls %v", got)
	}
	if got := counterOf(t, fams, "rta_http_conn_reused_total", nil); got < 1 {
		t.Fatalf("reused %v", got)
	}
	if got := counterOf(t, fams, "rta_tls_handshakes_total", nil); got < 1 {
		t.Fatalf("handshakes %v", got)
	}
	if histCount(t, fams, "rta_transfer_duration_seconds") < 1 || histCount(t, fams, "rta_transfer_size_bytes") < 1 || histCount(t, fams, "rta_queue_wait_seconds") < 1 || histCount(t, fams, "rta_token_refresh_seconds") < 1 {
		t.Fatal("a histogram has no samples")
	}

	waitSignal(t, ch.markerHold, "marker copy did not stay open")
	waitTerminal(t, broker, "job-marker", stateDone)
	waitTerminal(t, broker, "job-hold", stateDone)
}

type storageSignals struct {
	cancelReady chan struct{}
	markerReady chan struct{}
	markerHold  chan struct{}
}

func metricsStorage(t *testing.T, ch storageSignals) *fakestorage.Server {
	t.Helper()
	// Timestamps are a minute ahead and one second apart. The parser
	// keeps whole seconds, so a 100ms gap would collapse, and a future
	// stamp keeps the scrape from decaying the average.
	base := time.Now().Add(time.Minute)
	blocks := make([]fakestorage.Marker, markerCount)
	for i := range blocks {
		blocks[i] = fakestorage.Marker{
			Time:   base.Add(time.Duration(i) * time.Second),
			Bytes:  int64(i+1) * 10_000_000,
			Remote: "tcp:192.0.2.10:443",
		}
	}
	return fakestorage.New(t, fakestorage.TLS(),
		fakestorage.Copy("/done", fakestorage.Created()),
		fakestorage.Copy("/fail", fakestorage.Status(http.StatusInternalServerError, "backend down")),
		fakestorage.Copy("/stall", fakestorage.Accepted(), fakestorage.Delay(3*time.Second), fakestorage.Success()),
		fakestorage.Copy("/cancel", fakestorage.Accepted(), fakestorage.Signal(ch.cancelReady), fakestorage.Stall()),
		fakestorage.Copy("/marker",
			fakestorage.Accepted(),
			fakestorage.Markers(0, blocks...),
			fakestorage.Signal(ch.markerReady),
			fakestorage.Signal(ch.markerHold),
			fakestorage.Success(),
		),
		fakestorage.Copy("/hold", fakestorage.Created()),
		fakestorage.Copy("/extra", fakestorage.Created()),
	)
}

const (
	markerCount = 40
	markerBytes = markerCount * 10_000_000
	// doneBytes is the job-done file. That COPY is a synchronous 201
	// with no performance marker, so the completed size is counted
	// when the transfer finishes.
	doneBytes = 10
)

var metricNames = []string{
	"rta_transfers_active",
	"rta_link_transfers_active",
	"rta_bytes_transferred_total",
	"rta_link_throughput_bytes_per_second",
	"rta_throughput_bytes_per_second",
	"rta_transfers_finished_total",
	"rta_transfer_duration_seconds",
	"rta_transfer_size_bytes",
	"rta_queue_pending",
	"rta_queue_ack_pending",
	"rta_queue_wait_seconds",
	"rta_lease_extensions_total",
	"rta_lease_lost_total",
	"rta_cancels_received_total",
	"rta_cancels_applied_total",
	"rta_token_refresh_total",
	"rta_token_refresh_seconds",
	"rta_http_conns_open",
	"rta_http_conns_idle",
	"rta_http_conn_reused_total",
	"rta_tls_handshakes_total",
	"rta_stalls_total",
	"rta_holding_queue_jobs",
	"rta_site_throughput_bytes_per_second",
}

func assertLabels(t *testing.T, fams map[string]*dto.MetricFamily) {
	t.Helper()
	want := map[string][]string{
		"rta_transfers_active":                 {"lane"},
		"rta_link_transfers_active":            {"src_rse", "dst_rse"},
		"rta_bytes_transferred_total":          {"src_rse", "dst_rse", "lane"},
		"rta_link_throughput_bytes_per_second": {"src_rse", "dst_rse"},
		"rta_throughput_bytes_per_second":      {},
		"rta_transfers_finished_total":         {"state", "error_class", "lane"},
		"rta_transfer_duration_seconds":        {"lane", "state"},
		"rta_transfer_size_bytes":              {},
		"rta_queue_pending":                    {"lane"},
		"rta_queue_ack_pending":                {"lane"},
		"rta_queue_wait_seconds":               {"lane"},
		"rta_lease_extensions_total":           {},
		"rta_lease_lost_total":                 {},
		"rta_cancels_received_total":           {},
		"rta_cancels_applied_total":            {"phase"},
		"rta_token_refresh_total":              {"result"},
		"rta_token_refresh_seconds":            {},
		"rta_http_conns_open":                  {"host"},
		"rta_http_conns_idle":                  {"host"},
		"rta_http_conn_reused_total":           {"host"},
		"rta_tls_handshakes_total":             {"host", "resumed"},
		"rta_stalls_total":                     {"kind"},
		"rta_holding_queue_jobs":               {"lane"},
		"rta_site_throughput_bytes_per_second": {"site", "direction"},
	}
	for name, labels := range want {
		fam := fams[name]
		if len(fam.GetMetric()) == 0 {
			t.Fatalf("%s has no series", name)
		}
		got := map[string]struct{}{}
		for _, label := range fam.GetMetric()[0].GetLabel() {
			got[label.GetName()] = struct{}{}
		}
		if len(got) != len(labels) {
			t.Fatalf("%s labels %v, want %v", name, got, labels)
		}
		for _, label := range labels {
			if _, ok := got[label]; !ok {
				t.Fatalf("%s missing label %s in %v", name, label, got)
			}
		}
	}
}

func metricsConfig(t *testing.T, ns *server.Server, caPath string) *config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{ns.ClientURL()}
	cfg.JetStream.Replicas = 1
	cfg.Agent.ID = "rta-test"
	cfg.Agent.MaxActive = 10
	cfg.Agent.FetchBatch = 1
	cfg.Agent.HeartbeatInterval = config.Duration(time.Second)
	cfg.Agent.DrainTimeout = config.Duration(time.Minute)
	cfg.Limits.PerLink = 1
	cfg.Limits.HoldingQueue = 1
	cfg.Timeouts.Base = config.Duration(30 * time.Second)
	cfg.Timeouts.MarkerIdle = config.Duration(time.Second)
	cfg.Timeouts.NoProgress = config.Duration(time.Second)
	cfg.HTTP.CAPath = caPath
	cfg.Token.Margin = config.Duration(time.Second)
	cfg.Token.RequestTimeout = config.Duration(time.Second)
	cfg.Metrics.Enabled = true
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return &cfg
}

func startMetricsNATS(t *testing.T) *server.Server {
	t.Helper()
	opts := &server.Options{
		ServerName: "rta-metrics",
		Host:       "127.0.0.1",
		Port:       -1,
		NoLog:      true,
		NoSigs:     true,
		JetStream:  true,
		StoreDir:   t.TempDir(),
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	ns.Start()
	t.Cleanup(func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats did not start")
	}
	return ns
}

func trustCert(t *testing.T, cert *x509.Certificate) string {
	t.Helper()
	if cert == nil {
		t.Fatal("nil certificate")
	}
	dir := t.TempDir()
	raw := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	if err := os.WriteFile(filepath.Join(dir, "01234567.0"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func metricsJWT(exp int64) string {
	enc := base64.RawURLEncoding.EncodeToString
	payload := `{"exp":` + strconv.FormatInt(exp, 10) + `}`
	return enc([]byte(`{"alg":"none"}`)) + "." + enc([]byte(payload)) + ".sig"
}

func waitTerminal(t *testing.T, broker *jetstream.Broker, id, state string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var last queue.State
	var lastErr error
	for time.Now().Before(deadline) {
		st, _, err := broker.GetState(t.Context(), id)
		last, lastErr = st, err
		if err == nil && st.State == state {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s state %+v err %v, want %s", id, last, lastErr, state)
}

func waitSignal(t *testing.T, ch <-chan struct{}, why string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(15 * time.Second):
		t.Fatal(why)
	}
}

func waitGauge(t *testing.T, set *metrics.Set, name string, labels map[string]string, least float64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var got float64
	for time.Now().Before(deadline) {
		fams, err := set.Gather()
		if err != nil {
			t.Fatal(err)
		}
		got = gaugeOf(t, indexFamilies(fams), name, labels)
		if got >= least {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s %v = %v, want >= %v", name, labels, got, least)
}

func waitCounter(t *testing.T, set *metrics.Set, name string, labels map[string]string, least float64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var got float64
	for time.Now().Before(deadline) {
		fams, err := set.Gather()
		if err != nil {
			t.Fatal(err)
		}
		got = counterOf(t, indexFamilies(fams), name, labels)
		if got >= least {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s %v = %v, want >= %v", name, labels, got, least)
}

func httpGetStatus(t *testing.T, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func httpGetBody(t *testing.T, url string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "text/plain; version=0.0.4")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	buf, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d\n%s", resp.StatusCode, buf)
	}
	return string(buf)
}

func parseExposition(t *testing.T, body string) map[string]*dto.MetricFamily {
	t.Helper()
	p := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := p.TextToMetricFamilies(strings.NewReader(body))
	if err != nil {
		t.Fatalf("parse: %v\n%s", err, body)
	}
	return fams
}

func indexFamilies(fams []*dto.MetricFamily) map[string]*dto.MetricFamily {
	out := make(map[string]*dto.MetricFamily, len(fams))
	for _, fam := range fams {
		out[fam.GetName()] = fam
	}
	return out
}

func gaugeOf(t *testing.T, fams map[string]*dto.MetricFamily, name string, labels map[string]string) float64 {
	t.Helper()
	m, ok := findMetric(fams[name], labels)
	if !ok {
		return 0
	}
	return m.GetGauge().GetValue()
}

func counterOf(t *testing.T, fams map[string]*dto.MetricFamily, name string, labels map[string]string) float64 {
	t.Helper()
	if labels == nil {
		var sum float64
		for _, m := range fams[name].GetMetric() {
			sum += m.GetCounter().GetValue()
		}
		return sum
	}
	m, ok := findMetric(fams[name], labels)
	if !ok {
		return 0
	}
	return m.GetCounter().GetValue()
}

func histCount(t *testing.T, fams map[string]*dto.MetricFamily, name string) uint64 {
	t.Helper()
	var n uint64
	for _, m := range fams[name].GetMetric() {
		n += m.GetHistogram().GetSampleCount()
	}
	return n
}

func findMetric(fam *dto.MetricFamily, labels map[string]string) (*dto.Metric, bool) {
	if fam == nil {
		return nil, false
	}
	for _, m := range fam.GetMetric() {
		if metricLabels(m, labels) {
			return m, true
		}
	}
	return nil, false
}

func metricLabels(m *dto.Metric, want map[string]string) bool {
	if len(want) == 0 {
		return true
	}
	got := map[string]string{}
	for _, label := range m.GetLabel() {
		got[label.GetName()] = label.GetValue()
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}
