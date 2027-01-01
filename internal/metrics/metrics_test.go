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

package metrics

import (
	"bufio"
	"crypto/tls"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRegistriesStaySeparate(t *testing.T) {
	a := New(Options{})
	b := New(Options{})
	a.LeaseExtended()
	if got := counterValue(t, a, "rta_lease_extensions_total"); got != 1 {
		t.Fatalf("a extensions %v", got)
	}
	if got := counterValue(t, b, "rta_lease_extensions_total"); got != 0 {
		t.Fatalf("b extensions %v", got)
	}
}

func TestAggregateLinksBlanksSource(t *testing.T) {
	set := New(Options{AggregateLinks: true})
	sample := set.Marker("t-1", "SITE_A", "SITE_B", "normal")
	base := time.Unix(1_700_000_000, 0)
	sample(1_000_000, base)
	sample(2_000_000, base.Add(100*time.Millisecond))
	set.Sync(1, [3]float64{0, 1, 0}, [3]float64{}, []LinkN{{Src: "SITE_A", Dst: "SITE_B", N: 1}})

	fam := family(t, set, "rta_bytes_transferred_total")
	labels := labelMap(fam.GetMetric()[0])
	if labels["src_rse"] != "" || labels["dst_rse"] != "SITE_B" || labels["lane"] != "normal" {
		t.Fatalf("bytes labels %v", labels)
	}
	if got := fam.GetMetric()[0].GetCounter().GetValue(); got != 2_000_000 {
		t.Fatalf("bytes %v", got)
	}
	active := family(t, set, "rta_link_transfers_active")
	got := labelMap(active.GetMetric()[0])
	if got["src_rse"] != "" || got["dst_rse"] != "SITE_B" {
		t.Fatalf("link labels %v", got)
	}
	rate := family(t, set, "rta_link_throughput_bytes_per_second")
	rateLabels := labelMap(rate.GetMetric()[0])
	if rateLabels["src_rse"] != "" || rateLabels["dst_rse"] != "SITE_B" {
		t.Fatalf("throughput labels %v", rateLabels)
	}
}

func TestFinishBytesCountsATransferWithNoMarkers(t *testing.T) {
	set := New(Options{})
	set.FinishBytes("t-short", "SRC", "DST", "normal", 16<<20)
	if got := counterAt(t, set, "SRC", "normal"); got != 16<<20 {
		t.Fatalf("bytes %v", got)
	}
	set.FinishBytes("t-short", "SRC", "DST", "normal", 16<<20)
	if got := counterAt(t, set, "SRC", "normal"); got != 16<<20 {
		t.Fatalf("repeat finish counted twice: %v", got)
	}
	set.EndMarker("t-short")
}

func TestFinishBytesAddsOnlyTheUncountedRemainder(t *testing.T) {
	set := New(Options{})
	base := time.Unix(1_700_000_000, 0)
	sample := set.Marker("t-partial", "SRC", "DST", "high")
	sample(4_000_000, base)
	sample(4_000_000, base.Add(time.Second))
	set.FinishBytes("t-partial", "SRC", "DST", "high", 9_000_000)
	if got := counterAt(t, set, "SRC", "high"); got != 9_000_000 {
		t.Fatalf("bytes %v", got)
	}
	set.FinishBytes("t-partial", "SRC", "DST", "high", 9_000_000)
	if got := counterAt(t, set, "SRC", "high"); got != 9_000_000 {
		t.Fatalf("double count %v", got)
	}
	set.EndMarker("t-partial")
}

func TestFinishBytesLeavesAFullyMarkedTransferAlone(t *testing.T) {
	set := New(Options{})
	base := time.Unix(1_700_000_000, 0)
	sample := set.Marker("t-full", "SRC", "DST", "low")
	sample(4_000_000, base)
	sample(9_000_000, base.Add(time.Second))
	set.FinishBytes("t-full", "SRC", "DST", "low", 9_000_000)
	if got := counterAt(t, set, "SRC", "low"); got != 9_000_000 {
		t.Fatalf("bytes %v", got)
	}
	set.EndMarker("t-full")
}

func TestEndMarkerStartsTheNextAttemptClean(t *testing.T) {
	set := New(Options{})
	base := time.Unix(1_700_000_000, 0)
	first := set.Marker("t-attempt", "SRC1", "DST", "normal")
	first(1_000_000, base)
	first(4_000_000, base.Add(time.Second))
	set.EndMarker("t-attempt")
	if liveCursors(set) != 0 || linkRefs(set) != 0 {
		t.Fatalf("after source 1: cursors %d refs %d", liveCursors(set), linkRefs(set))
	}

	second := set.Marker("t-attempt", "SRC2", "DST", "normal")
	second(4_000_000, base.Add(2*time.Second))
	second(9_000_000, base.Add(3*time.Second))
	if got := counterAt(t, set, "SRC1", "normal"); got != 4_000_000 {
		t.Fatalf("SRC1 bytes %v", got)
	}
	if got := counterAt(t, set, "SRC2", "normal"); got != 9_000_000 {
		t.Fatalf("SRC2 bytes %v", got)
	}
	set.EndMarker("t-attempt")
	set.EndMarker("t-attempt")
	if liveCursors(set) != 0 || linkRefs(set) != 0 {
		t.Fatalf("after source 2: cursors %d refs %d", liveCursors(set), linkRefs(set))
	}
}

func TestEndMarkerResetsWatermarkOnTheSameLink(t *testing.T) {
	set := New(Options{AggregateLinks: true})
	base := time.Unix(1_700_000_000, 0)
	pull := set.Marker("t-push", "SRC", "DST", "normal")
	pull(1_000_000, base)
	pull(4_000_000, base.Add(time.Second))
	set.EndMarker("t-push")
	push := set.Marker("t-push", "SRC", "DST", "normal")
	push(4_000_000, base.Add(2*time.Second))
	push(9_000_000, base.Add(3*time.Second))
	if got := counterAt(t, set, "", "normal"); got != 13_000_000 {
		t.Fatalf("aggregate bytes %v", got)
	}
	fam := family(t, set, "rta_bytes_transferred_total")
	if len(fam.GetMetric()) != 1 || labelMap(fam.GetMetric()[0])["src_rse"] != "" {
		t.Fatalf("labels %v", labelMap(fam.GetMetric()[0]))
	}
	set.EndMarker("t-push")
	if liveCursors(set) != 0 || linkRefs(set) != 0 {
		t.Fatalf("cursors %d refs %d", liveCursors(set), linkRefs(set))
	}
}

func TestThroughputTracksMarkerRate(t *testing.T) {
	set := New(Options{})
	const (
		step = 100 * time.Millisecond
		rate = 10_000_000.0
		n    = 40
	)
	sample := set.Marker("t-rate", "SITE_A", "SITE_B", "high")
	base := time.Now().Add(5 * time.Second)
	var last int64
	for i := range n {
		last = int64(i+1) * int64(rate*step.Seconds())
		sample(last, base.Add(time.Duration(i)*step))
	}
	link := gaugeValue(t, set, "rta_link_throughput_bytes_per_second", map[string]string{
		"src_rse": "SITE_A",
		"dst_rse": "SITE_B",
	})
	total := gaugeValue(t, set, "rta_throughput_bytes_per_second", nil)
	if math.Abs(link-rate)/rate > 0.10 {
		t.Fatalf("link throughput %v, want within 10%% of %v", link, rate)
	}
	if math.Abs(total-link) > 1 {
		t.Fatalf("total %v link %v", total, link)
	}
	in := gaugeValue(t, set, "rta_site_throughput_bytes_per_second", map[string]string{
		"site": "SITE_B", "direction": "in",
	})
	out := gaugeValue(t, set, "rta_site_throughput_bytes_per_second", map[string]string{
		"site": "SITE_A", "direction": "out",
	})
	combined := gaugeValue(t, set, "rta_site_throughput_bytes_per_second", map[string]string{
		"site": "SITE_B", "direction": "total",
	})
	if math.Abs(in-link) > 1 || math.Abs(out-link) > 1 || math.Abs(combined-link) > 1 {
		t.Fatalf("site in %v out %v total %v, want link %v", in, out, combined, link)
	}
	if got := counterValue(t, set, "rta_bytes_transferred_total"); got != float64(last) {
		t.Fatalf("bytes %v want %d", got, last)
	}
}

func TestThroughputDecaysWhenIdle(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	clock := now
	set := New(Options{Now: func() time.Time { return clock }})
	sample := set.Marker("t-idle", "SRC", "DST", "low")
	sample(1000, now)
	sample(2000, now.Add(100*time.Millisecond))
	set.EndMarker("t-idle")
	clock = now.Add(100*time.Millisecond + 12*time.Second)
	fams, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := findFamily(fams, "rta_link_throughput_bytes_per_second"); ok {
		t.Fatal("idle link throughput was still exported")
	}
	total := gaugeValue(t, set, "rta_throughput_bytes_per_second", nil)
	if total != 0 {
		t.Fatalf("total %v", total)
	}
}

func TestListenerServesOnlyMetrics(t *testing.T) {
	before := listenSet(t)
	set := New(Options{})
	set.Stall(StallMarkerIdle)
	srv, err := Listen(t.Context(), "127.0.0.1:0", set)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := srv.Close(t.Context()); err != nil {
			t.Error(err)
		}
	})
	added := listenDiff(before, listenSet(t))
	if len(added) != 1 || added[0] != srv.Addr() {
		t.Fatalf("listeners %v, server %s", added, srv.Addr())
	}

	body := httpGet(t, "http://"+srv.Addr()+"/metrics", http.StatusOK)
	fams := parseText(t, body)
	if _, ok := fams["rta_stalls_total"]; !ok {
		t.Fatal("scrape missed rta_stalls_total")
	}
	assertRuntimeFamilies(t, fams)
	httpGet(t, "http://"+srv.Addr()+"/healthz", http.StatusNotFound)
	httpGet(t, "http://"+srv.Addr()+"/metrics/extra", http.StatusNotFound)

	if err := srv.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if again := listenDiff(before, listenSet(t)); len(again) != 0 {
		t.Fatalf("listener still open: %v", again)
	}
}

func TestRegistryExportsGoAndProcessMetrics(t *testing.T) {
	set := New(Options{})
	set.Stall(StallMarkerIdle)
	gathered, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	fams := make(map[string]*dto.MetricFamily, len(gathered))
	for _, fam := range gathered {
		fams[fam.GetName()] = fam
	}
	if _, ok := fams["rta_stalls_total"]; !ok {
		t.Fatal("gather missed rta_stalls_total")
	}
	assertRuntimeFamilies(t, fams)
}

func TestConstructingASetDoesNotListen(t *testing.T) {
	before := listenSet(t)
	_ = New(Options{})
	if added := listenDiff(before, listenSet(t)); len(added) != 0 {
		t.Fatalf("set opened %v", added)
	}
}

func TestHTTPObserver(t *testing.T) {
	set := New(Options{})
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	host := "https://" + srv.Listener.Addr().String()
	client := srv.Client()
	for range 2 {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { set.GotConn(host, info) },
			TLSHandshakeDone: func(state tls.ConnectionState, err error) {
				set.TLSHandshakeDone(host, state, err)
			},
			PutIdleConn: func(err error) { set.PutIdleConn(host, err) },
		})
		resp, err := client.Do(req.WithContext(ctx))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if got := counterValue(t, set, "rta_http_conn_reused_total"); got < 1 {
		t.Fatalf("reused %v", got)
	}
	hands := family(t, set, "rta_tls_handshakes_total")
	if labelMap(hands.GetMetric()[0])["host"] != host || labelMap(hands.GetMetric()[0])["resumed"] == "" {
		t.Fatalf("handshake labels %v", labelMap(hands.GetMetric()[0]))
	}
}

// Ten transfers at 1 MB/s are 10 MB/s, and the sum holds between two
// five-second markers instead of fading.
func TestThroughputSumsConcurrentTransfers(t *testing.T) {
	clock := time.Unix(1_800_000_000, 0)
	set := New(Options{Now: func() time.Time { return clock }})
	const (
		n    = 10
		rate = 1_000_000
	)
	samples := make([]func(int64, time.Time), n)
	for i := range samples {
		samples[i] = set.Marker(strconv.Itoa(i), "SRC", "DST", "normal")
		// XRootD sends this one at once.
		samples[i](0, clock.Add(-time.Hour))
	}
	if got := set.LinkRates(); len(got) != 0 {
		t.Fatalf("an empty first marker counted as a measurement: %+v", got)
	}
	link := func() float64 { return set.LinkRates()[0].Bps }
	for tick := int64(1); tick <= 4; tick++ {
		clock = clock.Add(5 * time.Second)
		for _, sample := range samples {
			// The storage clock is an hour behind. Only its steps count.
			sample(tick*5*rate, clock.Add(-time.Hour))
		}
		for _, wait := range []time.Duration{0, 3 * time.Second, 1900 * time.Millisecond} {
			clock = clock.Add(wait)
			if got := link(); math.Abs(got-n*rate) > 1 {
				t.Fatalf("tick %d: link %v, want %v", tick, got, n*rate)
			}
		}
		clock = clock.Add(-4900 * time.Millisecond)
	}
	for i := range samples {
		set.EndMarker(strconv.Itoa(i))
	}
	samples[0](1<<40, clock) // too late, and ignored by the link
	clock = clock.Add(6 * time.Second)
	want := LinkRate{Src: "SRC", Dst: "DST", Speed: rate}
	if got := set.LinkRates()[0]; got != want {
		t.Fatalf("after the last transfer ended: %+v, want %+v", got, want)
	}
}

// A transfer that ends before its first marker still counts, and every
// byte is reported once.
func TestThroughputCountsTransfersWithoutMarkers(t *testing.T) {
	clock := time.Unix(1_800_000_000, 0)
	set := New(Options{Now: func() time.Time { return clock }})
	const size = 64_000
	var sent, seen float64
	for i := range 600 {
		if i < 400 {
			id := strconv.Itoa(i)
			set.Marker(id, "SRC", "DST", "normal")
			set.FinishBytes(id, "SRC", "DST", "normal", size)
			set.EndMarker(id)
			sent += size
		}
		for _, r := range set.LinkRates() {
			seen += r.Bps * 0.01
		}
		clock = clock.Add(10 * time.Millisecond)
	}
	if math.Abs(seen-sent)/sent > 0.02 {
		t.Fatalf("reported %v bytes, moved %v", seen, sent)
	}
}

func TestMarkerUpdatesRace(t *testing.T) {
	set := New(Options{})
	var wg sync.WaitGroup
	for id := range 32 {
		wg.Go(func() {
			sample := set.Marker(strconv.Itoa(id), "SRC", "DST", "normal")
			base := time.Unix(1_700_000_000, 0)
			var n int64
			for i := range 200 {
				n += 4096
				sample(n, base.Add(time.Duration(i)*time.Millisecond))
			}
			set.EndMarker(strconv.Itoa(id))
		})
	}
	wg.Wait()
	got := counterValue(t, set, "rta_bytes_transferred_total")
	if got != 32*200*4096 {
		t.Fatalf("bytes %v", got)
	}
}

func BenchmarkMarkerSample(b *testing.B) {
	set := New(Options{})
	sample := set.Marker("bench", "SRC", "DST", "normal")
	base := time.Unix(1_700_000_000, 0)
	sample(0, base)
	b.ReportAllocs()
	b.ResetTimer()
	var n int64
	for i := 0; i < b.N; i++ {
		n += 4096
		sample(n, base.Add(time.Duration(i+1)*time.Millisecond))
	}
}

func BenchmarkMarkerSampleParallel(b *testing.B) {
	set := New(Options{})
	b.ReportAllocs()
	b.ResetTimer()
	var seq atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		sample := set.Marker(strconv.FormatUint(seq.Add(1), 10), "SRC", "DST", "normal")
		base := time.Unix(1_700_000_000, 0)
		var n int64
		i := 0
		for pb.Next() {
			i++
			n += 4096
			sample(n, base.Add(time.Duration(i)*time.Millisecond))
		}
	})
}

func counterAt(t *testing.T, set *Set, src, lane string) float64 {
	t.Helper()
	fam := family(t, set, "rta_bytes_transferred_total")
	for _, m := range fam.GetMetric() {
		if labelsMatch(m, map[string]string{"src_rse": src, "dst_rse": "DST", "lane": lane}) {
			return m.GetCounter().GetValue()
		}
	}
	t.Fatalf("bytes src=%q dst=%q lane=%q missing", src, "DST", lane)
	return 0
}

func liveCursors(s *Set) int {
	n := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		n += len(sh.m)
		sh.mu.Unlock()
	}
	return n
}

func linkRefs(s *Set) int32 {
	s.linkMu.Lock()
	defer s.linkMu.Unlock()
	var n int32
	for _, st := range s.links {
		n += st.refs.Load()
	}
	return n
}

func counterValue(t *testing.T, set *Set, name string) float64 {
	t.Helper()
	fam := family(t, set, name)
	if len(fam.GetMetric()) == 0 {
		return 0
	}
	var sum float64
	for _, m := range fam.GetMetric() {
		sum += m.GetCounter().GetValue()
	}
	return sum
}

func gaugeValue(t *testing.T, set *Set, name string, labels map[string]string) float64 {
	t.Helper()
	fam := family(t, set, name)
	for _, m := range fam.GetMetric() {
		if labelsMatch(m, labels) {
			return m.GetGauge().GetValue()
		}
	}
	t.Fatalf("gauge %s %v missing in %d series", name, labels, len(fam.GetMetric()))
	return 0
}

func family(t *testing.T, set *Set, name string) *dto.MetricFamily {
	t.Helper()
	fams, err := set.Gather()
	if err != nil {
		t.Fatal(err)
	}
	fam, ok := findFamily(fams, name)
	if !ok {
		t.Fatalf("missing %s", name)
	}
	return fam
}

func findFamily(fams []*dto.MetricFamily, name string) (*dto.MetricFamily, bool) {
	for _, f := range fams {
		if f.GetName() == name {
			return f, true
		}
	}
	return nil, false
}

func labelMap(m *dto.Metric) map[string]string {
	out := make(map[string]string, len(m.GetLabel()))
	for _, l := range m.GetLabel() {
		out[l.GetName()] = l.GetValue()
	}
	return out
}

func labelsMatch(m *dto.Metric, want map[string]string) bool {
	if len(want) == 0 {
		return len(m.GetLabel()) == 0
	}
	got := labelMap(m)
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

func assertRuntimeFamilies(t *testing.T, fams map[string]*dto.MetricFamily) {
	t.Helper()
	for _, name := range []string{
		"go_goroutines",
		"process_resident_memory_bytes",
		"process_cpu_seconds_total",
		"process_open_fds",
		"process_max_fds",
	} {
		if _, ok := fams[name]; !ok {
			t.Fatalf("missing %s", name)
		}
	}
	var memstats, gc bool
	for name := range fams {
		if strings.HasPrefix(name, "go_memstats_") {
			memstats = true
		}
		if strings.HasPrefix(name, "go_gc_") {
			gc = true
		}
	}
	if !memstats {
		t.Fatal("missing go_memstats_*")
	}
	if !gc {
		t.Fatal("missing go_gc_*")
	}
}

func parseText(t *testing.T, body string) map[string]*dto.MetricFamily {
	t.Helper()
	p := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := p.TextToMetricFamilies(strings.NewReader(body))
	if err != nil {
		t.Fatalf("parse: %v\n%s", err, body)
	}
	return fams
}

func httpGet(t *testing.T, url string, status int) string {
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
	if resp.StatusCode != status {
		t.Fatalf("%s: status %d body %s", url, resp.StatusCode, buf)
	}
	return string(buf)
}

func listenSet(t *testing.T) map[string]struct{} {
	t.Helper()
	inodes := socketInodes(t)
	out := map[string]struct{}{}
	for _, path := range []string{"/proc/self/net/tcp", "/proc/self/net/tcp6"} {
		scanListeners(t, path, inodes, out)
	}
	return out
}

func listenDiff(before, after map[string]struct{}) []string {
	var added []string
	for addr := range after {
		if _, ok := before[addr]; !ok {
			added = append(added, addr)
		}
	}
	return added
}

func socketInodes(t *testing.T) map[string]struct{} {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		target, err := os.Readlink("/proc/self/fd/" + entry.Name())
		if err != nil || !strings.HasPrefix(target, "socket:[") {
			continue
		}
		out[strings.TrimSuffix(strings.TrimPrefix(target, "socket:["), "]")] = struct{}{}
	}
	return out
}

func scanListeners(t *testing.T, path string, inodes, out map[string]struct{}) {
	t.Helper()
	f, err := os.Open(path) //nolint:gosec // G304: path is /proc/self/net/tcp or tcp6
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 10 || fields[3] != "0A" {
			continue
		}
		if _, ok := inodes[fields[9]]; !ok {
			continue
		}
		addr, ok := procAddr(fields[1])
		if !ok {
			continue
		}
		out[addr] = struct{}{}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
}

func procAddr(hex string) (string, bool) {
	ipHex, portHex, ok := strings.Cut(hex, ":")
	if !ok {
		return "", false
	}
	port, err := strconv.ParseUint(portHex, 16, 16)
	if err != nil {
		return "", false
	}
	var ip net.IP
	switch len(ipHex) {
	case 8:
		v, err := strconv.ParseUint(ipHex, 16, 32)
		if err != nil {
			return "", false
		}
		ip = net.IPv4(byte(v), byte(v>>8), byte(v>>16), byte(v>>24)) //nolint:gosec // G115: v is one big-endian IPv4 word
	case 32:
		b := make([]byte, 16)
		for i := range 4 {
			word, err := strconv.ParseUint(ipHex[i*8:(i+1)*8], 16, 32)
			if err != nil {
				return "", false
			}
			b[i*4] = byte(word)         //nolint:gosec // G115: word is one IPv6 group
			b[i*4+1] = byte(word >> 8)  //nolint:gosec // G115: word is one IPv6 group
			b[i*4+2] = byte(word >> 16) //nolint:gosec // G115: word is one IPv6 group
			b[i*4+3] = byte(word >> 24) //nolint:gosec // G115: word is one IPv6 group
		}
		ip = net.IP(b)
	default:
		return "", false
	}
	return net.JoinHostPort(ip.String(), strconv.FormatUint(port, 10)), true
}
