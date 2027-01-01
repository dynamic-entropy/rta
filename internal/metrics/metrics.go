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
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

const (
	// PhasePickup is a cancel applied before the transfer runs.
	PhasePickup = "pickup"
	// PhasePrecheck is a cancel applied during preparation, before COPY.
	PhasePrecheck = "precheck"
	// PhaseCopy is a cancel applied while COPY is in progress.
	PhaseCopy = "copy"
	// PhaseReconnect is a cancel applied by the post-reconnect sweep.
	PhaseReconnect = "reconnect"

	// StallMarkerIdle is a COPY that received no performance marker.
	StallMarkerIdle = "marker_idle"
	// StallNoProgress is a COPY whose markers repeated the same byte count.
	StallNoProgress = "no_progress"

	shardN = 64
)

// Options configures one Set. The zero value keeps every src_rse.
type Options struct {
	// AggregateLinks blanks src_rse on link series and keeps dst_rse.
	AggregateLinks bool
	// Now is the clock for throughput decay. Nil uses time.Now.
	Now func() time.Time
}

// LinkN is one link's active transfer count.
type LinkN struct {
	Src string
	Dst string
	N   float64
}

// Set is the §7.5 collectors for one agent.
//
// A nil Set ignores every update, so the process can leave metrics
// disabled without a second code path at each call.
type Set struct {
	reg       *prometheus.Registry
	aggregate bool
	now       func() time.Time

	transfers    *prometheus.GaugeVec
	linkActive   *prometheus.GaugeVec
	bytes        *prometheus.CounterVec
	finished     *prometheus.CounterVec
	duration     *prometheus.HistogramVec
	size         prometheus.Histogram
	queuePending *prometheus.GaugeVec
	queueAck     *prometheus.GaugeVec
	queueWait    *prometheus.HistogramVec
	leaseExt     prometheus.Counter
	leaseLost    prometheus.Counter
	cancelRecv   prometheus.Counter
	cancelApply  *prometheus.CounterVec
	tokenTotal   *prometheus.CounterVec
	tokenSeconds prometheus.Histogram
	connsOpen    *prometheus.GaugeVec
	connsIdle    *prometheus.GaugeVec
	connReused   *prometheus.CounterVec
	tlsHands     *prometheus.CounterVec
	stalls       *prometheus.CounterVec
	holding      *prometheus.GaugeVec
	siteThrottle *prometheus.GaugeVec

	throughput *rateCollector

	actMu    sync.Mutex
	actGen   uint64
	actLinks map[linkKey]struct{}
	actSites map[string]struct{}

	linkMu sync.Mutex
	links  map[linkKey]*linkState

	shards [shardN]cursorShard
}

type linkKey struct {
	src string
	dst string
}

type cursorShard struct {
	mu sync.Mutex
	m  map[string]*cursor
}

// cursor is the watermark of one transfer. last is the cumulative byte
// count and rated is the part of it the link throughput has seen. lastAt
// is a storage timestamp. seen is the local clock at the last rate, or
// at the start of the COPY.
type cursor struct {
	mu      sync.Mutex
	now     func() time.Time
	last    int64
	rated   int64
	lastAt  time.Time
	seen    time.Time
	has     bool
	counter prometheus.Counter
	link    *linkState
}

// New registers the §7.5 collectors, plus the standard Go runtime and
// process collectors, on a private registry.
func New(opt Options) *Set {
	now := opt.Now
	if now == nil {
		now = time.Now
	}
	s := &Set{
		reg:       prometheus.NewRegistry(),
		aggregate: opt.AggregateLinks,
		now:       now,
		links:     make(map[linkKey]*linkState),
		actLinks:  make(map[linkKey]struct{}),
		actSites:  make(map[string]struct{}),
	}
	s.transfers = gaugeVec("rta_transfers_active", "Transfers holding a slot, by lane.", "lane")
	s.linkActive = gaugeVec("rta_link_transfers_active", "Transfers in progress on one source and destination.", "src_rse", "dst_rse")
	s.bytes = counterVec("rta_bytes_transferred_total", "Bytes transferred, from performance-marker deltas and the completed transfer total.", "src_rse", "dst_rse", "lane")
	s.finished = counterVec("rta_transfers_finished_total", "Terminal transfers.", "state", "error_class", "lane")
	s.duration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rta_transfer_duration_seconds",
		Help:    "Time from pickup start to the terminal result.",
		Buckets: durationBuckets,
	}, []string{"lane", "state"})
	s.size = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "rta_transfer_size_bytes",
		Help:    "Object size of a finished transfer.",
		Buckets: sizeBuckets,
	})
	s.queuePending = gaugeVec("rta_queue_pending", "Jobs waiting to be fetched, from consumer info.", "lane")
	s.queueAck = gaugeVec("rta_queue_ack_pending", "Deliveries held by the consumer and not yet acked.", "lane")
	s.queueWait = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "rta_queue_wait_seconds",
		Help:    "Delay from publish to pickup.",
		Buckets: waitBuckets,
	}, []string{"lane"})
	s.leaseExt = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "rta_lease_extensions_total",
		Help: "Successful lease heartbeats.",
	})
	s.leaseLost = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "rta_lease_lost_total",
		Help: "Leases the agent stopped extending.",
	})
	s.cancelRecv = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "rta_cancels_received_total",
		Help: "Cancel tombstones this agent acted on.",
	})
	s.cancelApply = counterVec("rta_cancels_applied_total", "Cancels applied to an in-flight transfer.", "phase")
	s.tokenTotal = counterVec("rta_token_refresh_total", "Token refresh attempts.", "result")
	s.tokenSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "rta_token_refresh_seconds",
		Help:    "Duration of one token refresh attempt.",
		Buckets: tokenBuckets,
	})
	s.connsOpen = gaugeVec("rta_http_conns_open", "Storage HTTP connections currently open.", "host")
	s.connsIdle = gaugeVec("rta_http_conns_idle", "Storage HTTP connections sitting in the idle pool.", "host")
	s.connReused = counterVec("rta_http_conn_reused_total", "Requests that reused a pooled connection.", "host")
	s.tlsHands = counterVec("rta_tls_handshakes_total", "Completed TLS handshakes to storage.", "host", "resumed")
	s.stalls = counterVec("rta_stalls_total", "COPY stall detections.", "kind")
	s.holding = gaugeVec("rta_holding_queue_jobs", "Jobs waiting for a full link.", "lane")
	s.siteThrottle = gaugeVec("rta_site_throttled_jobs", "Jobs waiting on a site throughput cap.", "site")

	s.throughput = newRateCollector(s)
	s.reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		s.transfers, s.linkActive, s.bytes, s.finished, s.duration, s.size,
		s.queuePending, s.queueAck, s.queueWait, s.leaseExt, s.leaseLost,
		s.cancelRecv, s.cancelApply, s.tokenTotal, s.tokenSeconds,
		s.connsOpen, s.connsIdle, s.connReused, s.tlsHands, s.stalls, s.holding,
		s.siteThrottle, s.throughput,
	)
	for _, lane := range laneNames {
		s.transfers.WithLabelValues(lane).Set(0)
		s.holding.WithLabelValues(lane).Set(0)
		s.queuePending.WithLabelValues(lane).Set(0)
		s.queueAck.WithLabelValues(lane).Set(0)
	}
	return s
}

func gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	return prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: name, Help: help}, labels)
}

func counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
}

var (
	laneNames = []string{"high", "normal", "low"}

	durationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 86400}
	sizeBuckets     = []float64{1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864, 268435456, 1073741824, 4294967296, 17179869184}
	waitBuckets     = []float64{0.01, 0.05, 0.1, 0.5, 1, 5, 15, 30, 60, 300, 900, 3600, 86400}
	tokenBuckets    = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
)

// Registry is the private registry. Tests gather it directly.
func (s *Set) Registry() *prometheus.Registry {
	if s == nil {
		return nil
	}
	return s.reg
}

// Sync publishes the active, holding, and per-link gauges.
//
// gen orders callers. A stale snapshot, one whose gen is older than
// the last one applied, is ignored. gen 0 always applies.
// active and holding are high, normal, low. links may be nil.
func (s *Set) Sync(gen uint64, active, holding [3]float64, links []LinkN) {
	if s == nil {
		return
	}
	s.actMu.Lock()
	defer s.actMu.Unlock()
	if gen != 0 && gen < s.actGen {
		return
	}
	if gen != 0 {
		s.actGen = gen
	}
	for i, lane := range laneNames {
		s.transfers.WithLabelValues(lane).Set(active[i])
		s.holding.WithLabelValues(lane).Set(holding[i])
	}
	sums := make(map[linkKey]float64, len(links))
	for _, l := range links {
		src, dst := s.pair(l.Src, l.Dst)
		sums[linkKey{src, dst}] += l.N
	}
	next := make(map[linkKey]struct{}, len(sums))
	for k, n := range sums {
		next[k] = struct{}{}
		s.linkActive.WithLabelValues(k.src, k.dst).Set(n)
	}
	for k := range s.actLinks {
		if _, ok := next[k]; ok {
			continue
		}
		s.linkActive.DeleteLabelValues(k.src, k.dst)
	}
	s.actLinks = next
}

// SetSiteThrottled publishes how many holding-queue jobs are waiting
// on each site's throughput cap. Sites missing from next leave the scrape.
func (s *Set) SetSiteThrottled(next map[string]float64) {
	if s == nil {
		return
	}
	s.actMu.Lock()
	defer s.actMu.Unlock()
	seen := make(map[string]struct{}, len(next))
	for site, n := range next {
		if site == "" {
			continue
		}
		seen[site] = struct{}{}
		s.siteThrottle.WithLabelValues(site).Set(n)
	}
	for site := range s.actSites {
		if _, ok := seen[site]; ok {
			continue
		}
		s.siteThrottle.DeleteLabelValues(site)
	}
	s.actSites = seen
}

// SetQueue records one consumer-info sample.
// pending and ack are high, normal, low.
func (s *Set) SetQueue(pending, ack [3]float64) {
	if s == nil {
		return
	}
	for i, lane := range laneNames {
		s.queuePending.WithLabelValues(lane).Set(pending[i])
		s.queueAck.WithLabelValues(lane).Set(ack[i])
	}
}

// QueueWait records the delay from publish to pickup.
func (s *Set) QueueWait(lane string, d time.Duration) {
	if s == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	s.queueWait.WithLabelValues(laneName(lane)).Observe(d.Seconds())
}

// Finished records one terminal transfer.
// class is empty when the result has no error code.
func (s *Set) Finished(lane, state, class string, d time.Duration, size int64) {
	if s == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	s.finished.WithLabelValues(state, class, laneName(lane)).Inc()
	s.duration.WithLabelValues(laneName(lane), state).Observe(d.Seconds())
	if size > 0 {
		s.size.Observe(float64(size))
	}
}

// LeaseExtended counts one successful heartbeat.
func (s *Set) LeaseExtended() {
	if s == nil {
		return
	}
	s.leaseExt.Inc()
}

// LeaseLost counts one lease the agent stopped extending.
func (s *Set) LeaseLost() {
	if s == nil {
		return
	}
	s.leaseLost.Inc()
}

// Cancel counts one tombstone this agent applied.
// phase is pickup, precheck, copy, or reconnect.
func (s *Set) Cancel(phase string) {
	if s == nil || phase == "" {
		return
	}
	s.cancelRecv.Inc()
	s.cancelApply.WithLabelValues(phase).Inc()
}

// Stall counts one COPY stall. kind is marker_idle or no_progress.
func (s *Set) Stall(kind string) {
	if s == nil || kind == "" {
		return
	}
	s.stalls.WithLabelValues(kind).Inc()
}

// TokenRefresh records one refresh attempt.
// result is ok, error, timeout, or still_short.
func (s *Set) TokenRefresh(result string, d time.Duration) {
	if s == nil || result == "" {
		return
	}
	if d < 0 {
		d = 0
	}
	s.tokenTotal.WithLabelValues(result).Inc()
	s.tokenSeconds.Observe(d.Seconds())
}

// Marker returns the hot-path updater for one transfer.
//
// The returned function is safe for concurrent callers and does not
// allocate after the first sample. id is only a cursor key. It is not
// a label. EndMarker drops the cursor when the transfer returns.
func (s *Set) Marker(id, src, dst, lane string) func(int64, time.Time) {
	if s == nil || id == "" {
		return func(int64, time.Time) {}
	}
	c := s.cursor(id, src, dst, lane)
	return c.sample
}

// FinishBytes adds any completed-transfer bytes that markers have not
// already counted. id is the same cursor key Marker uses. A transfer
// that emitted no marker still records cum, and its bytes count toward
// the link throughput.
func (s *Set) FinishBytes(id, src, dst, lane string, cum int64) {
	if s == nil || id == "" || cum <= 0 {
		return
	}
	s.cursor(id, src, dst, lane).finish(cum)
}

// EndMarker drops the byte cursor for id. The byte counter series stays.
//
// A later Marker for the same id starts at a zero watermark and binds
// the labels it is given. Callers that retry a transfer, on the next
// source or as push, end the cursor first so the new COPY is not
// charged to the previous attempt.
func (s *Set) EndMarker(id string) {
	if s == nil || id == "" {
		return
	}
	sh := &s.shards[shardIndex(id)]
	sh.mu.Lock()
	c := sh.m[id]
	delete(sh.m, id)
	sh.mu.Unlock()
	if c == nil {
		return
	}
	// Detach first. A marker that arrives late must not put the transfer
	// back on the link, where nothing would remove it again.
	c.mu.Lock()
	link := c.link
	c.link = nil
	c.mu.Unlock()
	if link != nil {
		link.end(c, s.now())
	}
}

func (s *Set) cursor(id, src, dst, lane string) *cursor {
	sh := &s.shards[shardIndex(id)]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.m == nil {
		sh.m = make(map[string]*cursor)
	}
	if c := sh.m[id]; c != nil {
		return c
	}
	counter, link := s.series(src, dst, lane)
	link.refs.Add(1)
	c := &cursor{now: s.now, seen: s.now(), counter: counter, link: link}
	sh.m[id] = c
	return c
}

func (c *cursor) finish(cum int64) {
	if c == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	var delta int64
	switch {
	case !c.has:
		c.has = true
		c.last = cum
		delta = cum
	case cum > c.last:
		delta = cum - c.last
		c.last = cum
	}
	if delta > 0 && c.counter != nil {
		c.counter.Add(float64(delta))
	}
	if left := c.last - c.rated; left > 0 && c.link != nil {
		whole := c.rated == 0
		c.rated = c.last
		c.link.credit(float64(left), now.Sub(c.seen), whole, now)
		c.seen = now
	}
}

func (c *cursor) sample(cum int64, at time.Time) {
	if c == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	delta := cum
	if c.has && cum >= c.last {
		delta = cum - c.last
	}
	if delta > 0 && c.counter != nil {
		c.counter.Add(float64(delta))
	}
	first := !c.has
	if cum < c.last {
		// A COPY that started over reports from zero again.
		c.rated = 0
	}
	c.has = true
	c.last = cum
	switch {
	case first && now.Sub(c.seen) < minWindow:
		// XRootD sends an empty marker as soon as the COPY starts. It
		// is where the next interval begins, not a measured zero.
		c.lastAt = at
	case first:
		// No earlier marker to measure from. The local clock knows
		// when the COPY started.
		c.rate(now.Sub(c.seen), at, now)
	case at.After(c.lastAt):
		c.rate(at.Sub(c.lastAt), at, now)
	}
	// Markers inside one second carry the same timestamp. Their bytes
	// stay unrated until the timestamp moves or the transfer ends.
}

// rate reports the bytes since the last rated marker. c.mu is held.
func (c *cursor) rate(window time.Duration, at, now time.Time) {
	if c.link != nil {
		c.link.observe(c, float64(c.last-c.rated), window, now)
	}
	c.rated = c.last
	c.lastAt = at
	c.seen = now
}

func (s *Set) series(src, dst, lane string) (prometheus.Counter, *linkState) {
	lane = laneName(lane)
	k := linkKey{src, dst}
	labelSrc, labelDst := s.pair(src, dst)
	s.linkMu.Lock()
	defer s.linkMu.Unlock()
	st := s.links[k]
	if st == nil {
		st = &linkState{src: src, dst: dst, bytes: make(map[string]prometheus.Counter)}
		s.links[k] = st
	}
	c := st.bytes[lane]
	if c == nil {
		c = s.bytes.WithLabelValues(labelSrc, labelDst, lane)
		st.bytes[lane] = c
	}
	return c, st
}

func (s *Set) pair(src, dst string) (string, string) {
	if s != nil && s.aggregate {
		return "", dst
	}
	return src, dst
}

func laneName(lane string) string {
	switch lane {
	case "high", "normal", "low":
		return lane
	default:
		return "normal"
	}
}

func shardIndex(id string) uint {
	// FNV-1a without allocating a hasher. Cursor setup runs once per
	// transfer; the sample path does not hash.
	h := uint32(2166136261)
	for i := 0; i < len(id); i++ {
		h ^= uint32(id[i])
		h *= 16777619
	}
	return uint(h % shardN)
}
