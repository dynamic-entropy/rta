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
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// minWindow is the shortest time a measured rate is spread over. It
// keeps a file that finishes in a few milliseconds from showing as a
// spike, and matches the one-second resolution of a marker timestamp.
const minWindow = time.Second

// idleDrop is how long a silent link keeps an explicit zero before the
// series is dropped.
const idleDrop = 5 * time.Second

// linkState is the throughput of one source and destination.
//
// A rate is known only after its bytes have moved. Each one is therefore
// reported for as long as it took to measure, counted from the moment it
// was learned. Every byte is then reported once, a transfer adds to the
// others on its link, and a transfer that reports every five seconds
// counts at its full rate between two reports.
//
// speed is the usual rate of a single transfer. Admission control uses it
// for transfers that have started and not been measured yet.
//
// The mutex covers the rates only. Distinct links do not share it,
// so perf-marker streams on different links do not contend. The byte
// counter for each lane is cached on the cursor and is not taken here.
type linkState struct {
	mu    sync.Mutex
	src   string
	dst   string
	live  map[*cursor]span
	tails []span
	prune int
	speed float64
	last  time.Time
	has   bool
	refs  atomic.Int32
	bytes map[string]prometheus.Counter
}

// span is a rate that holds from at for window.
type span struct {
	bps    float64
	at     time.Time
	window time.Duration
}

func (p span) ended(now time.Time) bool { return now.Sub(p.at) >= p.window }

func newSpan(bytes float64, window time.Duration, at time.Time) span {
	return span{bps: bytes / window.Seconds(), at: at, window: window}
}

// observe replaces the rate of one open transfer. now is the local
// clock, because a storage clock may be off by more than a marker
// interval.
func (l *linkState) observe(c *cursor, bytes float64, window time.Duration, now time.Time) {
	if l == nil || window <= 0 {
		return
	}
	l.mu.Lock()
	if l.live == nil {
		l.live = make(map[*cursor]span)
	}
	l.live[c] = newSpan(bytes, window, now)
	l.speedLocked(bytes / window.Seconds())
	l.last = now
	l.has = true
	l.mu.Unlock()
}

// credit adds the bytes a finished transfer moved after its last marker,
// or all of them when it finished before sending one. whole is true in
// the second case, where the window is the length of the transfer.
func (l *linkState) credit(bytes float64, window time.Duration, whole bool, now time.Time) {
	if l == nil || bytes <= 0 {
		return
	}
	l.mu.Lock()
	if whole && window > 0 {
		l.speedLocked(bytes / window.Seconds())
	}
	l.tailLocked(newSpan(bytes, max(window, minWindow), now), now)
	l.last = now
	l.has = true
	l.mu.Unlock()
}

func (l *linkState) speedLocked(bps float64) {
	switch {
	case bps <= 0:
		// A silent interval says nothing about the next transfer.
	case l.speed == 0:
		l.speed = bps
	default:
		l.speed += 0.2 * (bps - l.speed)
	}
}

// end closes a transfer. Its last rate runs out its own window.
func (l *linkState) end(c *cursor, now time.Time) {
	l.mu.Lock()
	if p, ok := l.live[c]; ok {
		delete(l.live, c)
		p.window = max(p.window, minWindow)
		if p.bps > 0 && !p.ended(now) {
			l.tailLocked(p, now)
		}
	}
	l.mu.Unlock()
	l.refs.Add(-1)
}

// tailLocked appends p. Ended spans are dropped each time the slice has
// doubled, so a link nobody reads stays bounded by its recent transfers.
func (l *linkState) tailLocked(p span, now time.Time) {
	if len(l.tails) >= max(l.prune, 64) {
		l.pruneLocked(now)
		l.prune = 2 * len(l.tails)
	}
	l.tails = append(l.tails, p)
}

func (l *linkState) pruneLocked(now time.Time) {
	l.tails = slices.DeleteFunc(l.tails, func(p span) bool { return p.ended(now) })
}

func (l *linkState) rate(now time.Time) (float64, bool) {
	r, ok := l.load(now)
	return r.Bps, ok
}

func (l *linkState) load(now time.Time) (LinkRate, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := LinkRate{Src: l.src, Dst: l.dst, Speed: l.speed, Measured: len(l.live)}
	if !l.has {
		return out, false
	}
	l.pruneLocked(now)
	for _, p := range l.tails {
		out.Ended += p.bps
	}
	v := out.Ended
	for _, p := range l.live {
		// The next marker replaces this rate. Allow it to be late by
		// one interval before the transfer counts as silent.
		p.window = 2 * max(p.window, minWindow)
		if !p.ended(now) {
			v += p.bps
		}
	}
	if v == 0 && now.Sub(l.last) > idleDrop && l.refs.Load() == 0 {
		// A transfer that is still open keeps an explicit zero. Once
		// nothing references the link the series leaves the scrape
		// until the next transfer.
		l.has = false
		return out, false
	}
	out.Bps = v
	return out, true
}

type rateCollector struct {
	set      *Set
	linkDesc *prometheus.Desc
	sumDesc  *prometheus.Desc
	siteDesc *prometheus.Desc
}

func newRateCollector(s *Set) *rateCollector {
	return &rateCollector{
		set: s,
		linkDesc: prometheus.NewDesc(
			"rta_link_throughput_bytes_per_second",
			"Throughput of one link, summed over its transfers.",
			[]string{"src_rse", "dst_rse"},
			nil,
		),
		sumDesc: prometheus.NewDesc(
			"rta_throughput_bytes_per_second",
			"Sum of per-link throughput gauges.",
			nil,
			nil,
		),
		siteDesc: prometheus.NewDesc(
			"rta_site_throughput_bytes_per_second",
			"Throughput of one RSE, summed over its transfers.",
			[]string{"site", "direction"},
			nil,
		),
	}
}

func (c *rateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.linkDesc
	ch <- c.sumDesc
	ch <- c.siteDesc
}

func (c *rateCollector) Collect(ch chan<- prometheus.Metric) {
	now := c.set.now()
	var sum float64
	in := make(map[string]float64)
	out := make(map[string]float64)
	linkSum := make(map[linkKey]float64)
	c.set.linkMu.Lock()
	for _, st := range c.set.links {
		v, ok := st.rate(now)
		if !ok {
			continue
		}
		sum += v
		src, dst := c.set.pair(st.src, st.dst)
		if c.set.aggregate {
			linkSum[linkKey{src, dst}] += v
		} else {
			ch <- prometheus.MustNewConstMetric(c.linkDesc, prometheus.GaugeValue, v, src, dst)
		}
		if st.src != "" {
			out[st.src] += v
		}
		if st.dst != "" {
			in[st.dst] += v
		}
	}
	for k, v := range linkSum {
		ch <- prometheus.MustNewConstMetric(c.linkDesc, prometheus.GaugeValue, v, k.src, k.dst)
	}
	c.set.linkMu.Unlock()
	ch <- prometheus.MustNewConstMetric(c.sumDesc, prometheus.GaugeValue, sum)
	sites := make(map[string]struct{}, len(in)+len(out))
	for site := range in {
		sites[site] = struct{}{}
	}
	for site := range out {
		sites[site] = struct{}{}
	}
	for site := range sites {
		ch <- prometheus.MustNewConstMetric(c.siteDesc, prometheus.GaugeValue, in[site], site, "in")
		ch <- prometheus.MustNewConstMetric(c.siteDesc, prometheus.GaugeValue, out[site], site, "out")
		ch <- prometheus.MustNewConstMetric(c.siteDesc, prometheus.GaugeValue, in[site]+out[site], site, "total")
	}
}

// LinkRate is one source/destination throughput used by admission control.
//
// Bps is the whole rate. Ended is the part of it that belongs to transfers
// that have finished. Measured is how many open transfers Bps includes, and
// Speed is the usual rate of one transfer, zero when none has been seen.
type LinkRate struct {
	Src      string
	Dst      string
	Bps      float64
	Ended    float64
	Measured int
	Speed    float64
}

// LinkRates returns the current per-link throughput. Admission control
// aggregates these into per-RSE incoming, outgoing, and combined rates.
func (s *Set) LinkRates() []LinkRate {
	if s == nil {
		return nil
	}
	now := s.now()
	s.linkMu.Lock()
	defer s.linkMu.Unlock()
	out := make([]LinkRate, 0, len(s.links))
	for _, st := range s.links {
		// An idle link still knows its speed.
		if r, ok := st.load(now); ok || r.Speed > 0 {
			out = append(out, r)
		}
	}
	return out
}

// Gather returns the current exposition families.
func (s *Set) Gather() ([]*dto.MetricFamily, error) {
	if s == nil {
		return nil, nil
	}
	return s.reg.Gather()
}
