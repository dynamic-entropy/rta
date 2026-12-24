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
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// tauSeconds is the EWMA time constant. A steady marker rate settles
// inside 10% after a little more than two seconds of marker time.
const tauSeconds = 1

// idleDropSeconds is how long a silent link keeps a decaying gauge
// before the series is dropped.
const idleDropSeconds = 5

// linkState is one source/destination EWMA.
//
// The mutex covers the average only. Distinct links do not share it,
// so perf-marker streams on different links do not contend. The byte
// counter for each lane is cached on the cursor and is not taken here.
type linkState struct {
	mu    sync.Mutex
	src   string
	dst   string
	ewma  float64
	last  time.Time
	has   bool
	refs  atomic.Int32
	bytes map[string]prometheus.Counter
}

func (l *linkState) observe(delta, dt float64, at time.Time) {
	if l == nil || dt <= 0 {
		return
	}
	inst := delta / dt
	alpha := 1 - math.Exp(-dt/tauSeconds)
	l.mu.Lock()
	l.ewma = l.ewma*(1-alpha) + inst*alpha
	l.last = at
	l.has = true
	l.mu.Unlock()
}

func (l *linkState) rate(now time.Time) (float64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.has {
		return 0, false
	}
	dt := now.Sub(l.last).Seconds()
	v := l.ewma
	if dt > 0 {
		v *= math.Exp(-dt / tauSeconds)
	}
	if dt > idleDropSeconds && v < 1 {
		// A transfer that is still open keeps an explicit zero so the
		// series decays in place. Once nothing references the link the
		// series leaves the scrape until the next marker.
		if l.refs.Load() == 0 {
			l.has = false
			l.ewma = 0
			return 0, false
		}
		return 0, true
	}
	if v < 0 {
		v = 0
	}
	return v, true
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
			"EWMA of performance-marker throughput for one link.",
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
			"EWMA of performance-marker throughput for one RSE.",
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

// LinkRate is one source/destination EWMA used by admission control.
type LinkRate struct {
	Src string
	Dst string
	Bps float64
}

// LinkRates returns the current per-link EWMA. Admission control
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
		v, ok := st.rate(now)
		if !ok {
			continue
		}
		out = append(out, LinkRate{Src: st.src, Dst: st.dst, Bps: v})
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
