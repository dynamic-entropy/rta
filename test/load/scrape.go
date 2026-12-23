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
	"bufio"
	"context"
	"io"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
)

type sample struct {
	le    float64
	count float64
}

type histogram struct {
	buckets []sample
	sum     float64
	count   float64
}

type metricSnap struct {
	gauges     map[string]float64
	histograms map[string]histogram
}

func scrapeMetrics(ctx context.Context, url string) (metricSnap, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) //nolint:gosec // G704: harness scrapes a local metrics URL it started
	if err != nil {
		return metricSnap{}, err
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // G704: harness scrapes a local metrics URL it started
	if err != nil {
		return metricSnap{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return metricSnap{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return metricSnap{}, errStatus(resp.StatusCode)
	}
	return parseMetrics(string(body)), nil
}

type errStatus int

func (e errStatus) Error() string {
	return "metrics status " + strconv.Itoa(int(e))
}

func parseMetrics(text string) metricSnap {
	out := metricSnap{gauges: map[string]float64{}, histograms: map[string]histogram{}}
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, value, ok := splitMetric(line)
		if !ok {
			continue
		}
		if base, kind, ok := histogramPart(name); ok {
			h := out.histograms[base]
			switch kind {
			case "bucket":
				le, convErr := strconv.ParseFloat(labels["le"], 64)
				if convErr != nil {
					continue
				}
				h.buckets = append(h.buckets, sample{le: le, count: value})
			case "sum":
				h.sum += value
			case "count":
				h.count += value
			}
			out.histograms[base] = h
			continue
		}
		{
			if len(labels) > 0 {
				out.gauges[name+labelKey(labels)] += value
			}
			out.gauges[name] += value
		}
	}
	for name, h := range out.histograms {
		sort.Slice(h.buckets, func(i, j int) bool { return h.buckets[i].le < h.buckets[j].le })
		out.histograms[name] = h
	}
	return out
}

func histogramPart(name string) (base, kind string, ok bool) {
	switch {
	case strings.HasSuffix(name, "_bucket"):
		return strings.TrimSuffix(name, "_bucket"), "bucket", true
	case strings.HasSuffix(name, "_sum"):
		base = strings.TrimSuffix(name, "_sum")
		if strings.HasSuffix(base, "_seconds") || strings.HasSuffix(base, "_bytes") {
			return base, "sum", true
		}
	case strings.HasSuffix(name, "_count"):
		base = strings.TrimSuffix(name, "_count")
		if strings.HasSuffix(base, "_seconds") || strings.HasSuffix(base, "_bytes") {
			return base, "count", true
		}
	}
	return "", "", false
}

func splitMetric(line string) (name string, labels map[string]string, value float64, ok bool) {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return "", nil, 0, false
	}
	value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
	if err != nil {
		return "", nil, 0, false
	}
	head := fields[0]
	labels = map[string]string{}
	if before, rest, found := strings.Cut(head, "{"); found {
		name = before
		raw := strings.TrimSuffix(rest, "}")
		for pair := range strings.SplitSeq(raw, ",") {
			k, v, found := strings.Cut(pair, "=")
			if !found {
				continue
			}
			labels[k] = strings.Trim(v, `"`)
		}
	} else {
		name = head
	}
	return name, labels, value, true
}

func labelKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
	}
	b.WriteByte('}')
	return b.String()
}

// sumResumed adds TLS handshakes that resumed a cached session.
func sumResumed(g map[string]float64) float64 {
	var n float64
	for series, v := range g {
		if strings.HasPrefix(series, "rta_tls_handshakes_total{") && strings.Contains(series, "resumed=true") {
			n += v
		}
	}
	return n
}

func subHist(after, before histogram) histogram {
	out := histogram{sum: after.sum - before.sum, count: after.count - before.count}
	prev := map[float64]float64{}
	for _, b := range before.buckets {
		prev[b.le] = b.count
	}
	for _, b := range after.buckets {
		count := b.count - prev[b.le]
		if count < 0 {
			count = 0
		}
		out.buckets = append(out.buckets, sample{le: b.le, count: count})
	}
	if out.count < 0 {
		out.count = 0
	}
	return out
}

// quantile is the Prometheus histogram_quantile estimate.
func quantile(q float64, h histogram) float64 {
	if len(h.buckets) == 0 || q < 0 || q > 1 || h.count == 0 {
		return math.NaN()
	}
	rank := q * h.buckets[len(h.buckets)-1].count
	if rank <= 0 {
		return 0
	}
	var prevLE, prevCount float64
	for _, b := range h.buckets {
		if b.count >= rank {
			if math.IsInf(b.le, 1) {
				return prevLE
			}
			span := b.count - prevCount
			if span <= 0 {
				return b.le
			}
			return prevLE + (rank-prevCount)/span*(b.le-prevLE)
		}
		prevLE = b.le
		prevCount = b.count
	}
	return prevLE
}

func histMean(h histogram) float64 {
	if h.count <= 0 {
		return math.NaN()
	}
	return h.sum / h.count
}

func medianFloat(xs []float64) float64 {
	clean := make([]float64, 0, len(xs))
	for _, v := range xs {
		if !math.IsNaN(v) {
			clean = append(clean, v)
		}
	}
	if len(clean) == 0 {
		return math.NaN()
	}
	sort.Float64s(clean)
	return clean[len(clean)/2]
}

func maxFloat(xs []float64) float64 {
	m := math.NaN()
	for _, v := range xs {
		if math.IsNaN(v) {
			continue
		}
		if math.IsNaN(m) || v > m {
			m = v
		}
	}
	return m
}

func medianUint(xs []uint64) uint64 {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]uint64(nil), xs...)
	slices.Sort(cp)
	return cp[len(cp)/2]
}

func maxUint(xs []uint64) uint64 {
	var m uint64
	for _, v := range xs {
		if v > m {
			m = v
		}
	}
	return m
}

func medianInt(xs []int) int {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]int(nil), xs...)
	sort.Ints(cp)
	return cp[len(cp)/2]
}

func maxInt(xs []int) int {
	m := 0
	for _, v := range xs {
		if v > m {
			m = v
		}
	}
	return m
}
