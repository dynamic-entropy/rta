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
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/dynamic-entropy/rta/internal/msg"
)

const (
	rssStop  = 3 << 30
	memFloor = 800 << 20
	jobSubj  = "rta.v1.jobs.normal.atlas." + dstRSE
)

type stopReason struct{ text string }

func (e stopReason) Error() string { return e.text }

func (r *runner) runPoint(ctx context.Context, target int, capture bool) (Point, error) {
	point := Point{Target: target}
	ids, err := newIDs(target)
	if err != nil {
		return point, err
	}
	before, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return point, err
	}
	rampStart := time.Now()
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return point, err
	}
	reached, reason, err := r.waitActive(target, rampTimeout(target), ids)
	point.RampSeconds = time.Since(rampStart).Seconds()
	point.Reached = reached
	if err != nil {
		return point, err
	}
	after, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return point, err
	}
	h := subHist(after.histograms["rta_queue_wait_seconds"], before.histograms["rta_queue_wait_seconds"])
	point.PickupP50 = quantile(0.50, h)
	point.PickupP99 = quantile(0.99, h)
	point.PickupMean = histMean(h)
	point.Handshakes = after.gauges["rta_tls_handshakes_total"] - before.gauges["rta_tls_handshakes_total"]
	point.Resumed = sumResumed(after.gauges) - sumResumed(before.gauges)
	if reason != "" {
		point.Reason = reason
		point.Failed = r.stateCount(ids, string(msg.StatusFailed))
		_, _, _ = r.finishPoint(ctx, ids)
		return point, nil
	}
	samples, serr := r.sampleFor(r.opts.sample, time.Second)
	if serr != nil {
		if stop, ok := errors.AsType[stopReason](serr); ok {
			point.Reason = stop.text
			point.Samples = samples
			point.Agent, point.NATS = summarize(samples)
			point.ConnsOpen, point.ConnsIdle = connMedians(samples)
			_, _, _ = r.finishPoint(ctx, ids)
			return point, nil
		}
		return point, serr
	}
	point.Samples = samples
	point.Agent, point.NATS = summarize(samples)
	point.ConnsOpen, point.ConnsIdle = connMedians(samples)
	if capture {
		saved, perr := saveProfiles(ctx, r.pprofURL, r.profDir, "peak")
		if perr != nil {
			r.note("peak profiles: " + perr.Error())
		} else {
			r.study.Profiles = saved
		}
	}
	cancelN := r.opts.cancels
	cancelN = min(cancelN, target/2)
	if cancelN < 1 && target > 1 {
		cancelN = 1
	}
	lats, timeouts, err := r.probeCancels(ctx, ids, cancelN)
	if err != nil {
		return point, err
	}
	point.Cancels = len(lats)
	point.CancelTimeouts = timeouts
	point.CancelP50 = pct(lats, 0.50)
	point.CancelP99 = pct(lats, 0.99)
	rate, incomplete, err := r.finishPoint(ctx, ids)
	if err != nil {
		return point, err
	}
	point.PublishRate = rate
	point.DrainIncomplete = incomplete
	point.Failed = r.stateCount(ids, string(msg.StatusFailed))
	lags := r.lags(ids)
	point.StartLagP50 = pct(lags, 0.50)
	point.StartLagP99 = pct(lags, 0.99)
	if point.Failed > 0 {
		point.Reason = fmt.Sprintf("%d of %d transfers failed", point.Failed, target)
		return point, nil
	}
	if point.DrainIncomplete {
		point.Reason = "drain did not finish inside the timeout"
		return point, nil
	}
	point.Stable = true
	return point, nil
}

func rampTimeout(target int) time.Duration {
	d := 30*time.Second + time.Duration(target/50)*time.Second
	d = min(d, 8*time.Minute)
	return d
}

func (r *runner) publish(ctx context.Context, ids []string, pace, token, srcRSEID, dstRSEID string) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(32)
	for _, id := range ids {
		eg.Go(func() error {
			return r.publishOne(ctx, id, pace, token, srcRSEID, dstRSEID)
		})
	}
	return eg.Wait()
}

func (r *runner) publishOne(ctx context.Context, id, pace, token, srcRSEID, dstRSEID string) error {
	when := time.Now().UTC()
	src := r.baseURL + "/src/" + id
	dst := r.baseURL + "/" + pace + "/" + id
	if r.xrootd {
		src = r.opts.xrootdSrc + "/" + id
		dst = r.opts.xrootdDst + "/" + id
	}
	job, err := buildJob(jobSpec{
		id: id, src: src, dst: dst, token: token, when: when,
		srcID: srcRSEID, dstID: dstRSEID,
	})
	if err != nil {
		return err
	}
	raw, err := msg.Encode(job)
	if err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	_, err = r.js.PublishMsg(pctx, &nats.Msg{Subject: jobSubj, Data: raw}, natsjs.WithMsgID(id))
	if err != nil {
		return fmt.Errorf("publish %s: %w", id, err)
	}
	return nil
}

func (r *runner) waitActive(target int, timeout time.Duration, ids []string) (int, string, error) {
	deadline := time.Now().Add(timeout)
	need := target
	var reached int
	for {
		if err := r.alive(); err != nil {
			return reached, "", err
		}
		met, err := scrapeMetrics(r.ctx, r.metricsURL)
		if err != nil {
			return reached, "", err
		}
		reached = int(met.gauges["rta_transfers_active"])
		failed := r.stateCount(ids, string(msg.StatusFailed))
		if failed >= 3 && failed*50 > target {
			return reached, fmt.Sprintf("%d failures before reaching concurrency", failed), nil
		}
		if reason, err := r.hostPressure(); err != nil || reason != "" {
			if err != nil {
				return reached, "", err
			}
			return reached, reason, nil
		}
		if reached >= need {
			return reached, "", nil
		}
		if time.Now().After(deadline) {
			return reached, fmt.Sprintf("reached %d of %d before the ramp timeout", reached, target), nil
		}
		select {
		case <-r.ctx.Done():
			return reached, "", r.ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (r *runner) hostPressure() (string, error) {
	_, avail, err := meminfo()
	if err != nil {
		return "", err
	}
	if avail < memFloor {
		return fmt.Sprintf("stopped: MemAvailable %d bytes is below %d", avail, memFloor), nil
	}
	if r.agentPID == 0 {
		return "", nil
	}
	proc, err := readProc(r.agentPID)
	if err != nil {
		return "", err
	}
	if proc.RSSBytes > rssStop {
		return fmt.Sprintf("stopped: agent RSS %d bytes crossed %d", proc.RSSBytes, rssStop), nil
	}
	return "", nil
}

func (r *runner) sampleFor(d, every time.Duration) ([]ResourceSample, error) {
	prevA, err := readProc(r.agentPID)
	if err != nil {
		return nil, err
	}
	prevN, err := readProcSum(r.cl.pids())
	if err != nil {
		return nil, err
	}
	last := time.Now()
	deadline := last.Add(d)
	var out []ResourceSample
	for {
		select {
		case <-r.ctx.Done():
			return out, r.ctx.Err()
		case <-time.After(every):
		}
		if err := r.alive(); err != nil {
			return out, err
		}
		now := time.Now()
		s, a, n, err := r.observe(prevA, prevN, now.Sub(last))
		if err != nil {
			return out, err
		}
		prevA, prevN, last = a, n, now
		out = append(out, s)
		if reason, err := r.hostPressure(); err != nil || reason != "" {
			if err != nil {
				return out, err
			}
			return out, stopReason{text: reason}
		}
		if !now.Before(deadline) {
			return out, nil
		}
	}
}

func (r *runner) observe(prevA, prevN procSample, dt time.Duration) (ResourceSample, procSample, procSample, error) {
	a, err := readProc(r.agentPID)
	if err != nil {
		return ResourceSample{}, procSample{}, procSample{}, err
	}
	n, err := readProcSum(r.cl.pids())
	if err != nil {
		return ResourceSample{}, procSample{}, procSample{}, err
	}
	rt, err := fetchRuntime(r.ctx, r.pprofURL)
	if err != nil {
		return ResourceSample{}, procSample{}, procSample{}, err
	}
	met, err := scrapeMetrics(r.ctx, r.metricsURL)
	if err != nil {
		return ResourceSample{}, procSample{}, procSample{}, err
	}
	mem, stor, err := jszSum(r.ctx, r.cl)
	if err != nil {
		return ResourceSample{}, procSample{}, procSample{}, err
	}
	var disk int64
	for _, spec := range r.cl.specs {
		nbytes, err := dirBytes(spec.Store)
		if err != nil {
			return ResourceSample{}, procSample{}, procSample{}, err
		}
		disk += nbytes
	}
	s := ResourceSample{
		AgentRSS:   a.RSSBytes,
		HeapAlloc:  rt.HeapAlloc,
		Goroutines: rt.Goroutines,
		AgentFDs:   a.FDs,
		ConnsOpen:  met.gauges["rta_http_conns_open"],
		ConnsIdle:  met.gauges["rta_http_conns_idle"],
		Active:     met.gauges["rta_transfers_active"],
		NATSRSS:    n.RSSBytes,
		NATSFDs:    n.FDs,
		JSMemory:   mem,
		JSStorage:  stor,
		Disk:       disk,
	}
	if dt > 0 {
		s.AgentCPU = (a.CPUSeconds - prevA.CPUSeconds) / dt.Seconds()
		s.NATSCPU = (n.CPUSeconds - prevN.CPUSeconds) / dt.Seconds()
	}
	return s, a, n, nil
}

func (r *runner) probeCancels(ctx context.Context, ids []string, n int) ([]float64, int, error) {
	chosen := r.inflight(ids, n)
	var lats []float64
	timeouts := 0
	for _, id := range chosen {
		if err := ctx.Err(); err != nil {
			return lats, timeouts, err
		}
		start := time.Now()
		if err := r.putCancel(ctx, id); err != nil {
			return lats, timeouts, err
		}
		lat, ok := r.waitState(id, string(msg.StatusCanceled), 15*time.Second, start)
		if !ok {
			timeouts++
			continue
		}
		lats = append(lats, lat)
	}
	return lats, timeouts, nil
}

func (r *runner) putCancel(ctx context.Context, id string) error {
	c, err := msg.NewCancel(&msg.Cancel{
		TransferID: id,
		RequestID:  id,
		Reason:     "load probe",
		IssuedAt:   time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	raw, err := msg.Encode(c)
	if err != nil {
		return err
	}
	putCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := r.kv.Put(putCtx, id, raw); err != nil {
		return err
	}
	return nil
}

func (r *runner) finishPoint(ctx context.Context, ids []string) (float64, bool, error) {
	known := r.known(ids)
	if r.store != nil {
		relCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := r.store.release(relCtx)
		cancel()
		if err != nil {
			return 0, true, err
		}
	}
	start := time.Now()
	// A completion burst of several thousand results can take minutes.
	// The timeout is long enough to measure that rate instead of cutting it off.
	timeout := 3*time.Minute + time.Duration(len(ids)/10)*time.Second
	incomplete := !r.waitKnown(ctx, ids, timeout)
	elapsed := time.Since(start).Seconds()
	if elapsed <= 0 {
		elapsed = 0.001
	}
	arrived := r.known(ids) - known
	arrived = max(arrived, 0)
	return float64(arrived) / elapsed, incomplete, nil
}

func summarize(samples []ResourceSample) (agent, nats ResourceSummary) {
	if len(samples) == 0 {
		return agent, nats
	}
	var cpuA, cpuN []float64
	var rssA, heap, rssN []uint64
	var g, fdA, fdN []int
	var mem, stor, disk []int64
	for _, s := range samples {
		cpuA = append(cpuA, s.AgentCPU)
		cpuN = append(cpuN, s.NATSCPU)
		rssA = append(rssA, s.AgentRSS)
		heap = append(heap, s.HeapAlloc)
		rssN = append(rssN, s.NATSRSS)
		g = append(g, s.Goroutines)
		fdA = append(fdA, s.AgentFDs)
		fdN = append(fdN, s.NATSFDs)
		mem = append(mem, s.JSMemory)
		stor = append(stor, s.JSStorage)
		disk = append(disk, s.Disk)
	}
	agent = ResourceSummary{
		CPUMedian: medianFloat(cpuA), CPUMax: maxFloat(cpuA),
		RSSMedian: medianUint(rssA), RSSMax: maxUint(rssA),
		HeapMedian: medianUint(heap), HeapMax: maxUint(heap),
		GoroutineMed: medianInt(g), GoroutineMax: maxInt(g),
		FDMedian: medianInt(fdA), FDMax: maxInt(fdA),
	}
	nats = ResourceSummary{
		CPUMedian: medianFloat(cpuN), CPUMax: maxFloat(cpuN),
		RSSMedian: medianUint(rssN), RSSMax: maxUint(rssN),
		FDMedian: medianInt(fdN), FDMax: maxInt(fdN),
		MemoryMedian: medianInt64(mem), MemoryMax: maxInt64(mem),
		StorageMedian: medianInt64(stor), StorageMax: maxInt64(stor),
		DiskMedian: medianInt64(disk), DiskMax: maxInt64(disk),
	}
	return agent, nats
}

func connMedians(samples []ResourceSample) (open, idle float64) {
	var o, i []float64
	for _, s := range samples {
		o = append(o, s.ConnsOpen)
		i = append(i, s.ConnsIdle)
	}
	return medianFloat(o), medianFloat(i)
}

func pct(xs []float64, q float64) float64 {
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
	i := int(math.Round(q * float64(len(clean)-1)))
	i = max(i, 0)
	if i >= len(clean) {
		i = len(clean) - 1
	}
	return clean[i]
}

func medianInt64(xs []int64) int64 {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]int64(nil), xs...)
	slices.Sort(cp)
	return cp[len(cp)/2]
}

func maxInt64(xs []int64) int64 {
	var m int64
	for _, v := range xs {
		if v > m {
			m = v
		}
	}
	return m
}
