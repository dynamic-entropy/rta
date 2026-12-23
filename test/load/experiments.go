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
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

func (r *runner) experiments(ctx context.Context, peak int) error {
	if err := r.waitIdle(); err != nil {
		return err
	}
	if r.store == nil {
		r.note("marker experiment needs fakestorage; skipped for this backend")
	} else {
		markers, err := r.markerExperiment(ctx, min(1000, peak))
		if err != nil {
			return err
		}
		r.study.Markers = markers
		if err := r.store.setEvery(ctx, r.opts.marker); err != nil {
			return err
		}
		if err := r.waitIdle(); err != nil {
			return err
		}
	}
	tokens, err := r.tokenExperiment(ctx, min(50, peak), min(100, peak))
	if err != nil {
		return err
	}
	r.study.Tokens = tokens
	return r.waitIdle()
}

func (r *runner) poolExperiment(ctx context.Context, n int) (*PoolResult, error) {
	if n < 1 {
		return nil, nil
	}
	out := &PoolResult{Jobs: n}
	cold, err := r.fastWave(ctx, n, "cold")
	if err != nil {
		return nil, err
	}
	out.ColdReused = cold.reused
	out.ColdHandshakes = cold.hands
	out.ColdResumed = cold.resumed
	out.ColdSeconds = cold.seconds
	time.Sleep(500 * time.Millisecond)
	met, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return nil, err
	}
	out.ColdIdle = met.gauges["rta_http_conns_idle"]
	warm, err := r.fastWave(ctx, n, "warm")
	if err != nil {
		return nil, err
	}
	out.WarmReused = warm.reused
	out.WarmHandshakes = warm.hands
	out.WarmResumed = warm.resumed
	out.WarmSeconds = warm.seconds
	return out, nil
}

type waveStats struct {
	reused  float64
	hands   float64
	resumed float64
	seconds float64
}

func (r *runner) fastWave(ctx context.Context, n int, wave string) (waveStats, error) {
	before, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return waveStats{}, err
	}
	ids, err := newIDs(n)
	if err != nil {
		return waveStats{}, err
	}
	start := time.Now()
	if err := r.publish(ctx, ids, "fast", opaqueToken(), "", ""); err != nil {
		return waveStats{}, err
	}
	if !r.waitKnown(ctx, ids, 2*time.Minute) {
		return waveStats{}, r.drainErr(ctx, wave, ids)
	}
	after, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return waveStats{}, err
	}
	return waveStats{
		reused:  after.gauges["rta_http_conn_reused_total"] - before.gauges["rta_http_conn_reused_total"],
		hands:   after.gauges["rta_tls_handshakes_total"] - before.gauges["rta_tls_handshakes_total"],
		resumed: sumResumed(after.gauges) - sumResumed(before.gauges),
		seconds: time.Since(start).Seconds(),
	}, nil
}

type errString string

func (e errString) Error() string { return string(e) }

func (r *runner) markerExperiment(ctx context.Context, n int) (*MarkerResult, error) {
	if n < 1 {
		return nil, nil
	}
	quietCPU, err := r.markerHold(ctx, n, 0)
	if err != nil {
		return nil, err
	}
	if err := r.waitIdle(); err != nil {
		return nil, err
	}
	busyCPU, err := r.markerHold(ctx, n, time.Second)
	if err != nil {
		return nil, err
	}
	ns, allocs, iters := benchParse()
	return &MarkerResult{
		Concurrency: n,
		QuietEvery:  "0s",
		QuietCPU:    quietCPU,
		BusyEvery:   "1s",
		BusyCPU:     busyCPU,
		ParseNs:     ns,
		ParseAllocs: allocs,
		ParseIters:  iters,
	}, nil
}

func (r *runner) markerHold(ctx context.Context, n int, every time.Duration) (float64, error) {
	if err := r.store.setEvery(ctx, every); err != nil {
		return 0, err
	}
	ids, err := newIDs(n)
	if err != nil {
		return 0, err
	}
	if err := r.publish(ctx, ids, "hold", opaqueToken(), "", ""); err != nil {
		return 0, err
	}
	if _, reason, err := r.waitActive(n, rampTimeout(n), ids); err != nil {
		return 0, err
	} else if reason != "" {
		_, _, _ = r.finishPoint(ctx, ids)
		return math.NaN(), nil
	}
	samples, err := r.sampleFor(15*time.Second, time.Second)
	if _, ok := errors.AsType[stopReason](err); ok {
		err = nil
	}
	if err != nil {
		_, _, _ = r.finishPoint(ctx, ids)
		return 0, err
	}
	agent, _ := summarize(samples)
	if _, _, err := r.finishPoint(ctx, ids); err != nil {
		return 0, err
	}
	return agent.CPUMedian, nil
}

func benchParse() (nsPerOp, allocsPerOp float64, iters int) {
	body := []byte(markerBlock(1_700_000_000, 1<<20) + "success: Created\n")
	if _, err := perfmarker.Parse(bytes.NewReader(body), nil); err != nil {
		return math.NaN(), math.NaN(), 0
	}
	const n = 10000
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	for range n {
		_, _ = perfmarker.Parse(bytes.NewReader(body), nil)
	}
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	return float64(elapsed.Nanoseconds()) / n, float64(after.Mallocs-before.Mallocs) / n, n
}

func (r *runner) tokenExperiment(ctx context.Context, missN, hitN int) (*TokenResult, error) {
	out := &TokenResult{MissJobs: missN, HitJobs: hitN}
	before, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return nil, err
	}
	baseReqs := r.tokenReqs.Load()
	if missN > 0 {
		start := time.Now()
		if err := r.publishMiss(ctx, missN); err != nil {
			return nil, err
		}
		out.MissSeconds = time.Since(start).Seconds()
	}
	out.MissRequests = int(r.tokenReqs.Load() - baseReqs)
	afterMiss, err := scrapeMetrics(ctx, r.metricsURL)
	if err != nil {
		return nil, err
	}
	h := subHist(afterMiss.histograms["rta_token_refresh_seconds"], before.histograms["rta_token_refresh_seconds"])
	out.RefreshP50 = quantile(0.50, h)
	out.RefreshP99 = quantile(0.99, h)
	out.RefreshMean = histMean(h)
	if err := r.waitIdle(); err != nil {
		return nil, err
	}
	hitBase := r.tokenReqs.Load()
	if hitN > 0 {
		ids, err := newIDs(hitN)
		if err != nil {
			return nil, err
		}
		start := time.Now()
		short := jwtExp(time.Now().Add(30 * time.Second).Unix())
		if err := r.publish(ctx, ids, "fast", short, rseID(8_000_000), rseID(8_000_001)); err != nil {
			return nil, err
		}
		if !r.waitKnown(ctx, ids, 3*time.Minute) {
			return nil, r.drainErr(ctx, "hit", ids)
		}
		out.HitSeconds = time.Since(start).Seconds()
	}
	out.HitRequests = int(r.tokenReqs.Load() - hitBase)
	direct := r.directToken(ctx, 200)
	out.DirectSamples = len(direct)
	out.DirectP50 = pct(direct, 0.50)
	out.DirectP99 = pct(direct, 0.99)
	return out, r.waitIdle()
}

func (r *runner) publishMiss(ctx context.Context, n int) error {
	ids, err := newIDs(n)
	if err != nil {
		return err
	}
	short := jwtExp(time.Now().Add(30 * time.Second).Unix())
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(32)
	for i, id := range ids {
		eg.Go(func() error {
			if err := r.publishOne(egCtx, id, "fast", short, rseID(i+1), rseID(100000+i)); err != nil {
				return err
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	// errgroup cancels egCtx when Wait returns, so the result wait
	// has to use the caller context.
	if !r.waitKnown(ctx, ids, 3*time.Minute) {
		return r.drainErr(ctx, "miss", ids)
	}
	return nil
}

func (r *runner) drainErr(ctx context.Context, wave string, ids []string) error {
	known := r.known(ids)
	active := 0.0
	if met, err := scrapeMetrics(ctx, r.metricsURL); err == nil {
		active = met.gauges["rta_transfers_active"]
	}
	return fmt.Errorf("transfers did not finish: wave=%s known=%d/%d tokenReqs=%d rta_transfers_active=%g",
		wave, known, len(ids), r.tokenReqs.Load(), active)
}

func (r *runner) directToken(ctx context.Context, n int) []float64 {
	out := make([]float64, 0, n)
	for range n {
		if ctx.Err() != nil {
			return out
		}
		id := "directtokenprobe0000000000000000"
		req, err := msg.NewTokenRequest(&msg.TokenRequest{
			TransferID:      id,
			RequestID:       "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			RSEID:           dstID,
			Role:            msg.RoleDestination,
			MinValidSeconds: 60,
		})
		if err != nil {
			return out
		}
		raw, err := msg.Encode(req)
		if err != nil {
			return out
		}
		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		start := time.Now()
		reply, err := r.nc.RequestWithContext(reqCtx, "rta.v1.token."+voName, raw)
		cancel()
		if err != nil || reply == nil {
			continue
		}
		out = append(out, time.Since(start).Seconds())
	}
	return out
}

func (r *runner) waitConnsIdle(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if err := r.alive(); err != nil {
			return err
		}
		met, err := scrapeMetrics(r.ctx, r.metricsURL)
		if err != nil {
			return err
		}
		if met.gauges["rta_http_conns_open"] < 1 && met.gauges["rta_http_conns_idle"] < 1 {
			return nil
		}
		if time.Now().After(deadline) {
			return errString("storage connections stayed open after the pool experiment")
		}
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (r *runner) waitIdle() error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if err := r.alive(); err != nil {
			return err
		}
		met, err := scrapeMetrics(r.ctx, r.metricsURL)
		if err != nil {
			return err
		}
		if met.gauges["rta_transfers_active"] < 1 {
			return nil
		}
		if time.Now().After(deadline) {
			return errString("agent still had active transfers")
		}
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}
