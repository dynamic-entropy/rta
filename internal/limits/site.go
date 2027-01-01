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

package limits

import (
	"context"
	"maps"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
)

// LinkRate is one source/destination throughput, in bytes per second.
// Ended, Measured, and Speed are described on SiteLoad.
type LinkRate struct {
	Src      string
	Dst      string
	Bps      float64
	Ended    float64
	Measured int
	Speed    float64
}

// RateSource is the live per-link throughput computed from HTTP-TPC
// performance markers. A nil source reports no throughput.
type RateSource interface {
	LinkRates() []LinkRate
}

// SetRates installs the live throughput source. Call it before any
// Acquire. A nil source leaves throughput at zero.
func (k *Keyed) SetRates(src RateSource) {
	if k == nil {
		return
	}
	k.rates = src
}

// RefreshRates republishes this replica's sample, rereads the fleet
// budget, and grants waiters whose sites have dropped under their
// caps. A gate with no throughput caps returns immediately.
func (k *Keyed) RefreshRates(ctx context.Context) error {
	if k == nil || !k.sitesOn {
		return nil
	}
	if ctx == nil {
		return nil
	}
	local := k.localSample()
	if k.fleet != nil && k.agent != "" {
		sample := ReplicaSample{
			Agent: k.agent,
			Sites: local,
		}
		if err := k.fleet.PublishRates(ctx, sample); err != nil {
			return err
		}
		snap, err := k.fleet.FleetRates(ctx)
		if err != nil {
			return err
		}
		k.mu.Lock()
		k.fleetSnap = snap
		k.selfSnap = sample
		k.mu.Unlock()
	}
	k.mu.Lock()
	if k.fleetMode() {
		k.nudgeLocked()
		k.mu.Unlock()
		return nil
	}
	k.grantSitesLocked()
	k.mu.Unlock()
	return nil
}

// SiteLoad returns the current in, out, and active counts for site.
func (k *Keyed) SiteLoad(site string) SiteLoad {
	if k == nil || site == "" {
		return SiteLoad{}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.viewLocked()[site]
}

// SiteLoads returns a copy of the current per-RSE view.
func (k *Keyed) SiteLoads() map[string]SiteLoad {
	if k == nil {
		return nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.viewLocked()
}

// Throttled is how many holding-queue jobs are waiting on a site
// throughput cap, keyed by RSE. A job waiting on both ends counts
// once for each RSE that is over its cap.
func (k *Keyed) Throttled() map[string]int {
	if k == nil || !k.sitesOn {
		return nil
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make(map[string]int)
	view := k.viewLocked()
	for _, b := range k.buckets {
		for i := range b.q {
			b.q[i].walk(func(w *Waiter) {
				if w == nil || w.granted || w.dropped {
					return
				}
				for _, site := range throttledSites(k.lim, w.target, view, k.probeLocked) {
					out[site]++
				}
			})
		}
	}
	return out
}

func (k *Keyed) localSample() map[string]SiteLoad {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.localLoadLocked()
}

func (k *Keyed) localLoadLocked() map[string]SiteLoad {
	out := make(map[string]SiteLoad)
	if k.rates != nil {
		for _, lr := range k.rates.LinkRates() {
			if lr.Bps < 0 {
				lr.Bps = 0
			}
			if lr.Src != "" {
				s := out[lr.Src]
				s.OutSpeed = meanSpeed(s.OutSpeed, s.OutMeasured, lr.Speed, lr.Measured)
				s.OutBps += lr.Bps
				s.OutEnded += lr.Ended
				s.OutMeasured += lr.Measured
				out[lr.Src] = s
			}
			if lr.Dst != "" {
				s := out[lr.Dst]
				s.InSpeed = meanSpeed(s.InSpeed, s.InMeasured, lr.Speed, lr.Measured)
				s.InBps += lr.Bps
				s.InEnded += lr.Ended
				s.InMeasured += lr.Measured
				out[lr.Dst] = s
			}
		}
	}
	for site, n := range k.outN {
		s := out[site]
		s.OutActive = n
		out[site] = s
	}
	for site, n := range k.inN {
		s := out[site]
		s.InActive = n
		out[site] = s
	}
	return out
}

func (k *Keyed) viewLocked() map[string]SiteLoad {
	local := k.localLoadLocked()
	if k.fleet == nil || k.agent == "" {
		return local
	}
	merged := cloneLoads(k.fleetSnap.Sites)
	if k.selfSnap.Agent == k.agent {
		merged = subLoads(merged, k.selfSnap.Sites)
	}
	return addLoads(merged, local)
}

func (k *Keyed) siteFitsLocked(t Target) bool {
	if !k.sitesOn {
		return true
	}
	return admitSite(k.lim, t, k.viewLocked(), k.probeLocked)
}

// probeEvery is how often a capped site admits a job while the speed of
// its transfers is unknown. Without it a burst that arrives before the
// first performance marker, about five seconds in, would pass any cap.
const probeEvery = time.Second

// probeLocked reports whether site may take another job of unknown speed.
func (k *Keyed) probeLocked(site string) bool {
	return time.Since(k.siteAt[site]) >= probeEvery
}

// meanSpeed combines two per-transfer speeds, weighted by how many
// transfers each was seen on. Zero means unknown and has no weight.
func meanSpeed(a float64, na int, b float64, nb int) float64 {
	if a <= 0 {
		return b
	}
	if b <= 0 {
		return a
	}
	wa, wb := float64(max(na, 1)), float64(max(nb, 1))
	return (a*wa + b*wb) / (wa + wb)
}

func admitSite(lim config.Limits, t Target, view map[string]SiteLoad, probe func(string) bool) bool {
	return len(throttledSites(lim, t, view, probe)) == 0
}

// flow is one direction of a site, or both added up.
type flow struct {
	bps    float64
	active int
	// cold means some active transfer has no known or expected rate.
	cold bool
}

// expected is the rate a direction will reach once every active transfer
// is measured. A transfer without a measurement counts at the usual speed.
// Bytes of finished transfers stand in for the unmeasured ones that took
// their place, so only the larger of the two counts.
func expected(bps, ended, speed float64, active, measured int) flow {
	fresh := float64(max(active-measured, 0))
	return flow{
		bps:    max(bps-ended, 0) + max(ended, fresh*speed),
		active: active,
		cold:   fresh > 0 && speed <= 0,
	}
}

func (f flow) allows(limit int64, probe bool) bool {
	if limit <= 0 || f.active <= 0 {
		return true
	}
	return f.bps < float64(limit) && (!f.cold || probe)
}

// siteAllows applies one RSE's caps. outgoing is true when this job
// would send from the RSE. incoming is true when this job would write
// to the RSE. probe allows one job whose speed is unknown. A direction
// with no active transfers is allowed even when a rate that has not
// expired is still over the cap.
func siteAllows(limit config.SiteLimit, load SiteLoad, outgoing, incoming, probe bool) bool {
	in := expected(load.InBps, load.InEnded, load.InSpeed, load.InActive, load.InMeasured)
	out := expected(load.OutBps, load.OutEnded, load.OutSpeed, load.OutActive, load.OutMeasured)
	total := flow{bps: in.bps + out.bps, active: in.active + out.active, cold: in.cold || out.cold}
	if outgoing && !out.allows(limit.MaxOutBps, probe) {
		return false
	}
	if incoming && !in.allows(limit.MaxInBps, probe) {
		return false
	}
	return total.allows(limit.MaxTotalBps, probe)
}

func throttledSites(lim config.Limits, t Target, view map[string]SiteLoad, probe func(string) bool) []string {
	var out []string
	if t.SrcRSE != "" && !siteAllows(lim.Site(t.SrcRSE), view[t.SrcRSE], true, t.SrcRSE == t.DstRSE, probe(t.SrcRSE)) {
		out = append(out, t.SrcRSE)
	}
	if t.DstRSE != "" && t.DstRSE != t.SrcRSE && !siteAllows(lim.Site(t.DstRSE), view[t.DstRSE], false, true, probe(t.DstRSE)) {
		out = append(out, t.DstRSE)
	}
	return out
}

func (k *Keyed) noteSiteLocked(t Target, delta int) {
	if !k.sitesOn {
		return
	}
	if delta > 0 {
		now := time.Now()
		for _, site := range siteKeys(t) {
			k.siteAt[site] = now
		}
	}
	if t.SrcRSE != "" {
		k.outN[t.SrcRSE] += delta
		if k.outN[t.SrcRSE] <= 0 {
			delete(k.outN, t.SrcRSE)
		}
	}
	if t.DstRSE != "" {
		k.inN[t.DstRSE] += delta
		if k.inN[t.DstRSE] <= 0 {
			delete(k.inN, t.DstRSE)
		}
	}
}

func (k *Keyed) indexSite(b *bucket) {
	if b == nil || b.onSite || b.waiting == 0 {
		return
	}
	b.onSite = true
	for _, site := range siteKeys(b.target) {
		set := k.siteWait[site]
		if set == nil {
			set = make(map[*bucket]struct{})
			k.siteWait[site] = set
		}
		set[b] = struct{}{}
	}
}

func (k *Keyed) unindexSite(b *bucket) {
	if b == nil || !b.onSite {
		return
	}
	b.onSite = false
	for _, site := range siteKeys(b.target) {
		set := k.siteWait[site]
		delete(set, b)
		if len(set) == 0 {
			delete(k.siteWait, site)
		}
	}
}

func siteKeys(t Target) []string {
	var keys []string
	if t.SrcRSE != "" {
		keys = append(keys, t.SrcRSE)
	}
	if t.DstRSE != "" && t.DstRSE != t.SrcRSE {
		keys = append(keys, t.DstRSE)
	}
	return keys
}

func (k *Keyed) grantSitesLocked() {
	seen := make(map[*bucket]struct{})
	for _, b := range k.buckets {
		if b.waiting == 0 {
			continue
		}
		if _, ok := seen[b]; ok {
			continue
		}
		seen[b] = struct{}{}
		k.grantWhile(b)
	}
}

func cloneLoads(in map[string]SiteLoad) map[string]SiteLoad {
	return maps.Clone(in)
}

func addLoads(dst, src map[string]SiteLoad) map[string]SiteLoad {
	if dst == nil {
		dst = make(map[string]SiteLoad, len(src))
	}
	for k, v := range src {
		cur := dst[k]
		cur.InSpeed = meanSpeed(cur.InSpeed, cur.InMeasured, v.InSpeed, v.InMeasured)
		cur.OutSpeed = meanSpeed(cur.OutSpeed, cur.OutMeasured, v.OutSpeed, v.OutMeasured)
		cur.InBps += v.InBps
		cur.OutBps += v.OutBps
		cur.InEnded += v.InEnded
		cur.OutEnded += v.OutEnded
		cur.InMeasured += v.InMeasured
		cur.OutMeasured += v.OutMeasured
		cur.InActive += v.InActive
		cur.OutActive += v.OutActive
		dst[k] = cur
	}
	return dst
}

func subLoads(dst, src map[string]SiteLoad) map[string]SiteLoad {
	if dst == nil {
		return map[string]SiteLoad{}
	}
	for k, v := range src {
		// Speed is a mean, so there is nothing to subtract.
		cur := dst[k]
		cur.InBps = max(cur.InBps-v.InBps, 0)
		cur.OutBps = max(cur.OutBps-v.OutBps, 0)
		cur.InActive = max(cur.InActive-v.InActive, 0)
		cur.OutActive = max(cur.OutActive-v.OutActive, 0)
		cur.InEnded = max(cur.InEnded-v.InEnded, 0)
		cur.OutEnded = max(cur.OutEnded-v.OutEnded, 0)
		cur.InMeasured = max(cur.InMeasured-v.InMeasured, 0)
		cur.OutMeasured = max(cur.OutMeasured-v.OutMeasured, 0)
		dst[k] = cur
	}
	return dst
}

// SumRates folds replica samples that are still live at now.
func SumRates(samples []ReplicaSample, now time.Time) FleetRates {
	out := FleetRates{Sites: make(map[string]SiteLoad)}
	for _, sample := range samples {
		if !sample.Live(now) {
			continue
		}
		out.Sites = addLoads(out.Sites, sample.Sites)
	}
	return out
}
