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

// LinkRate is one source/destination EWMA, in bytes per second.
type LinkRate struct {
	Src string
	Dst string
	Bps float64
}

// RateSource is the live per-link EWMA computed from HTTP-TPC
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
				for _, site := range throttledSites(k.lim, w.target, view) {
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
				s.OutBps += lr.Bps
				out[lr.Src] = s
			}
			if lr.Dst != "" {
				s := out[lr.Dst]
				s.InBps += lr.Bps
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
	return admitSite(k.lim, t, k.viewLocked())
}

func admitSite(lim config.Limits, t Target, view map[string]SiteLoad) bool {
	if t.SrcRSE != "" && !siteAllows(lim.Site(t.SrcRSE), view[t.SrcRSE], true, t.SrcRSE == t.DstRSE) {
		return false
	}
	if t.DstRSE != "" && t.DstRSE != t.SrcRSE && !siteAllows(lim.Site(t.DstRSE), view[t.DstRSE], false, true) {
		return false
	}
	return true
}

// siteAllows applies one RSE's caps. outgoing is true when this job
// would send from the RSE. incoming is true when this job would write
// to the RSE. A direction with no active transfers is allowed even
// when a stale EWMA is still over the cap.
func siteAllows(limit config.SiteLimit, load SiteLoad, outgoing, incoming bool) bool {
	totalActive := load.InActive + load.OutActive
	totalBps := load.InBps + load.OutBps
	if outgoing && limit.MaxOutBps > 0 && load.OutActive > 0 && load.OutBps >= float64(limit.MaxOutBps) {
		return false
	}
	if incoming && limit.MaxInBps > 0 && load.InActive > 0 && load.InBps >= float64(limit.MaxInBps) {
		return false
	}
	if limit.MaxTotalBps > 0 && totalActive > 0 && totalBps >= float64(limit.MaxTotalBps) {
		return false
	}
	return true
}

func throttledSites(lim config.Limits, t Target, view map[string]SiteLoad) []string {
	var out []string
	if t.SrcRSE != "" && !siteAllows(lim.Site(t.SrcRSE), view[t.SrcRSE], true, t.SrcRSE == t.DstRSE) {
		out = append(out, t.SrcRSE)
	}
	if t.DstRSE != "" && t.DstRSE != t.SrcRSE && !siteAllows(lim.Site(t.DstRSE), view[t.DstRSE], false, true) {
		out = append(out, t.DstRSE)
	}
	return out
}

func (k *Keyed) noteSiteLocked(t Target, delta int) {
	if !k.sitesOn {
		return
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
		cur.InBps += v.InBps
		cur.OutBps += v.OutBps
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
		cur := dst[k]
		cur.InBps -= v.InBps
		cur.OutBps -= v.OutBps
		cur.InActive -= v.InActive
		cur.OutActive -= v.OutActive
		if cur.InBps < 0 {
			cur.InBps = 0
		}
		if cur.OutBps < 0 {
			cur.OutBps = 0
		}
		if cur.InActive < 0 {
			cur.InActive = 0
		}
		if cur.OutActive < 0 {
			cur.OutActive = 0
		}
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
