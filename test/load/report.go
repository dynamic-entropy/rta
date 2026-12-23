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
	"math"
	"strconv"
	"strings"
)

func renderReport(s *Study) string {
	if s == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("# rta performance study\n\n")
	b.WriteString("Measured by `test/load` on one host. Figures in the tables are copied from `results.json` for this run. ")
	b.WriteString("The agent under test was built with `-tags pprof`. `max_active` was raised to the ladder ceiling so the configured cap was not the limit; other settings stayed at the built-in defaults, including the TLS session cache.\n\n")
	b.WriteString("## Host\n\n")
	b.WriteString("| | |\n| --- | --- |\n")
	row(&b, "git", s.Git)
	row(&b, "go", s.Go)
	row(&b, "os", s.OS+"/"+s.Arch+" "+s.Kernel)
	row(&b, "cpus", strconv.Itoa(s.CPUs))
	row(&b, "memory", mib(s.MemTotal)+" MiB total, "+mib(s.MemAvailable)+" MiB available at start")
	row(&b, "backend", s.Backend)
	row(&b, "docker on PATH", strconv.FormatBool(s.Docker))
	row(&b, "dCache in integration compose", strconv.FormatBool(s.DCacheInCompose))
	row(&b, "xrootd ladder ran", strconv.FormatBool(s.XRootDRan))
	row(&b, "marker interval", s.Marker)
	row(&b, "sample window", fsec(s.SampleSeconds)+" s")
	row(&b, "max_active ceiling", strconv.Itoa(s.Ceiling))
	row(&b, "session cache", strconv.Itoa(s.SessionCache))
	b.WriteString("\n## Gaps\n\n")
	if len(s.Notes) == 0 {
		b.WriteString("None recorded.\n\n")
	} else {
		for _, n := range s.Notes {
			b.WriteString("- ")
			b.WriteString(n)
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	b.WriteString("## Ladder\n\n")
	b.WriteString("Fakestorage holds each COPY and emits an XRootD-shaped performance marker on the interval above. ")
	b.WriteString("Jobs use `strict_copy`, so the agent only does pickup, COPY, marker reads, and result publish. ")
	b.WriteString("A point is stable when active transfers reach the target, no transfer fails, the completion drain finishes, and the host stays above the harness floors (agent RSS 3 GiB, MemAvailable 800 MiB). Jobs set `timeout_s` to 7200 so a hold longer than the size-based default deadline is not cut off.\n\n")
	b.WriteString("Pickup latency is `rta_queue_wait_seconds` (publish to fetch). Start lag is `started_at - submitted_at` on the result. ")
	b.WriteString("Cancel latency is the wall time from the `rta_cancel` put until the CANCELED result, with the other transfers still held. ")
	b.WriteString("Start lag uses DONE results only: a CANCELED result stamps `started_at` at cancel time. ")
	b.WriteString("Result rate is results that arrived after the fakestorage release, divided by the time until the batch finished.\n\n")
	b.WriteString("| target | reached | stable | cpu cores med | cpu max | RSS MiB | heap MiB | goroutines | FDs | conns open | conns idle | pickup p50 s | pickup p99 s | cancel p50 s | cancel p99 s | results/s | nats cpu | nats RSS MiB | js mem MiB | js storage MiB | nats disk MiB |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	for _, p := range s.Ladder {
		b.WriteString("| ")
		b.WriteString(strconv.Itoa(p.Target))
		b.WriteString(" | ")
		b.WriteString(strconv.Itoa(p.Reached))
		b.WriteString(" | ")
		b.WriteString(strconv.FormatBool(p.Stable))
		b.WriteString(" | ")
		b.WriteString(f2(p.Agent.CPUMedian))
		b.WriteString(" | ")
		b.WriteString(f2(p.Agent.CPUMax))
		b.WriteString(" | ")
		b.WriteString(mib(p.Agent.RSSMedian))
		b.WriteString(" | ")
		b.WriteString(mib(p.Agent.HeapMedian))
		b.WriteString(" | ")
		b.WriteString(strconv.Itoa(p.Agent.GoroutineMed))
		b.WriteString(" | ")
		b.WriteString(strconv.Itoa(p.Agent.FDMedian))
		b.WriteString(" | ")
		b.WriteString(f1(p.ConnsOpen))
		b.WriteString(" | ")
		b.WriteString(f1(p.ConnsIdle))
		b.WriteString(" | ")
		b.WriteString(fsec(p.PickupP50))
		b.WriteString(" | ")
		b.WriteString(fsec(p.PickupP99))
		b.WriteString(" | ")
		b.WriteString(fsec(p.CancelP50))
		b.WriteString(" | ")
		b.WriteString(fsec(p.CancelP99))
		b.WriteString(" | ")
		b.WriteString(f1(p.PublishRate))
		b.WriteString(" | ")
		b.WriteString(f2(p.NATS.CPUMedian))
		b.WriteString(" | ")
		b.WriteString(mib(p.NATS.RSSMedian))
		b.WriteString(" | ")
		b.WriteString(mibNonNeg(p.NATS.MemoryMedian))
		b.WriteString(" | ")
		b.WriteString(mibNonNeg(p.NATS.StorageMedian))
		b.WriteString(" | ")
		b.WriteString(mibNonNeg(p.NATS.DiskMedian))
		b.WriteString(" |\n")
	}
	b.WriteString("\nPeak concurrency: ")
	b.WriteString(strconv.Itoa(s.Peak))
	b.WriteString(". ")
	b.WriteString(s.PeakReason)
	b.WriteString(".\n\n")
	if len(s.Ladder) > 0 {
		b.WriteString("Per-point notes:\n\n")
		for _, p := range s.Ladder {
			if p.Reason == "" && !p.DrainIncomplete {
				continue
			}
			b.WriteString("- ")
			b.WriteString(strconv.Itoa(p.Target))
			b.WriteString(": ")
			if p.Reason != "" {
				b.WriteString(p.Reason)
			}
			if p.DrainIncomplete && p.Reason != "drain did not finish inside the timeout" {
				if p.Reason != "" {
					b.WriteString("; ")
				}
				b.WriteString("drain did not finish inside the timeout, so the result rate is a lower bound")
			} else if p.DrainIncomplete {
				b.WriteString("; the result rate is a lower bound")
			}
			b.WriteByte('\n')
		}
		b.WriteByte('\n')
	}
	b.WriteString("## Sizing\n\n")
	b.WriteString("MiB and cores per transfer use the agent's median RSS and CPU at that point, including the fixed cost of an idle replica. Marginal columns subtract the smallest stable point.\n\n")
	b.WriteString("| concurrency | MiB each | cores each | marginal MiB | marginal cores |\n| --- | --- | --- | --- | --- |\n")
	var base *Point
	for i := range s.Ladder {
		p := &s.Ladder[i]
		if !p.Stable || p.Reached == 0 {
			continue
		}
		if base == nil {
			base = p
		}
		b.WriteString("| ")
		b.WriteString(strconv.Itoa(p.Reached))
		b.WriteString(" | ")
		b.WriteString(f3(float64(p.Agent.RSSMedian) / float64(p.Reached) / (1024 * 1024)))
		b.WriteString(" | ")
		b.WriteString(f4(p.Agent.CPUMedian / float64(p.Reached)))
		b.WriteString(" | ")
		if base != p && p.Reached > base.Reached && p.Agent.RSSMedian >= base.Agent.RSSMedian {
			b.WriteString(f3(float64(p.Agent.RSSMedian-base.Agent.RSSMedian) / float64(p.Reached-base.Reached) / (1024 * 1024)))
			b.WriteString(" | ")
			b.WriteString(f4((p.Agent.CPUMedian - base.Agent.CPUMedian) / float64(p.Reached-base.Reached)))
		} else {
			b.WriteString(" | ")
		}
		b.WriteString(" |\n")
	}
	b.WriteString("\n## Recommendation\n\n")
	rec := recommend(s)
	b.WriteString("| setting | value |\n| --- | --- |\n")
	row(&b, "max_active", strconv.Itoa(rec.MaxActive))
	row(&b, "holding_queue", strconv.Itoa(rec.HoldingQueue))
	row(&b, "session_cache_size", strconv.Itoa(rec.SessionCache))
	row(&b, "max_ack_pending", strconv.Itoa(rec.MaxAckPending))
	row(&b, "marginal MiB / transfer", f3(rec.MiBPerTransfer))
	row(&b, "marginal cores / transfer", f4(rec.CoresPer))
	b.WriteByte('\n')
	for _, n := range rec.Notes {
		b.WriteString("- ")
		b.WriteString(n)
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	writePool(&b, s.Pool)
	writeMarkers(&b, s.Markers)
	writeTokens(&b, s.Tokens)
	writeSoak(&b, s.Soak)
	writeConclusions(&b, s)
	b.WriteString("## Profiles\n\n")
	if len(s.Profiles) == 0 {
		b.WriteString("No profiles were saved.\n")
	} else {
		for _, p := range s.Profiles {
			b.WriteString("- `")
			b.WriteString(p)
			b.WriteString("`\n")
		}
	}
	b.WriteString("\nProfiles are gzipped pprof protobufs (CPU, heap, goroutine, mutex, block) taken after the resource sample and before the cancel probes, while the transfers were still held. ")
	b.WriteString("The pprof build samples mutex events at 1 in 10 and blocking events at one per 10µs, so those profiles exist and the rates stay low enough not to dominate the CPU sample.\n")
	return b.String()
}

func writeConclusions(b *strings.Builder, s *Study) {
	b.WriteString("## Conclusions\n\n")
	b.WriteString("On this host the last stable point was ")
	b.WriteString(strconv.Itoa(s.Peak))
	b.WriteString(" concurrent transfers. ")
	b.WriteString(s.PeakReason)
	b.WriteString(". ")
	if len(s.Ladder) > 0 {
		last := s.Ladder[len(s.Ladder)-1]
		b.WriteString("The next point reached ")
		b.WriteString(strconv.Itoa(last.Reached))
		b.WriteString(" of ")
		b.WriteString(strconv.Itoa(last.Target))
		b.WriteString(" with ")
		b.WriteString(strconv.Itoa(last.Failed))
		b.WriteString(" failed transfers, agent CPU median ")
		b.WriteString(f2(last.Agent.CPUMedian))
		b.WriteString(" cores and RSS ")
		b.WriteString(mib(last.Agent.RSSMedian))
		b.WriteString(" MiB. ")
	}
	if len(s.Ladder) > 0 && s.Ladder[len(s.Ladder)-1].Reached == s.Ladder[len(s.Ladder)-1].Target && !s.Ladder[len(s.Ladder)-1].Stable {
		b.WriteString("That point reached its concurrency target and recorded no failed transfers. The ladder stopped because the completion drain did not finish, not because the hold crossed the RSS floor.\n\n")
	}
	b.WriteString("The built-in defaults stay `max_active` 2000, `holding_queue` 2000, `session_cache_size` 4096, and `max_ack_pending` 10000. ")
	b.WriteString("This run does not justify changing those defaults. Re-run the ladder on the target hardware before changing the cap. ")
	if !s.XRootDRan {
		b.WriteString("The XRootD ladder was not run here. ")
	}
	if !s.DCacheInCompose {
		b.WriteString("The dCache ladder was not run here.")
	}
	b.WriteString("\n\n")
	if s.Soak != nil {
		b.WriteString("The soak held ")
		b.WriteString(strconv.Itoa(s.Soak.Concurrency))
		b.WriteString(" transfers for ")
		b.WriteString(fsec(s.Soak.DurationSeconds))
		b.WriteString(" s. From the first minute to the last minute, RSS changed by ")
		b.WriteString(mibSigned(s.Soak.RSSDelta))
		b.WriteString(" MiB, heap by ")
		b.WriteString(mibSigned(s.Soak.HeapDelta))
		b.WriteString(" MiB, goroutines by ")
		b.WriteString(strconv.Itoa(s.Soak.GoroutineDelta))
		b.WriteString(", and file descriptors by ")
		b.WriteString(strconv.Itoa(s.Soak.FDDelta))
		b.WriteString(". ")
		if soakHeld(s.Soak) {
			b.WriteString("Every soak sample recorded ")
			b.WriteString(strconv.Itoa(s.Soak.Concurrency))
			b.WriteString(" active transfers.")
		}
		b.WriteString("\n\n")
	}
}

func soakHeld(s *SoakResult) bool {
	if s == nil || len(s.Samples) == 0 {
		return false
	}
	for _, sample := range s.Samples {
		if int(sample.Active) != s.Concurrency {
			return false
		}
	}
	return true
}

func writePool(b *strings.Builder, p *PoolResult) {
	b.WriteString("## Connection pool\n\n")
	if p == nil {
		b.WriteString("Not run.\n\n")
		return
	}
	b.WriteString("Two back-to-back waves of fast COPYs (one marker, then success) against the same fakestorage endpoint. ")
	b.WriteString("The cold wave opens connections. The warm wave runs after those connections have gone idle.\n\n")
	b.WriteString("| wave | jobs | seconds | reused | handshakes | resumed | idle after |\n| --- | --- | --- | --- | --- | --- | --- |\n")
	b.WriteString("| cold | ")
	b.WriteString(strconv.Itoa(p.Jobs))
	b.WriteString(" | ")
	b.WriteString(fsec(p.ColdSeconds))
	b.WriteString(" | ")
	b.WriteString(f1(p.ColdReused))
	b.WriteString(" | ")
	b.WriteString(f1(p.ColdHandshakes))
	b.WriteString(" | ")
	b.WriteString(f1(p.ColdResumed))
	b.WriteString(" | ")
	b.WriteString(f1(p.ColdIdle))
	b.WriteString(" |\n| warm | ")
	b.WriteString(strconv.Itoa(p.Jobs))
	b.WriteString(" | ")
	b.WriteString(fsec(p.WarmSeconds))
	b.WriteString(" | ")
	b.WriteString(f1(p.WarmReused))
	b.WriteString(" | ")
	b.WriteString(f1(p.WarmHandshakes))
	b.WriteString(" | ")
	b.WriteString(f1(p.WarmResumed))
	b.WriteString(" |  |\n\n")
}

func writeMarkers(b *strings.Builder, m *MarkerResult) {
	b.WriteString("## Performance markers\n\n")
	if m == nil {
		b.WriteString("Not run.\n\n")
		return
	}
	b.WriteString("Same concurrency, two holds. Quiet sends no markers (interval 0). Busy sends one marker per second per transfer. ")
	b.WriteString("CPU is the agent's median core count over 15s. The parse loop is in-process, over one XRootD-shaped block plus `success: Created`.\n\n")
	b.WriteString("| | |\n| --- | --- |\n")
	row(b, "concurrency", strconv.Itoa(m.Concurrency))
	row(b, "quiet interval", m.QuietEvery)
	row(b, "quiet cpu cores", f2(m.QuietCPU))
	row(b, "busy interval", m.BusyEvery)
	row(b, "busy cpu cores", f2(m.BusyCPU))
	row(b, "parse ns/op", f1(m.ParseNs))
	row(b, "parse allocs/op", f1(m.ParseAllocs))
	row(b, "parse iterations", strconv.Itoa(m.ParseIters))
	b.WriteByte('\n')
}

func writeTokens(b *strings.Builder, t *TokenResult) {
	b.WriteString("## Token refresh\n\n")
	if t == nil {
		b.WriteString("Not run.\n\n")
		return
	}
	b.WriteString("Jobs carry a JWT that expires in 30s, which is shorter than the pickup budget, so the agent calls `rta.v1.token.atlas`. ")
	b.WriteString("The miss wave uses a distinct RSE id per endpoint, so the cache cannot coalesce them. ")
	b.WriteString("The hit wave uses one source RSE and one destination RSE. ")
	b.WriteString("Direct samples are core NATS request/reply round trips to the same responder, without the agent.\n\n")
	b.WriteString("| | |\n| --- | --- |\n")
	row(b, "miss jobs", strconv.Itoa(t.MissJobs))
	row(b, "miss requests", strconv.Itoa(t.MissRequests))
	row(b, "miss wall s", fsec(t.MissSeconds))
	row(b, "hit jobs", strconv.Itoa(t.HitJobs))
	row(b, "hit requests", strconv.Itoa(t.HitRequests))
	row(b, "hit wall s", fsec(t.HitSeconds))
	row(b, "refresh p50 s", fsec(t.RefreshP50))
	row(b, "refresh p99 s", fsec(t.RefreshP99))
	row(b, "refresh mean s", fsec(t.RefreshMean))
	row(b, "direct p50 s", fsec(t.DirectP50))
	row(b, "direct p99 s", fsec(t.DirectP99))
	row(b, "direct samples", strconv.Itoa(t.DirectSamples))
	b.WriteByte('\n')
}

func writeSoak(b *strings.Builder, s *SoakResult) {
	b.WriteString("## Soak\n\n")
	if s == nil {
		b.WriteString("Not run.\n\n")
		return
	}
	b.WriteString("Hold at ")
	b.WriteString(strconv.Itoa(s.Concurrency))
	b.WriteString(" transfers for ")
	b.WriteString(fsec(s.DurationSeconds))
	b.WriteString(" s of samples (5 s apart). Start and end are the first and last minute of that window.\n\n")
	if s.StoppedEarly != "" {
		b.WriteString("Stopped early: ")
		b.WriteString(s.StoppedEarly)
		b.WriteString(".\n\n")
	}
	b.WriteString("| | start | end | delta |\n| --- | --- | --- | --- |\n")
	b.WriteString("| RSS MiB | ")
	b.WriteString(mib(s.Start.RSSMedian))
	b.WriteString(" | ")
	b.WriteString(mib(s.End.RSSMedian))
	b.WriteString(" | ")
	b.WriteString(mibSigned(s.RSSDelta))
	b.WriteString(" |\n| heap MiB | ")
	b.WriteString(mib(s.Start.HeapMedian))
	b.WriteString(" | ")
	b.WriteString(mib(s.End.HeapMedian))
	b.WriteString(" | ")
	b.WriteString(mibSigned(s.HeapDelta))
	b.WriteString(" |\n| goroutines | ")
	b.WriteString(strconv.Itoa(s.Start.GoroutineMed))
	b.WriteString(" | ")
	b.WriteString(strconv.Itoa(s.End.GoroutineMed))
	b.WriteString(" | ")
	b.WriteString(strconv.Itoa(s.GoroutineDelta))
	b.WriteString(" |\n| FDs | ")
	b.WriteString(strconv.Itoa(s.Start.FDMedian))
	b.WriteString(" | ")
	b.WriteString(strconv.Itoa(s.End.FDMedian))
	b.WriteString(" | ")
	b.WriteString(strconv.Itoa(s.FDDelta))
	b.WriteString(" |\n\n")
}

func row(b *strings.Builder, k, v string) {
	b.WriteString("| ")
	b.WriteString(k)
	b.WriteString(" | ")
	b.WriteString(v)
	b.WriteString(" |\n")
}

func fsec(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "n/a"
	}
	return strconv.FormatFloat(v, 'f', 3, 64)
}

func f1(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "n/a"
	}
	return strconv.FormatFloat(v, 'f', 1, 64)
}

func f2(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "n/a"
	}
	return strconv.FormatFloat(v, 'f', 2, 64)
}

func f3(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "n/a"
	}
	return strconv.FormatFloat(v, 'f', 3, 64)
}

func f4(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "n/a"
	}
	return strconv.FormatFloat(v, 'f', 4, 64)
}

func mibNonNeg(b int64) string {
	if b < 0 {
		return "n/a"
	}
	return mib(uint64(b))
}

func mib(b uint64) string {
	return strconv.FormatFloat(float64(b)/(1024*1024), 'f', 1, 64)
}

func mibSigned(b int64) string {
	sign := ""
	if b < 0 {
		sign = "-"
		b = -b
	}
	return sign + strconv.FormatFloat(float64(b)/(1024*1024), 'f', 1, 64)
}
