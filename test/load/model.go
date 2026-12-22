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

// Study is one execution of the load harness. Every number in the
// report is taken from this struct, which is filled only by the run.
type Study struct {
	Started         string         `json:"started"`
	Finished        string         `json:"finished"`
	Git             string         `json:"git"`
	Go              string         `json:"go"`
	OS              string         `json:"os"`
	Arch            string         `json:"arch"`
	Kernel          string         `json:"kernel"`
	CPUs            int            `json:"cpus"`
	MemTotal        uint64         `json:"mem_total_bytes"`
	MemAvailable    uint64         `json:"mem_available_bytes"`
	Docker          bool           `json:"docker_present"`
	DCacheInCompose bool           `json:"dcache_in_compose"`
	Backend         string         `json:"backend"`
	XRootDRan       bool           `json:"xrootd_ran"`
	Ceiling         int            `json:"max_active_ceiling"`
	SessionCache    int            `json:"session_cache_size"`
	Marker          string         `json:"marker_interval"`
	SampleSeconds   float64        `json:"sample_seconds"`
	Ladder          []Point        `json:"ladder"`
	Peak            int            `json:"peak_concurrency"`
	PeakReason      string         `json:"peak_reason"`
	Pool            *PoolResult    `json:"pool,omitempty"`
	Markers         *MarkerResult  `json:"markers,omitempty"`
	Tokens          *TokenResult   `json:"tokens,omitempty"`
	Soak            *SoakResult    `json:"soak,omitempty"`
	Profiles        []string       `json:"profiles"`
	Notes           []string       `json:"notes"`
	Recommendation  Recommendation `json:"recommendation"`
}

// Point is one concurrency step.
type Point struct {
	Target          int              `json:"target"`
	Reached         int              `json:"reached"`
	Stable          bool             `json:"stable"`
	Reason          string           `json:"reason,omitempty"`
	RampSeconds     float64          `json:"ramp_seconds"`
	PublishRate     float64          `json:"result_publish_per_s"`
	DrainIncomplete bool             `json:"drain_incomplete"`
	PickupP50       float64          `json:"pickup_p50_s"`
	PickupP99       float64          `json:"pickup_p99_s"`
	PickupMean      float64          `json:"pickup_mean_s"`
	StartLagP50     float64          `json:"start_lag_p50_s"`
	StartLagP99     float64          `json:"start_lag_p99_s"`
	CancelP50       float64          `json:"cancel_p50_s"`
	CancelP99       float64          `json:"cancel_p99_s"`
	Cancels         int              `json:"cancels"`
	CancelTimeouts  int              `json:"cancel_timeouts"`
	Failed          int              `json:"failed"`
	Agent           ResourceSummary  `json:"agent"`
	NATS            ResourceSummary  `json:"nats"`
	ConnsOpen       float64          `json:"conns_open_median"`
	ConnsIdle       float64          `json:"conns_idle_median"`
	Handshakes      float64          `json:"tls_handshakes_during_ramp"`
	Resumed         float64          `json:"tls_resumed_during_ramp"`
	Samples         []ResourceSample `json:"samples,omitempty"`
}

// ResourceSample is one observation during a hold.
type ResourceSample struct {
	AgentCPU   float64 `json:"agent_cpu_cores"`
	AgentRSS   uint64  `json:"agent_rss_bytes"`
	HeapAlloc  uint64  `json:"heap_alloc_bytes"`
	Goroutines int     `json:"goroutines"`
	AgentFDs   int     `json:"agent_fds"`
	ConnsOpen  float64 `json:"conns_open"`
	ConnsIdle  float64 `json:"conns_idle"`
	Active     float64 `json:"active"`
	NATSCPU    float64 `json:"nats_cpu_cores"`
	NATSRSS    uint64  `json:"nats_rss_bytes"`
	NATSFDs    int     `json:"nats_fds"`
	JSMemory   int64   `json:"js_memory_bytes"`
	JSStorage  int64   `json:"js_storage_bytes"`
	Disk       int64   `json:"disk_bytes"`
}

// ResourceSummary reduces a sample window.
type ResourceSummary struct {
	CPUMedian     float64 `json:"cpu_cores_median"`
	CPUMax        float64 `json:"cpu_cores_max"`
	RSSMedian     uint64  `json:"rss_bytes_median"`
	RSSMax        uint64  `json:"rss_bytes_max"`
	HeapMedian    uint64  `json:"heap_alloc_bytes_median"`
	HeapMax       uint64  `json:"heap_alloc_bytes_max"`
	GoroutineMed  int     `json:"goroutines_median"`
	GoroutineMax  int     `json:"goroutines_max"`
	FDMedian      int     `json:"fds_median"`
	FDMax         int     `json:"fds_max"`
	MemoryMedian  int64   `json:"js_memory_bytes_median,omitempty"`
	MemoryMax     int64   `json:"js_memory_bytes_max,omitempty"`
	StorageMedian int64   `json:"js_storage_bytes_median,omitempty"`
	StorageMax    int64   `json:"js_storage_bytes_max,omitempty"`
	DiskMedian    int64   `json:"disk_bytes_median,omitempty"`
	DiskMax       int64   `json:"disk_bytes_max,omitempty"`
}

// PoolResult compares a cold wave of copies with the next wave, which
// should reuse idle connections.
type PoolResult struct {
	Jobs           int     `json:"jobs"`
	ColdReused     float64 `json:"cold_reused"`
	ColdHandshakes float64 `json:"cold_handshakes"`
	ColdResumed    float64 `json:"cold_resumed"`
	ColdSeconds    float64 `json:"cold_seconds"`
	ColdIdle       float64 `json:"cold_idle_after"`
	WarmReused     float64 `json:"warm_reused"`
	WarmHandshakes float64 `json:"warm_handshakes"`
	WarmResumed    float64 `json:"warm_resumed"`
	WarmSeconds    float64 `json:"warm_seconds"`
}

// MarkerResult is the agent CPU while copies emit markers at two rates,
// plus an in-process parse loop over the same marker layout.
type MarkerResult struct {
	Concurrency int     `json:"concurrency"`
	QuietEvery  string  `json:"quiet_every"`
	QuietCPU    float64 `json:"quiet_cpu_cores_median"`
	BusyEvery   string  `json:"busy_every"`
	BusyCPU     float64 `json:"busy_cpu_cores_median"`
	ParseNs     float64 `json:"parse_ns_per_op"`
	ParseAllocs float64 `json:"parse_allocs_per_op"`
	ParseIters  int     `json:"parse_iters"`
}

// TokenResult separates cache misses from hits and records the raw
// request/reply time next to the agent's refresh histogram.
type TokenResult struct {
	MissJobs      int     `json:"miss_jobs"`
	MissRequests  int     `json:"miss_requests"`
	MissSeconds   float64 `json:"miss_seconds"`
	HitJobs       int     `json:"hit_jobs"`
	HitRequests   int     `json:"hit_requests"`
	HitSeconds    float64 `json:"hit_seconds"`
	RefreshP50    float64 `json:"refresh_p50_s"`
	RefreshP99    float64 `json:"refresh_p99_s"`
	RefreshMean   float64 `json:"refresh_mean_s"`
	DirectP50     float64 `json:"direct_p50_s"`
	DirectP99     float64 `json:"direct_p99_s"`
	DirectSamples int     `json:"direct_samples"`
}

// SoakResult compares the first and last minute of a hold.
type SoakResult struct {
	Concurrency     int              `json:"concurrency"`
	DurationSeconds float64          `json:"duration_seconds"`
	Start           ResourceSummary  `json:"start"`
	End             ResourceSummary  `json:"end"`
	RSSDelta        int64            `json:"rss_delta_bytes"`
	HeapDelta       int64            `json:"heap_delta_bytes"`
	GoroutineDelta  int              `json:"goroutine_delta"`
	FDDelta         int              `json:"fd_delta"`
	StoppedEarly    string           `json:"stopped_early,omitempty"`
	Samples         []ResourceSample `json:"samples,omitempty"`
}

// Recommendation is the cap the curves support. ChangeDefaults is set
// when that cap is far enough from the built-in 2000 that the default
// should move.
type Recommendation struct {
	MaxActive      int      `json:"max_active"`
	SessionCache   int      `json:"session_cache_size"`
	HoldingQueue   int      `json:"holding_queue"`
	MaxAckPending  int      `json:"max_ack_pending"`
	MiBPerTransfer float64  `json:"mib_per_transfer"`
	CoresPer       float64  `json:"cores_per_transfer"`
	ChangeDefaults bool     `json:"change_defaults"`
	Notes          []string `json:"notes"`
}
