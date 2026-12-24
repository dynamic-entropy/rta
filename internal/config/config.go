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

package config

import (
	"errors"
	"log/slog"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	// LaneHigh is the high-priority lane.
	LaneHigh = "high"
	// LaneNormal is the normal-priority lane.
	LaneNormal = "normal"
	// LaneLow is the low-priority lane.
	LaneLow = "low"

	// IPAny leaves the dialer on dual-stack happy eyeballs.
	IPAny = "any"
	// IPv4 forces tcp4 for rta's own connections.
	IPv4 = "v4"
	// IPv6 forces tcp6 for rta's own connections.
	IPv6 = "v6"

	// LeaseAbortMargin is how long before AckWait the agent must abort
	// a transfer whose lease it can no longer extend. Fencing is
	// AckWait minus this margin.
	LeaseAbortMargin = 30 * time.Second
)

const (
	maxConfigBytes     = 1 << 20
	maxActiveLimit     = 1_000_000
	maxFetchBatch      = 256
	maxSecPerMiB       = 3600
	maxRedirects       = 10
	maxSessionCache    = 100_000
	maxServers         = 16
	maxPrefHosts       = 256
	maxSiteLimits      = 4096
	maxThroughputBps   = 1 << 50 // 1 PiB/s, well above any WAN
	maxDeliverLimit    = 100
	maxRetries         = 100
	maxBackoffEntries  = 16
	maxAckPendingLimit = 10_000_000
	maxHoldingQueue    = 1_000_000
	maxLaneWeight      = 1_000_000
	maxAgentIDLen      = 128
	maxStringLen       = 4096
	maxSecretLen       = 16 << 10
	maxYAMLDepth       = 8

	minDuration = time.Second
	maxOpWindow = 10 * time.Minute
	maxStall    = 24 * time.Hour
	maxAckWait  = time.Hour
	maxTokenRPC = time.Minute
	maxPoll     = time.Hour
	maxDup      = 24 * time.Hour
	maxTTL      = 8760 * time.Hour

	defaultListen = "127.0.0.1:9464"
	defaultCAPath = "/etc/grid-security/certificates"
	defaultPort   = "4222"
	mib           = 1024 * 1024
)

// Bool is a configuration flag. Unquoted true and false load as YAML
// booleans. Quoted "true" and "false" load as strings. Both are
// accepted. Any other spelling is rejected by the node walk, with the
// field path, before decode.
type Bool bool

// UnmarshalYAML accepts the words true and false, quoted or not.
// It does not fail those words: a failing Unmarshaler aborts the rest
// of the document. Other spellings never reach this method.
func (b *Bool) UnmarshalYAML(value *yaml.Node) error {
	if b == nil {
		return errors.New("bool is nil")
	}
	if value == nil {
		return errors.New("must be true or false")
	}
	switch value.Value {
	case "true":
		*b = true
		return nil
	case "false":
		*b = false
		return nil
	default:
		return errors.New("must be true or false")
	}
}

// Config is the agent's runtime configuration.
//
// Build one with Defaults, Parse, Load, or LoadFile. Validate reports
// every problem it can see. A config returned by Parse has already
// passed Validate.
type Config struct {
	// NATS is the JetStream cluster connection.
	NATS NATS `yaml:"nats"`
	// Agent is process-wide concurrency, lanes, and drain.
	Agent Agent `yaml:"agent"`
	// Limits are the optional per-host and per-link caps.
	Limits Limits `yaml:"limits"`
	// Timeouts are the whole-transfer deadline and stall detectors.
	Timeouts Timeouts `yaml:"timeouts"`
	// HTTP is the storage-endpoint client.
	HTTP HTTP `yaml:"http"`
	// Token is on-demand refresh against Rucio.
	Token Token `yaml:"token"`
	// Metrics is the optional local Prometheus listener.
	Metrics Metrics `yaml:"metrics"`
	// JetStream is the stream and consumer layout used by rta admin init.
	JetStream JetStream `yaml:"jetstream"`
}

// NATS is how the agent connects to the JetStream cluster.
type NATS struct {
	// Servers are the seed URLs (nats or tls). At least one is required.
	Servers []string `yaml:"servers"`
	// User is the NATS username. It is mutually exclusive with Token and CredsFile.
	User string `yaml:"user"`
	// Password is the NATS password. It is kept exactly as written and requires User.
	Password string `yaml:"password"`
	// Token is a NATS auth token. It is mutually exclusive with user/password and CredsFile.
	Token string `yaml:"token"`
	// CredsFile is an absolute path to a NATS credentials file.
	CredsFile string `yaml:"creds_file"`
	// TLS is the NATS client TLS material. Plaintext is allowed for the dev cluster.
	TLS TLS `yaml:"tls"`
}

// TLS is NATS client TLS. It is not the storage CA pool.
type TLS struct {
	// Enabled turns on TLS. Every server must use tls:// when it is true,
	// and nats:// when it is false.
	Enabled Bool `yaml:"enabled"`
	// CAFile is an absolute path to a PEM CA bundle. Empty uses the system pool.
	CAFile string `yaml:"ca_file"`
	// CertFile is an absolute path to a client certificate. It must be set with KeyFile.
	CertFile string `yaml:"cert_file"`
	// KeyFile is an absolute path to the client private key.
	KeyFile string `yaml:"key_file"`
	// InsecureSkipVerify disables server verification. Leave it false in production.
	InsecureSkipVerify Bool `yaml:"insecure_skip_verify"`
}

// Agent is the process-wide scheduler and lifecycle.
type Agent struct {
	// ID is the agent name recorded on results. Empty means the process
	// chooses one when it starts. The value is not generated here.
	ID string `yaml:"id"`
	// MaxActive is the cap on in-flight transfers. The default is 2000.
	MaxActive int `yaml:"max_active"`
	// FetchBatch is how many messages one fetch may take. The design
	// caps this at 256. The default is 256.
	FetchBatch int `yaml:"fetch_batch"`
	// HeartbeatInterval is how often the supervisor extends leases.
	// The default is 30s. Two intervals must fit in AckWait minus
	// LeaseAbortMargin.
	HeartbeatInterval Duration `yaml:"heartbeat_interval"`
	// DrainTimeout is how long SIGTERM waits for in-flight transfers.
	// The default is 10m.
	DrainTimeout Duration `yaml:"drain_timeout"`
	// LivenessFile is touched by the supervisor for an exec probe.
	// Empty disables it.
	LivenessFile string `yaml:"liveness_file"`
	// Lanes are the guaranteed shares of MaxActive.
	Lanes Lanes `yaml:"lanes"`
}

// Lanes are the high, normal, and low weights. The default is 60/30/10.
// Shares are weights, not percentages: each lane's guaranteed slots are
// floor(weight/sum * max_active). Leftover slots stay available to
// whichever lane has work.
type Lanes struct {
	// High is the high lane weight. The default is 60.
	High int `yaml:"high"`
	// Normal is the normal lane weight. The default is 30.
	Normal int `yaml:"normal"`
	// Low is the low lane weight. The default is 10.
	Low int `yaml:"low"`
	// LowFloor is the low lane's minimum share, in percent of the
	// capacity being shared. 10 means floor(0.10 * capacity) slots
	// whenever low has work, even when the weight would give it less.
	// The default is 10. Zero leaves the weight share as the only floor.
	LowFloor int `yaml:"low_floor"`
}

// Limits are static safety caps. Rucio's throttler is the real admission
// control. Zero per-host and per-link values mean unlimited.
//
// Caps are fleet-wide. Two processes with PerLink 32 admit 32
// transfers on that link. The shared leases live in rta_limits.
//
// Throughput caps are also fleet-wide. Zero, including an omitted
// field, means unlimited. MaxInBps, MaxOutBps, and MaxTotalBps are
// the default for every RSE. Sites overrides one RSE. The key "*"
// replaces those defaults for every RSE that has no entry of its own.
type Limits struct {
	// PerHost is the fleet cap on transfers to one endpoint authority.
	// Zero means unlimited. The default is 0.
	PerHost int `yaml:"per_host"`
	// PerLink is the fleet cap on transfers for one source/destination
	// pair. Zero means unlimited. The default is 0.
	PerLink int `yaml:"per_link"`
	// HoldingQueue is the bound on jobs waiting for a full link. The
	// lease stays heartbeated while they wait. The default is 2000,
	// the same as MaxActive, so one saturated link can hold one wave
	// of work.
	HoldingQueue int `yaml:"holding_queue"`
	// MaxInBps is the default incoming bytes/sec cap for a destination
	// RSE. Zero means unlimited.
	MaxInBps int64 `yaml:"max_in_bps"`
	// MaxOutBps is the default outgoing bytes/sec cap for a source RSE.
	// Zero means unlimited.
	MaxOutBps int64 `yaml:"max_out_bps"`
	// MaxTotalBps is the default combined incoming plus outgoing
	// bytes/sec cap for an RSE. Zero means unlimited.
	MaxTotalBps int64 `yaml:"max_total_bps"`
	// Sites overrides the default throughput caps for one RSE.
	Sites map[string]SiteLimit `yaml:"sites"`
}

// SiteLimit is one RSE's optional throughput caps. A listed RSE uses
// these values in place of the defaults. Zero means unlimited on that
// axis for this RSE.
type SiteLimit struct {
	// MaxInBps is the incoming bytes/sec cap. Zero means unlimited.
	MaxInBps int64 `yaml:"max_in_bps" json:"max_in_bps"`
	// MaxOutBps is the outgoing bytes/sec cap. Zero means unlimited.
	MaxOutBps int64 `yaml:"max_out_bps" json:"max_out_bps"`
	// MaxTotalBps is the combined incoming plus outgoing bytes/sec
	// cap. Zero means unlimited.
	MaxTotalBps int64 `yaml:"max_total_bps" json:"max_total_bps"`
}

// Site returns the throughput caps that apply to rse.
func (l Limits) Site(rse string) SiteLimit {
	def := SiteLimit{MaxInBps: l.MaxInBps, MaxOutBps: l.MaxOutBps, MaxTotalBps: l.MaxTotalBps}
	if star, ok := l.Sites["*"]; ok {
		def = star
	}
	if rse != "" && rse != "*" {
		if site, ok := l.Sites[rse]; ok {
			return site
		}
	}
	return def
}

// RateLimited reports that at least one throughput cap is set.
func (l Limits) RateLimited() bool {
	if l.MaxInBps > 0 || l.MaxOutBps > 0 || l.MaxTotalBps > 0 {
		return true
	}
	for _, site := range l.Sites {
		if site.MaxInBps > 0 || site.MaxOutBps > 0 || site.MaxTotalBps > 0 {
			return true
		}
	}
	return false
}

// Shared reports that a cap is enforced across replicas.
func (l Limits) Shared() bool {
	return l.PerHost > 0 || l.PerLink > 0 || l.RateLimited()
}

// Timeouts are the whole-transfer deadline and the stall detectors.
// The deadline for a file is Base + SecPerMiB * floor(size/MiB).
type Timeouts struct {
	// Base is the size-independent part of the deadline. The default is 600s.
	Base Duration `yaml:"base"`
	// SecPerMiB is added for each whole mebibyte. The default is 2.
	// Zero keeps the deadline at Base.
	SecPerMiB int `yaml:"sec_per_mib"`
	// MarkerIdle is how long the COPY may go with no performance marker.
	// The default is 300s. A stall is recoverable.
	MarkerIdle Duration `yaml:"marker_idle"`
	// NoProgress is how long markers may repeat the same byte count.
	// The default is 600s. A stall is recoverable.
	NoProgress Duration `yaml:"no_progress"`
}

// HTTP is the client that talks to storage endpoints.
type HTTP struct {
	// ConnectTimeout is the TCP dial timeout. The default is 10s.
	ConnectTimeout Duration `yaml:"connect_timeout"`
	// Keepalive is the TCP keepalive period. The default is 30s.
	Keepalive Duration `yaml:"keepalive"`
	// ResponseHeaderTimeout is how long a server may take to send the
	// COPY response. The default is 120s. The body has no read deadline;
	// stall detection covers it.
	ResponseHeaderTimeout Duration `yaml:"response_header_timeout"`
	// MetadataTimeout is how long HEAD, PROPFIND, MKCOL, and DELETE may
	// take. The default is 90s. A stalled metadata request fails with
	// ETIMEDOUT and releases the transfer slot before the 120s COPY
	// header timeout. COPY keeps ResponseHeaderTimeout. A HEAD that
	// asks for Want-Digest uses ChecksumTimeout instead. The default
	// leaves room for an XRootD manager HEAD of a file that is not
	// present yet, which can take tens of seconds.
	MetadataTimeout Duration `yaml:"metadata_timeout"`
	// ChecksumTimeout is how long a HEAD that asks for Want-Digest may
	// take, including the post-COPY checksum read. The default is 300s
	// so a slow hash can finish without holding the worker for the
	// whole transfer deadline. A stalled checksum queue fails with
	// ETIMEDOUT. The default is longer than MetadataTimeout because
	// the server may hash the file before it answers.
	ChecksumTimeout Duration `yaml:"checksum_timeout"`
	// IdleConnTimeout is how long an idle keep-alive connection is pooled.
	// The default is 90s.
	IdleConnTimeout Duration `yaml:"idle_conn_timeout"`
	// MaxRedirects is the COPY redirect hop limit. The default and the
	// maximum are 10.
	MaxRedirects int `yaml:"max_redirects"`
	// SessionCacheSize is the TLS session cache, shared so new
	// connections resume instead of handshaking. The default is 4096,
	// enough for a few thousand endpoints without an unbounded cache.
	SessionCacheSize int `yaml:"session_cache_size"`
	// CAPath is the IGTF hashed-certificate directory. The default is
	// /etc/grid-security/certificates. This is not the NATS CA.
	CAPath string `yaml:"ca_path"`
	// AppendSystemRoots adds the system pool after the IGTF CAs, for
	// endpoints signed by a commercial CA. The default is false.
	AppendSystemRoots Bool `yaml:"append_system_roots"`
	// IPPreference is the default dial network: any, v4, or v6.
	// The default is any.
	IPPreference string `yaml:"ip_preference"`
	// IPPreferenceHosts overrides IPPreference per endpoint authority
	// (host, host:port, or [ipv6]:port).
	IPPreferenceHosts map[string]string `yaml:"ip_preference_hosts"`
}

// Token is the NATS request the agent sends when a job token is too short.
type Token struct {
	// Margin is the minimum remaining lifetime required at pickup
	// (on top of the estimated transfer duration) and again before
	// finalization. The default is 300s, matching Rucio's token minimum.
	Margin Duration `yaml:"margin"`
	// RequestTimeout is one attempt's wait for a token reply. The default is 5s.
	RequestTimeout Duration `yaml:"request_timeout"`
	// RequestRetries is how many times the request is repeated after the
	// first attempt. The default is 2.
	RequestRetries int `yaml:"request_retries"`
}

// Metrics is the only HTTP listener. It is off unless Enabled is set.
type Metrics struct {
	// Enabled serves /metrics. The default is false.
	Enabled Bool `yaml:"enabled"`
	// Listen is host:port. The default is 127.0.0.1:9464. Set a pod IP
	// to publish it. The listener still serves nothing but /metrics.
	Listen string `yaml:"listen"`
	// AggregateLinks drops src_rse from link metrics and keeps dst_rse.
	// The default is false.
	AggregateLinks Bool `yaml:"aggregate_links"`
	// QueuePollInterval is how often consumer info is scraped. The default is 15s.
	QueuePollInterval Duration `yaml:"queue_poll_interval"`
}

// JetStream is the durable layout created by rta admin init.
type JetStream struct {
	// Replicas is the Raft replication factor. The default is 3.
	// 1 and 5 are accepted for a single-node test or a larger cluster.
	Replicas int `yaml:"replicas"`
	// Jobs is the RTA_JOBS work-queue stream.
	Jobs JobStream `yaml:"jobs"`
	// Consumer is shared by the three lane consumers.
	Consumer Consumer `yaml:"consumer"`
	// Results is the RTA_RESULTS stream.
	Results ResultStream `yaml:"results"`
	// CancelTTL is the rta_cancel bucket TTL. It must be at least
	// Jobs.MaxAge plus CancelMargin, so the tombstone outlives the
	// queue time and the transfer. The default is 14d, which covers
	// the 1d job MaxAge plus the 7d cancel margin.
	CancelTTL Duration `yaml:"cancel_ttl"`
	// CancelMargin is the transfer-time headroom added to Jobs.MaxAge
	// when checking CancelTTL. The default is 168h (7d, about 300 GiB
	// at 2s/MiB). A dev cluster may shorten it.
	CancelMargin Duration `yaml:"cancel_margin"`
	// StateTTL is the rta_state bucket TTL. The default is 7d.
	StateTTL Duration `yaml:"state_ttl"`
}

// JobStream is the RTA_JOBS stream.
type JobStream struct {
	// Duplicates is the publish deduplication window. The default is 15m.
	Duplicates Duration `yaml:"duplicates"`
	// MaxAge is how long a queued job is kept before it disappears.
	// The default is 1d (86400s), the same value as Rucio's
	// [rta] jobs_max_age. Rucio treats a missing rta_state record
	// older than this as lost.
	MaxAge Duration `yaml:"max_age"`
}

// Consumer is the durable pull consumer shared by the lane names.
type Consumer struct {
	// AckWait is the lease. The default is 120s. The agent aborts when
	// it has gone AckWait minus LeaseAbortMargin without extending it.
	AckWait Duration `yaml:"ack_wait"`
	// MaxDeliver is how many times a job is handed out. The default is 5.
	MaxDeliver int `yaml:"max_deliver"`
	// BackOff is the redelivery delay after each failed delivery. The
	// default is 2m, 5m, 10m. The first entry equals AckWait: nats-server
	// 2.15 stores ack_wait as that first entry, so the lease stays 120s.
	// The last interval repeats if MaxDeliver is longer than this list.
	BackOff []Duration `yaml:"backoff"`
	// MaxAckPending must be at least this agent's MaxActive, and at
	// least the fleet's combined MaxActive. The default is 10000,
	// which covers five agents at the default cap.
	MaxAckPending int `yaml:"max_ack_pending"`
}

// ResultStream is the RTA_RESULTS stream.
type ResultStream struct {
	// MaxAge is how long a result is kept. The default is 7d.
	MaxAge Duration `yaml:"max_age"`
	// Duplicates is the result deduplication window. The default is 1h.
	Duplicates Duration `yaml:"duplicates"`
}

// Defaults returns the v1 settings.
//
// The NATS server list is empty. Parse and Validate reject a config
// until at least one server is set. Each call returns its own slices
// and maps.
func Defaults() Config {
	return Config{
		Agent: Agent{
			MaxActive:         2000,
			FetchBatch:        maxFetchBatch,
			HeartbeatInterval: Duration(30 * time.Second),
			DrainTimeout:      Duration(10 * time.Minute),
			Lanes:             Lanes{High: 60, Normal: 30, Low: 10, LowFloor: 10},
		},
		Limits: Limits{
			HoldingQueue: 2000,
			Sites:        map[string]SiteLimit{},
		},
		Timeouts: Timeouts{
			Base:       Duration(600 * time.Second),
			SecPerMiB:  2,
			MarkerIdle: Duration(300 * time.Second),
			NoProgress: Duration(600 * time.Second),
		},
		HTTP: HTTP{
			ConnectTimeout:        Duration(10 * time.Second),
			Keepalive:             Duration(30 * time.Second),
			ResponseHeaderTimeout: Duration(120 * time.Second),
			MetadataTimeout:       Duration(90 * time.Second),
			ChecksumTimeout:       Duration(300 * time.Second),
			IdleConnTimeout:       Duration(90 * time.Second),
			MaxRedirects:          maxRedirects,
			SessionCacheSize:      4096,
			CAPath:                defaultCAPath,
			IPPreference:          IPAny,
			IPPreferenceHosts:     map[string]string{},
		},
		Token: Token{
			Margin:         Duration(300 * time.Second),
			RequestTimeout: Duration(5 * time.Second),
			RequestRetries: 2,
		},
		Metrics: Metrics{
			Listen:            defaultListen,
			QueuePollInterval: Duration(15 * time.Second),
		},
		JetStream: JetStream{
			Replicas: 3,
			Jobs: JobStream{
				Duplicates: Duration(15 * time.Minute),
				MaxAge:     Duration(24 * time.Hour),
			},
			Consumer: Consumer{
				AckWait:    Duration(120 * time.Second),
				MaxDeliver: 5,
				BackOff: []Duration{
					Duration(2 * time.Minute),
					Duration(5 * time.Minute),
					Duration(10 * time.Minute),
				},
				MaxAckPending: 10000,
			},
			Results: ResultStream{
				MaxAge:     Duration(7 * 24 * time.Hour),
				Duplicates: Duration(time.Hour),
			},
			CancelTTL:    Duration(14 * 24 * time.Hour),
			CancelMargin: Duration(7 * 24 * time.Hour),
			StateTTL:     Duration(7 * 24 * time.Hour),
		},
	}
}

// Clone returns a copy that does not share Servers, BackOff, or
// IPPreferenceHosts with c. A plain value copy aliases those fields.
func (c Config) Clone() Config {
	out := c
	if c.NATS.Servers != nil {
		out.NATS.Servers = append([]string(nil), c.NATS.Servers...)
	}
	if c.JetStream.Consumer.BackOff != nil {
		out.JetStream.Consumer.BackOff = append([]Duration(nil), c.JetStream.Consumer.BackOff...)
	}
	out.HTTP.IPPreferenceHosts = maps.Clone(c.HTTP.IPPreferenceHosts)
	out.Limits.Sites = maps.Clone(c.Limits.Sites)
	return out
}

// LogValue implements slog.LogValuer. The NATS value redacts password
// and token, including when that value is logged on its own.
func (n NATS) LogValue() slog.Value {
	safe := n
	if n.Servers != nil {
		safe.Servers = append([]string(nil), n.Servers...)
	}
	if safe.Password != "" {
		safe.Password = "redacted"
	}
	if safe.Token != "" {
		safe.Token = "redacted"
	}
	type plain NATS
	return slog.AnyValue(plain(safe))
}

// LogValue implements slog.LogValuer for the whole configuration.
// Password and token are redacted by NATS.LogValue.
func (c Config) LogValue() slog.Value {
	safe := c.Clone()
	return slog.GroupValue(
		slog.Any("nats", safe.NATS),
		slog.Any("agent", safe.Agent),
		slog.Any("limits", safe.Limits),
		slog.Any("timeouts", safe.Timeouts),
		slog.Any("http", safe.HTTP),
		slog.Any("token", safe.Token),
		slog.Any("metrics", safe.Metrics),
		slog.Any("jetstream", safe.JetStream),
	)
}

// LaneSlots returns the guaranteed slot count for the high, normal, and
// low lanes. The counts are floor(weight/sum * max_active). Their sum
// can be less than MaxActive; leftover slots are not assigned here.
func (c *Config) LaneSlots() (high, normal, low int, err error) {
	if c == nil {
		return 0, 0, 0, errors.New("config is nil")
	}
	return c.laneSlots()
}

func (c *Config) laneSlots() (high, normal, low int, err error) {
	h := c.Agent.Lanes.High
	n := c.Agent.Lanes.Normal
	l := c.Agent.Lanes.Low
	maxActive := c.Agent.MaxActive
	if h < 1 || n < 1 || l < 1 || maxActive < 1 {
		return 0, 0, 0, errors.New("agent lanes and max_active must be positive")
	}
	if h > math.MaxInt-n || h+n > math.MaxInt-l {
		return 0, 0, 0, errors.New("lane weights overflow")
	}
	sum := h + n + l
	high, err = mulDiv(h, maxActive, sum)
	if err != nil {
		return 0, 0, 0, err
	}
	normal, err = mulDiv(n, maxActive, sum)
	if err != nil {
		return 0, 0, 0, err
	}
	low, err = mulDiv(l, maxActive, sum)
	if err != nil {
		return 0, 0, 0, err
	}
	var starved []string
	if high < 1 {
		starved = append(starved, strconv.Quote(LaneHigh))
	}
	if normal < 1 {
		starved = append(starved, strconv.Quote(LaneNormal))
	}
	if low < 1 {
		starved = append(starved, strconv.Quote(LaneLow))
	}
	if len(starved) > 0 {
		return 0, 0, 0, &FieldError{
			Field: "agent.max_active",
			Text:  "gives 0 slots to " + strings.Join(starved, " and ") + "; each lane needs at least 1",
		}
	}
	return high, normal, low, nil
}

func mulDiv(weight, maxActive, sum int) (int, error) {
	w := int64(weight)
	m := int64(maxActive)
	if w > 0 && m > math.MaxInt64/w {
		return 0, errors.New("lane weight overflow")
	}
	v := w * m / int64(sum)
	if int64(int(v)) != v {
		return 0, errors.New("lane slots overflow")
	}
	return int(v), nil
}

// TransferTimeout is the whole-transfer deadline for an object of the
// given size: Base plus SecPerMiB for every complete mebibyte. A
// non-positive size uses Base alone. Validate the config before calling
// this; the method only rejects a negative size, a negative term, and
// a result that does not fit in a time.Duration.
func (c *Config) TransferTimeout(sizeBytes int64) (time.Duration, error) {
	if c == nil {
		return 0, errors.New("config is nil")
	}
	if sizeBytes < 0 {
		return 0, errors.New("size: must be greater than or equal to 0")
	}
	if c.Timeouts.SecPerMiB < 0 {
		return 0, &FieldError{Field: "timeouts.sec_per_mib", Text: "must be greater than or equal to 0"}
	}
	if c.Timeouts.Base < 0 {
		return 0, &FieldError{Field: "timeouts.base", Text: "must be greater than or equal to 0"}
	}
	chunks := sizeBytes / mib
	var product int64
	if chunks > 0 && c.Timeouts.SecPerMiB > 0 {
		per := int64(c.Timeouts.SecPerMiB) * int64(time.Second)
		if per/int64(time.Second) != int64(c.Timeouts.SecPerMiB) || per > math.MaxInt64/chunks {
			return 0, errors.New("transfer timeout: overflows")
		}
		product = per * chunks
	}
	base := int64(c.Timeouts.Base)
	if product > math.MaxInt64-base {
		return 0, errors.New("transfer timeout: overflows")
	}
	return time.Duration(base + product), nil
}
