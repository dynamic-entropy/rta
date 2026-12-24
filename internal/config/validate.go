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
	"math"
	"net"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// FieldError is one configuration problem.
// Field is a dotted path such as "agent.max_active", or an RTA_ variable
// when the environment value itself cannot be parsed. Text is a lowercase
// description with no trailing punctuation.
type FieldError struct {
	Field string
	Text  string
}

// Error returns the field path and the description.
func (e *FieldError) Error() string {
	if e == nil {
		return "config: invalid"
	}
	return e.Field + ": " + e.Text
}

// Validate checks c. It reports every problem it finds.
// A nil receiver is an error. Validate does not trim values; Parse does.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config is nil")
	}
	var errs []error
	errs = append(errs, c.validateNATS()...)
	errs = append(errs, c.validateAgent()...)
	errs = append(errs, c.validateLimits()...)
	errs = append(errs, c.validateTimeouts()...)
	errs = append(errs, c.validateHTTP()...)
	errs = append(errs, c.validateToken()...)
	errs = append(errs, c.validateMetrics()...)
	errs = append(errs, c.validateJetStream()...)
	return errors.Join(errs...)
}

func (c *Config) validateNATS() []error {
	var errs []error
	if len(c.NATS.Servers) < 1 {
		errs = add(errs, &FieldError{Field: "nats.servers", Text: "at least one server is required"})
	} else if len(c.NATS.Servers) > maxServers {
		errs = add(errs, &FieldError{
			Field: "nats.servers",
			Text:  "must have between 1 and " + strconv.Itoa(maxServers) + " servers, got " + strconv.Itoa(len(c.NATS.Servers)),
		})
	}
	wantScheme := "nats"
	if c.NATS.TLS.Enabled {
		wantScheme = "tls"
	}
	seen := make(map[string]int, len(c.NATS.Servers))
	for i, raw := range c.NATS.Servers {
		field := indexed("nats.servers", i)
		if hasControl(raw) || len(raw) > maxStringLen {
			errs = add(errs, &FieldError{Field: field, Text: "must be a nats or tls URL"})
			continue
		}
		canon, err := canonicalServer(raw)
		if err != nil {
			errs = add(errs, &FieldError{Field: field, Text: err.Error()})
			continue
		}
		if first, ok := seen[canon]; ok {
			errs = add(errs, &FieldError{Field: field, Text: "duplicates " + indexed("nats.servers", first)})
			continue
		}
		seen[canon] = i
		if !strings.HasPrefix(canon, wantScheme+"://") {
			errs = add(errs, &FieldError{
				Field: field,
				Text:  "scheme must be " + wantScheme + " when nats.tls.enabled is " + strconv.FormatBool(bool(c.NATS.TLS.Enabled)),
			})
		}
	}

	errs = add(errs, boundedString("nats.user", c.NATS.User, maxStringLen))
	errs = add(errs, secretText("nats.password", c.NATS.Password))
	errs = add(errs, tokenText(c.NATS.Token))

	methods := 0
	if c.NATS.User != "" || c.NATS.Password != "" {
		methods++
	}
	if c.NATS.Token != "" {
		methods++
	}
	if c.NATS.CredsFile != "" {
		methods++
	}
	if methods > 1 {
		errs = add(errs, &FieldError{Field: "nats", Text: "set only one of user/password, token, or creds_file"})
	}
	if c.NATS.Password != "" && c.NATS.User == "" {
		errs = add(errs, &FieldError{Field: "nats.user", Text: "required when nats.password is set"})
	}

	tls := c.NATS.TLS
	if (tls.CertFile == "") != (tls.KeyFile == "") {
		errs = add(errs, &FieldError{Field: "nats.tls", Text: "cert_file and key_file must both be set or both be empty"})
	}
	if bool(tls.InsecureSkipVerify) && tls.CAFile != "" {
		errs = add(errs, &FieldError{Field: "nats.tls", Text: "insecure_skip_verify and ca_file are mutually exclusive"})
	}
	needsTLS := tls.CertFile != "" || tls.KeyFile != "" || tls.CAFile != "" || bool(tls.InsecureSkipVerify)
	if needsTLS && !bool(tls.Enabled) {
		errs = add(errs, &FieldError{
			Field: "nats.tls.enabled",
			Text:  "must be true when a certificate, CA, or insecure_skip_verify is set",
		})
	}
	errs = add(errs, absPath("nats.creds_file", c.NATS.CredsFile, false))
	errs = add(errs, absPath("nats.tls.ca_file", tls.CAFile, false))
	errs = add(errs, absPath("nats.tls.cert_file", tls.CertFile, false))
	errs = add(errs, absPath("nats.tls.key_file", tls.KeyFile, false))
	return errs
}

func canonicalServer(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", errors.New("must not be empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		if !strings.Contains(raw, "://") {
			return "", errors.New("scheme must be nats or tls")
		}
		return "", errors.New("must be an absolute nats or tls URL")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "nats" && scheme != "tls" {
		return "", errors.New("scheme must be nats or tls")
	}
	if u.Host == "" || u.Hostname() == "" {
		return "", errors.New("host is required")
	}
	if u.User != nil {
		return "", errors.New("must not include userinfo")
	}
	if u.Path != "" && u.Path != "/" {
		return "", errors.New("must not include a path")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("must not include a query or fragment")
	}
	port := u.Port()
	if port == "" {
		port = defaultPort
	} else if err := parsePort(port); err != nil {
		return "", err
	}
	host := u.Hostname()
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	} else {
		host = strings.ToLower(host)
	}
	return scheme + "://" + net.JoinHostPort(host, port), nil
}

func (c *Config) validateAgent() []error {
	var errs []error
	if c.Agent.ID != "" && !validAgentID(c.Agent.ID) {
		errs = add(errs, &FieldError{
			Field: "agent.id",
			Text:  "must start with a letter or digit and contain only letters, digits, '.', '_', and '-' (at most 128 bytes)",
		})
	}
	maxOK := inRange(c.Agent.MaxActive, 1, maxActiveLimit)
	if !maxOK {
		errs = add(errs, rangeField("agent.max_active", c.Agent.MaxActive, 1, maxActiveLimit))
	}
	errs = add(errs, rangeField("agent.fetch_batch", c.Agent.FetchBatch, 1, maxFetchBatch))
	weightsOK := true
	if !inRange(c.Agent.Lanes.High, 1, maxLaneWeight) {
		weightsOK = false
		errs = add(errs, rangeField("agent.lanes.high", c.Agent.Lanes.High, 1, maxLaneWeight))
	}
	if !inRange(c.Agent.Lanes.Normal, 1, maxLaneWeight) {
		weightsOK = false
		errs = add(errs, rangeField("agent.lanes.normal", c.Agent.Lanes.Normal, 1, maxLaneWeight))
	}
	if !inRange(c.Agent.Lanes.Low, 1, maxLaneWeight) {
		weightsOK = false
		errs = add(errs, rangeField("agent.lanes.low", c.Agent.Lanes.Low, 1, maxLaneWeight))
	}
	if !inRange(c.Agent.Lanes.LowFloor, 0, 100) {
		errs = add(errs, rangeField("agent.lanes.low_floor", c.Agent.Lanes.LowFloor, 0, 100))
	}
	if maxOK && weightsOK {
		if _, _, _, err := c.laneSlots(); err != nil {
			errs = add(errs, err)
		}
	}
	hbOK := durationBetween("agent.heartbeat_interval", c.Agent.HeartbeatInterval, maxStall) == nil
	errs = add(errs, durationBetween("agent.heartbeat_interval", c.Agent.HeartbeatInterval, maxStall))
	errs = add(errs, durationBetween("agent.drain_timeout", c.Agent.DrainTimeout, maxStall))
	ackOK := durationBetween("jetstream.consumer.ack_wait", c.JetStream.Consumer.AckWait, maxAckWait) == nil
	if hbOK && ackOK {
		errs = add(errs, heartbeatFits(time.Duration(c.Agent.HeartbeatInterval), time.Duration(c.JetStream.Consumer.AckWait)))
	}
	errs = add(errs, absPath("agent.liveness_file", c.Agent.LivenessFile, false))
	return errs
}

func heartbeatFits(heartbeat, ackWait time.Duration) error {
	if ackWait <= LeaseAbortMargin {
		return &FieldError{
			Field: "jetstream.consumer.ack_wait",
			Text:  "must be greater than " + prettyDuration(LeaseAbortMargin) + ", got " + prettyDuration(ackWait),
		}
	}
	limit := (ackWait - LeaseAbortMargin) / 2
	if heartbeat > limit {
		return &FieldError{
			Field: "agent.heartbeat_interval",
			Text: "must be at most " + prettyDuration(limit) +
				" so two heartbeats fit in ack_wait minus " + prettyDuration(LeaseAbortMargin) +
				", got " + prettyDuration(heartbeat),
		}
	}
	return nil
}

func validAgentID(s string) bool {
	if s == "" || len(s) > maxAgentIDLen {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case i > 0 && (r == '.' || r == '_' || r == '-'):
		default:
			return false
		}
	}
	return true
}

func (c *Config) validateLimits() []error {
	var errs []error
	hi := maxActiveLimit
	if inRange(c.Agent.MaxActive, 1, maxActiveLimit) {
		hi = c.Agent.MaxActive
	}
	if !inRange(c.Limits.PerHost, 0, hi) {
		errs = add(errs, rangeField("limits.per_host", c.Limits.PerHost, 0, hi))
	}
	if !inRange(c.Limits.PerLink, 0, hi) {
		errs = add(errs, rangeField("limits.per_link", c.Limits.PerLink, 0, hi))
	}
	errs = add(errs, rangeField("limits.holding_queue", c.Limits.HoldingQueue, 1, maxHoldingQueue))
	errs = add(errs, bpsField("limits.max_in_bps", c.Limits.MaxInBps))
	errs = add(errs, bpsField("limits.max_out_bps", c.Limits.MaxOutBps))
	errs = add(errs, bpsField("limits.max_total_bps", c.Limits.MaxTotalBps))
	errs = append(errs, validateSites(c.Limits.Sites)...)
	return errs
}

func bpsField(field string, n int64) error {
	if n < 0 || n > maxThroughputBps {
		return &FieldError{
			Field: field,
			Text:  "must be between 0 and " + strconv.FormatInt(maxThroughputBps, 10),
		}
	}
	return nil
}

func validateSites(sites map[string]SiteLimit) []error {
	if len(sites) > maxSiteLimits {
		return []error{&FieldError{
			Field: "limits.sites",
			Text:  "must have at most " + strconv.Itoa(maxSiteLimits) + " entries, got " + strconv.Itoa(len(sites)),
		}}
	}
	keys := make([]string, 0, len(sites))
	for k := range sites {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var errs []error
	for _, k := range keys {
		if k != "*" && !validRSE(k) {
			errs = add(errs, &FieldError{
				Field: "limits.sites",
				Text:  "invalid RSE " + quoteShort(k),
			})
			continue
		}
		site := sites[k]
		prefix := "limits.sites." + k
		errs = add(errs, bpsField(prefix+".max_in_bps", site.MaxInBps))
		errs = add(errs, bpsField(prefix+".max_out_bps", site.MaxOutBps))
		errs = add(errs, bpsField(prefix+".max_total_bps", site.MaxTotalBps))
	}
	return errs
}

func validRSE(s string) bool {
	if s == "" || len(s) > maxStringLen {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

func (c *Config) validateTimeouts() []error {
	return []error{
		durationBetween("timeouts.base", c.Timeouts.Base, maxStall),
		rangeField("timeouts.sec_per_mib", c.Timeouts.SecPerMiB, 0, maxSecPerMiB),
		durationBetween("timeouts.marker_idle", c.Timeouts.MarkerIdle, maxStall),
		durationBetween("timeouts.no_progress", c.Timeouts.NoProgress, maxStall),
	}
}

func (c *Config) validateHTTP() []error {
	var errs []error
	errs = add(errs, durationBetween("http.connect_timeout", c.HTTP.ConnectTimeout, maxOpWindow))
	errs = add(errs, durationBetween("http.keepalive", c.HTTP.Keepalive, maxOpWindow))
	errs = add(errs, durationBetween("http.response_header_timeout", c.HTTP.ResponseHeaderTimeout, maxOpWindow))
	errs = add(errs, durationBetween("http.metadata_timeout", c.HTTP.MetadataTimeout, maxOpWindow))
	if time.Duration(c.HTTP.MetadataTimeout) > 0 && time.Duration(c.HTTP.ResponseHeaderTimeout) > 0 &&
		c.HTTP.MetadataTimeout > c.HTTP.ResponseHeaderTimeout {
		errs = add(errs, &FieldError{
			Field: "http.metadata_timeout",
			Text:  "must be less than or equal to http.response_header_timeout",
		})
	}
	errs = add(errs, durationBetween("http.checksum_timeout", c.HTTP.ChecksumTimeout, maxStall))
	if time.Duration(c.HTTP.ChecksumTimeout) > 0 && time.Duration(c.HTTP.MetadataTimeout) > 0 &&
		c.HTTP.ChecksumTimeout < c.HTTP.MetadataTimeout {
		errs = add(errs, &FieldError{
			Field: "http.checksum_timeout",
			Text:  "must be greater than or equal to http.metadata_timeout",
		})
	}
	errs = add(errs, durationBetween("http.idle_conn_timeout", c.HTTP.IdleConnTimeout, maxOpWindow))
	errs = add(errs, rangeField("http.max_redirects", c.HTTP.MaxRedirects, 1, maxRedirects))
	errs = add(errs, rangeField("http.session_cache_size", c.HTTP.SessionCacheSize, 1, maxSessionCache))
	if c.HTTP.CAPath == "" {
		errs = add(errs, &FieldError{Field: "http.ca_path", Text: "must not be empty"})
	} else {
		errs = add(errs, absPath("http.ca_path", c.HTTP.CAPath, true))
	}
	switch c.HTTP.IPPreference {
	case IPAny, IPv4, IPv6:
	default:
		errs = add(errs, &FieldError{Field: "http.ip_preference", Text: "must be any, v4, or v6"})
	}
	errs = append(errs, validatePrefHosts(c.HTTP.IPPreferenceHosts)...)
	return errs
}

func validatePrefHosts(hosts map[string]string) []error {
	if len(hosts) > maxPrefHosts {
		return []error{&FieldError{
			Field: "http.ip_preference_hosts",
			Text:  "must have at most " + strconv.Itoa(maxPrefHosts) + " entries, got " + strconv.Itoa(len(hosts)),
		}}
	}
	keys := make([]string, 0, len(hosts))
	for k := range hosts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var errs []error
	for _, k := range keys {
		if !validEndpoint(k) {
			errs = add(errs, &FieldError{
				Field: "http.ip_preference_hosts",
				Text:  "invalid host " + quoteShort(k),
			})
			continue
		}
		switch hosts[k] {
		case IPAny, IPv4, IPv6:
		default:
			errs = add(errs, &FieldError{
				Field: "http.ip_preference_hosts",
				Text:  "host " + quoteShort(k) + " preference must be any, v4, or v6",
			})
		}
	}
	return errs
}

func (c *Config) validateToken() []error {
	return []error{
		durationBetween("token.margin", c.Token.Margin, maxStall),
		durationBetween("token.request_timeout", c.Token.RequestTimeout, maxTokenRPC),
		rangeField("token.request_retries", c.Token.RequestRetries, 0, maxRetries),
	}
}

func (c *Config) validateMetrics() []error {
	var errs []error
	errs = add(errs, validateListen(c.Metrics.Listen))
	errs = add(errs, durationBetween("metrics.queue_poll_interval", c.Metrics.QueuePollInterval, maxPoll))
	return errs
}

func validateListen(addr string) error {
	if addr == "" || hasControl(addr) || len(addr) > maxStringLen {
		return &FieldError{Field: "metrics.listen", Text: "must be host:port, for example 127.0.0.1:9464"}
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || host == "*" || strings.ContainsAny(host, " \t") {
		return &FieldError{Field: "metrics.listen", Text: "must be host:port, for example 127.0.0.1:9464"}
	}
	if err := parsePort(port); err != nil {
		return &FieldError{Field: "metrics.listen", Text: "port " + err.Error()}
	}
	return nil
}

func (c *Config) validateJetStream() []error {
	var errs []error
	switch c.JetStream.Replicas {
	case 1, 3, 5:
	default:
		errs = add(errs, &FieldError{
			Field: "jetstream.replicas",
			Text:  "must be 1, 3, or 5, got " + strconv.Itoa(c.JetStream.Replicas),
		})
	}
	dupOK := durationBetween("jetstream.jobs.duplicates", c.JetStream.Jobs.Duplicates, maxDup) == nil
	ageOK := durationBetween("jetstream.jobs.max_age", c.JetStream.Jobs.MaxAge, maxTTL) == nil
	errs = add(errs, durationBetween("jetstream.jobs.duplicates", c.JetStream.Jobs.Duplicates, maxDup))
	errs = add(errs, durationBetween("jetstream.jobs.max_age", c.JetStream.Jobs.MaxAge, maxTTL))
	if dupOK && ageOK && c.JetStream.Jobs.Duplicates >= c.JetStream.Jobs.MaxAge {
		errs = add(errs, &FieldError{
			Field: "jetstream.jobs.duplicates",
			Text:  "must be less than jetstream.jobs.max_age (" + c.JetStream.Jobs.MaxAge.String() + "), got " + c.JetStream.Jobs.Duplicates.String(),
		})
	}
	// AckWait's range is checked with the heartbeat so a bad lease is
	// reported once from validateAgent when both sides are in range.
	if durationBetween("jetstream.consumer.ack_wait", c.JetStream.Consumer.AckWait, maxAckWait) != nil {
		errs = add(errs, durationBetween("jetstream.consumer.ack_wait", c.JetStream.Consumer.AckWait, maxAckWait))
	}
	deliverOK := inRange(c.JetStream.Consumer.MaxDeliver, 1, maxDeliverLimit)
	if !deliverOK {
		errs = add(errs, rangeField("jetstream.consumer.max_deliver", c.JetStream.Consumer.MaxDeliver, 1, maxDeliverLimit))
	}
	backOK := true
	backoff := c.JetStream.Consumer.BackOff
	if len(backoff) < 1 || len(backoff) > maxBackoffEntries {
		backOK = false
		errs = add(errs, &FieldError{
			Field: "jetstream.consumer.backoff",
			Text:  "must have between 1 and " + strconv.Itoa(maxBackoffEntries) + " intervals, got " + strconv.Itoa(len(backoff)),
		})
	} else {
		for i, d := range backoff {
			if err := durationBetween(indexed("jetstream.consumer.backoff", i), d, maxAckWait); err != nil {
				backOK = false
				errs = add(errs, err)
			}
			if i > 0 && d <= backoff[i-1] {
				backOK = false
				errs = add(errs, &FieldError{Field: "jetstream.consumer.backoff", Text: "must be strictly increasing"})
				break
			}
		}
	}
	if deliverOK && backOK && len(backoff) > c.JetStream.Consumer.MaxDeliver {
		errs = add(errs, &FieldError{
			Field: "jetstream.consumer.backoff",
			Text: "has " + strconv.Itoa(len(backoff)) + " intervals but max_deliver is " +
				strconv.Itoa(c.JetStream.Consumer.MaxDeliver),
		})
	}
	lo := 1
	hi := maxAckPendingLimit
	if inRange(c.Agent.MaxActive, 1, maxActiveLimit) {
		lo = c.Agent.MaxActive
	}
	if !inRange(c.JetStream.Consumer.MaxAckPending, lo, hi) {
		errs = add(errs, rangeField("jetstream.consumer.max_ack_pending", c.JetStream.Consumer.MaxAckPending, lo, hi))
	}
	rdOK := durationBetween("jetstream.results.duplicates", c.JetStream.Results.Duplicates, maxDup) == nil
	raOK := durationBetween("jetstream.results.max_age", c.JetStream.Results.MaxAge, maxTTL) == nil
	errs = add(errs, durationBetween("jetstream.results.duplicates", c.JetStream.Results.Duplicates, maxDup))
	errs = add(errs, durationBetween("jetstream.results.max_age", c.JetStream.Results.MaxAge, maxTTL))
	if rdOK && raOK && c.JetStream.Results.Duplicates >= c.JetStream.Results.MaxAge {
		errs = add(errs, &FieldError{
			Field: "jetstream.results.duplicates",
			Text:  "must be less than jetstream.results.max_age (" + c.JetStream.Results.MaxAge.String() + "), got " + c.JetStream.Results.Duplicates.String(),
		})
	}
	cancelOK := durationBetween("jetstream.cancel_ttl", c.JetStream.CancelTTL, maxTTL) == nil
	marginOK := durationBetween("jetstream.cancel_margin", c.JetStream.CancelMargin, maxTTL) == nil
	errs = add(errs, durationBetween("jetstream.cancel_ttl", c.JetStream.CancelTTL, maxTTL))
	errs = add(errs, durationBetween("jetstream.cancel_margin", c.JetStream.CancelMargin, maxTTL))
	errs = add(errs, durationBetween("jetstream.state_ttl", c.JetStream.StateTTL, maxTTL))
	if cancelOK && ageOK && marginOK {
		need, ok := addDuration(c.JetStream.Jobs.MaxAge, c.JetStream.CancelMargin)
		if !ok {
			errs = add(errs, &FieldError{Field: "jetstream.cancel_ttl", Text: "overflows"})
		} else if c.JetStream.CancelTTL < need {
			errs = add(errs, &FieldError{
				Field: "jetstream.cancel_ttl",
				Text: "must be at least jetstream.jobs.max_age plus jetstream.cancel_margin (" +
					need.String() + "), got " + c.JetStream.CancelTTL.String(),
			})
		}
	}
	return errs
}

func addDuration(a, b Duration) (Duration, bool) {
	aa := time.Duration(a)
	bb := time.Duration(b)
	if aa < 0 || bb < 0 || (bb > 0 && aa > time.Duration(math.MaxInt64)-bb) {
		return 0, false
	}
	return Duration(aa + bb), true
}

func durationBetween(field string, d Duration, high time.Duration) error {
	if time.Duration(d) < minDuration || time.Duration(d) > high {
		return &FieldError{
			Field: field,
			Text:  "must be between " + prettyDuration(minDuration) + " and " + prettyDuration(high) + ", got " + d.String(),
		}
	}
	return nil
}

func rangeField(field string, n, lo, hi int) error {
	if inRange(n, lo, hi) {
		return nil
	}
	return &FieldError{
		Field: field,
		Text:  "must be between " + strconv.Itoa(lo) + " and " + strconv.Itoa(hi) + ", got " + strconv.Itoa(n),
	}
}

func inRange(n, lo, hi int) bool {
	return n >= lo && n <= hi
}

func absPath(field, p string, required bool) error {
	if p == "" {
		if required {
			return &FieldError{Field: field, Text: "must not be empty"}
		}
		return nil
	}
	if hasControl(p) {
		return &FieldError{Field: field, Text: "must not contain control characters"}
	}
	if len(p) > maxStringLen {
		return &FieldError{Field: field, Text: "must be at most " + strconv.Itoa(maxStringLen) + " bytes"}
	}
	if !filepath.IsAbs(p) {
		return &FieldError{Field: field, Text: "must be an absolute path"}
	}
	if filepath.Clean(p) != p {
		return &FieldError{Field: field, Text: "must be a clean absolute path"}
	}
	if p == string(filepath.Separator) {
		return &FieldError{Field: field, Text: "must not be the filesystem root"}
	}
	return nil
}

func secretText(field, s string) error {
	if s == "" {
		return nil
	}
	if hasControl(s) {
		return &FieldError{Field: field, Text: "must not contain control characters"}
	}
	if len(s) > maxSecretLen {
		return &FieldError{Field: field, Text: "must be at most " + strconv.Itoa(maxSecretLen) + " bytes"}
	}
	return nil
}

func tokenText(s string) error {
	if err := secretText("nats.token", s); err != nil {
		return err
	}
	if strings.ContainsFunc(s, unicode.IsSpace) {
		return &FieldError{Field: "nats.token", Text: "must not contain whitespace"}
	}
	return nil
}

func boundedString(field, s string, maxLen int) error {
	if s == "" {
		return nil
	}
	if hasControl(s) {
		return &FieldError{Field: field, Text: "must not contain control characters"}
	}
	if len(s) > maxLen {
		return &FieldError{Field: field, Text: "must be at most " + strconv.Itoa(maxLen) + " bytes"}
	}
	return nil
}

func parsePort(port string) error {
	if port == "" || (len(port) > 1 && port[0] == '0') || !isDigits(port) {
		return errors.New("must be between 1 and 65535 without a leading zero")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return errors.New("must be between 1 and 65535 without a leading zero")
	}
	return nil
}

func validEndpoint(s string) bool {
	if s == "" || len(s) > 255 || hasControl(s) || strings.ContainsAny(s, " /\\#") {
		return false
	}
	if ip := net.ParseIP(s); ip != nil {
		return true
	}
	if strings.HasPrefix(s, "[") {
		host, port, err := net.SplitHostPort(s)
		if err != nil || net.ParseIP(host) == nil {
			return false
		}
		return parsePort(port) == nil
	}
	host, port, hasPort := strings.Cut(s, ":")
	if hasPort {
		if strings.Contains(host, ":") || !validHostname(host) {
			return false
		}
		return parsePort(port) == nil
	}
	return validHostname(s)
}

func validHostname(h string) bool {
	if h == "" || len(h) > 253 {
		return false
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.To4() != nil || !strings.Contains(h, ":")
	}
	for label := range strings.SplitSeq(h, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		for i, r := range label {
			ok := r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
			if r == '-' && i > 0 && i < len(label)-1 {
				ok = true
			}
			if !ok {
				return false
			}
		}
	}
	return true
}

func hasControl(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func indexed(field string, i int) string {
	return field + "[" + strconv.Itoa(i) + "]"
}

func quoteShort(s string) string {
	if len(s) > 80 {
		s = s[:80]
	}
	return strconv.Quote(s)
}

func add(errs []error, err error) []error {
	if err == nil {
		return errs
	}
	return append(errs, err)
}
