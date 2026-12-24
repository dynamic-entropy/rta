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
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"
)

// envSetters maps every RTA_ variable to the field it overrides.
// The name is RTA_ plus the YAML path in uppercase, with dots as
// underscores. RTA_CONFIG is not a field: the command reads it as the
// file path. A repeated variable keeps the last value.
var envSetters = map[string]func(*Config, string) error{
	"RTA_NATS_SERVERS":                       setServers,
	"RTA_NATS_USER":                          setString(func(c *Config) *string { return &c.NATS.User }),
	"RTA_NATS_PASSWORD":                      setNonEmpty(func(c *Config) *string { return &c.NATS.Password }, false),
	"RTA_NATS_TOKEN":                         setNonEmpty(func(c *Config) *string { return &c.NATS.Token }, false),
	"RTA_NATS_CREDS_FILE":                    setNonEmpty(func(c *Config) *string { return &c.NATS.CredsFile }, true),
	"RTA_NATS_TLS_ENABLED":                   setBool(func(c *Config) *Bool { return &c.NATS.TLS.Enabled }),
	"RTA_NATS_TLS_CA_FILE":                   setNonEmpty(func(c *Config) *string { return &c.NATS.TLS.CAFile }, true),
	"RTA_NATS_TLS_CERT_FILE":                 setNonEmpty(func(c *Config) *string { return &c.NATS.TLS.CertFile }, true),
	"RTA_NATS_TLS_KEY_FILE":                  setNonEmpty(func(c *Config) *string { return &c.NATS.TLS.KeyFile }, true),
	"RTA_NATS_TLS_INSECURE_SKIP_VERIFY":      setBool(func(c *Config) *Bool { return &c.NATS.TLS.InsecureSkipVerify }),
	"RTA_AGENT_ID":                           setString(func(c *Config) *string { return &c.Agent.ID }),
	"RTA_AGENT_MAX_ACTIVE":                   setInt(func(c *Config) *int { return &c.Agent.MaxActive }),
	"RTA_AGENT_FETCH_BATCH":                  setInt(func(c *Config) *int { return &c.Agent.FetchBatch }),
	"RTA_AGENT_HEARTBEAT_INTERVAL":           setDuration(func(c *Config) *Duration { return &c.Agent.HeartbeatInterval }),
	"RTA_AGENT_DRAIN_TIMEOUT":                setDuration(func(c *Config) *Duration { return &c.Agent.DrainTimeout }),
	"RTA_AGENT_LIVENESS_FILE":                setString(func(c *Config) *string { return &c.Agent.LivenessFile }),
	"RTA_AGENT_LANES_HIGH":                   setInt(func(c *Config) *int { return &c.Agent.Lanes.High }),
	"RTA_AGENT_LANES_NORMAL":                 setInt(func(c *Config) *int { return &c.Agent.Lanes.Normal }),
	"RTA_AGENT_LANES_LOW":                    setInt(func(c *Config) *int { return &c.Agent.Lanes.Low }),
	"RTA_AGENT_LANES_LOW_FLOOR":              setInt(func(c *Config) *int { return &c.Agent.Lanes.LowFloor }),
	"RTA_LIMITS_PER_HOST":                    setInt(func(c *Config) *int { return &c.Limits.PerHost }),
	"RTA_LIMITS_PER_LINK":                    setInt(func(c *Config) *int { return &c.Limits.PerLink }),
	"RTA_LIMITS_HOLDING_QUEUE":               setInt(func(c *Config) *int { return &c.Limits.HoldingQueue }),
	"RTA_LIMITS_MAX_IN_BPS":                  setInt64(func(c *Config) *int64 { return &c.Limits.MaxInBps }),
	"RTA_LIMITS_MAX_OUT_BPS":                 setInt64(func(c *Config) *int64 { return &c.Limits.MaxOutBps }),
	"RTA_LIMITS_MAX_TOTAL_BPS":               setInt64(func(c *Config) *int64 { return &c.Limits.MaxTotalBps }),
	"RTA_LIMITS_SITES":                       setSites,
	"RTA_TIMEOUTS_BASE":                      setDuration(func(c *Config) *Duration { return &c.Timeouts.Base }),
	"RTA_TIMEOUTS_SEC_PER_MIB":               setInt(func(c *Config) *int { return &c.Timeouts.SecPerMiB }),
	"RTA_TIMEOUTS_MARKER_IDLE":               setDuration(func(c *Config) *Duration { return &c.Timeouts.MarkerIdle }),
	"RTA_TIMEOUTS_NO_PROGRESS":               setDuration(func(c *Config) *Duration { return &c.Timeouts.NoProgress }),
	"RTA_HTTP_CONNECT_TIMEOUT":               setDuration(func(c *Config) *Duration { return &c.HTTP.ConnectTimeout }),
	"RTA_HTTP_KEEPALIVE":                     setDuration(func(c *Config) *Duration { return &c.HTTP.Keepalive }),
	"RTA_HTTP_RESPONSE_HEADER_TIMEOUT":       setDuration(func(c *Config) *Duration { return &c.HTTP.ResponseHeaderTimeout }),
	"RTA_HTTP_METADATA_TIMEOUT":              setDuration(func(c *Config) *Duration { return &c.HTTP.MetadataTimeout }),
	"RTA_HTTP_CHECKSUM_TIMEOUT":              setDuration(func(c *Config) *Duration { return &c.HTTP.ChecksumTimeout }),
	"RTA_HTTP_IDLE_CONN_TIMEOUT":             setDuration(func(c *Config) *Duration { return &c.HTTP.IdleConnTimeout }),
	"RTA_HTTP_MAX_REDIRECTS":                 setInt(func(c *Config) *int { return &c.HTTP.MaxRedirects }),
	"RTA_HTTP_SESSION_CACHE_SIZE":            setInt(func(c *Config) *int { return &c.HTTP.SessionCacheSize }),
	"RTA_HTTP_CA_PATH":                       setString(func(c *Config) *string { return &c.HTTP.CAPath }),
	"RTA_HTTP_APPEND_SYSTEM_ROOTS":           setBool(func(c *Config) *Bool { return &c.HTTP.AppendSystemRoots }),
	"RTA_HTTP_IP_PREFERENCE":                 setString(func(c *Config) *string { return &c.HTTP.IPPreference }),
	"RTA_HTTP_IP_PREFERENCE_HOSTS":           setHosts,
	"RTA_TOKEN_MARGIN":                       setDuration(func(c *Config) *Duration { return &c.Token.Margin }),
	"RTA_TOKEN_REQUEST_TIMEOUT":              setDuration(func(c *Config) *Duration { return &c.Token.RequestTimeout }),
	"RTA_TOKEN_REQUEST_RETRIES":              setInt(func(c *Config) *int { return &c.Token.RequestRetries }),
	"RTA_METRICS_ENABLED":                    setBool(func(c *Config) *Bool { return &c.Metrics.Enabled }),
	"RTA_METRICS_LISTEN":                     setString(func(c *Config) *string { return &c.Metrics.Listen }),
	"RTA_METRICS_AGGREGATE_LINKS":            setBool(func(c *Config) *Bool { return &c.Metrics.AggregateLinks }),
	"RTA_METRICS_QUEUE_POLL_INTERVAL":        setDuration(func(c *Config) *Duration { return &c.Metrics.QueuePollInterval }),
	"RTA_JETSTREAM_REPLICAS":                 setInt(func(c *Config) *int { return &c.JetStream.Replicas }),
	"RTA_JETSTREAM_JOBS_DUPLICATES":          setDuration(func(c *Config) *Duration { return &c.JetStream.Jobs.Duplicates }),
	"RTA_JETSTREAM_JOBS_MAX_AGE":             setDuration(func(c *Config) *Duration { return &c.JetStream.Jobs.MaxAge }),
	"RTA_JETSTREAM_CONSUMER_ACK_WAIT":        setDuration(func(c *Config) *Duration { return &c.JetStream.Consumer.AckWait }),
	"RTA_JETSTREAM_CONSUMER_MAX_DELIVER":     setInt(func(c *Config) *int { return &c.JetStream.Consumer.MaxDeliver }),
	"RTA_JETSTREAM_CONSUMER_BACKOFF":         setBackoff,
	"RTA_JETSTREAM_CONSUMER_MAX_ACK_PENDING": setInt(func(c *Config) *int { return &c.JetStream.Consumer.MaxAckPending }),
	"RTA_JETSTREAM_RESULTS_MAX_AGE":          setDuration(func(c *Config) *Duration { return &c.JetStream.Results.MaxAge }),
	"RTA_JETSTREAM_RESULTS_DUPLICATES":       setDuration(func(c *Config) *Duration { return &c.JetStream.Results.Duplicates }),
	"RTA_JETSTREAM_CANCEL_TTL":               setDuration(func(c *Config) *Duration { return &c.JetStream.CancelTTL }),
	"RTA_JETSTREAM_CANCEL_MARGIN":            setDuration(func(c *Config) *Duration { return &c.JetStream.CancelMargin }),
	"RTA_JETSTREAM_STATE_TTL":                setDuration(func(c *Config) *Duration { return &c.JetStream.StateTTL }),
}

func applyEnv(cfg *Config, environ []string) error {
	vals := make(map[string]string)
	for _, entry := range environ {
		key, val, ok := strings.Cut(entry, "=")
		if !ok || key == "RTA_CONFIG" || !strings.HasPrefix(key, "RTA_") {
			continue
		}
		vals[key] = val
	}
	keys := make([]string, 0, len(vals))
	for key := range vals {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var errs []error
	for _, key := range keys {
		set, ok := envSetters[key]
		if !ok {
			errs = add(errs, &FieldError{Field: key, Text: "unknown setting"})
			continue
		}
		if err := set(cfg, vals[key]); err != nil {
			errs = add(errs, &FieldError{Field: key, Text: err.Error()})
		}
	}
	return errors.Join(errs...)
}

const emptyOverrideText = "must not be empty; unset the variable to keep the file value"

func setString(sel func(*Config) *string) func(*Config, string) error {
	return func(c *Config, v string) error {
		*sel(c) = strings.TrimSpace(v)
		return nil
	}
}

func setNonEmpty(sel func(*Config) *string, trim bool) func(*Config, string) error {
	return func(c *Config, v string) error {
		if trim {
			v = strings.TrimSpace(v)
		}
		if v == "" {
			return errors.New(emptyOverrideText)
		}
		*sel(c) = v
		return nil
	}
}

func setBool(sel func(*Config) *Bool) func(*Config, string) error {
	return func(c *Config, v string) error {
		b, err := parseBoolValue(v)
		if err != nil {
			return err
		}
		*sel(c) = Bool(b)
		return nil
	}
}

func setInt(sel func(*Config) *int) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := parseIntValue(v)
		if err != nil {
			return err
		}
		*sel(c) = n
		return nil
	}
}

func setInt64(sel func(*Config) *int64) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := parseInt64Value(v)
		if err != nil {
			return err
		}
		*sel(c) = n
		return nil
	}
}

func setDuration(sel func(*Config) *Duration) func(*Config, string) error {
	return func(c *Config, v string) error {
		d, err := parseDuration(v)
		if err != nil {
			return err
		}
		*sel(c) = Duration(d)
		return nil
	}
}

func setServers(c *Config, v string) error {
	parts, err := splitComma(v)
	if err != nil {
		return err
	}
	c.NATS.Servers = parts
	return nil
}

func setBackoff(c *Config, v string) error {
	parts, err := splitComma(v)
	if err != nil {
		return err
	}
	out := make([]Duration, len(parts))
	for i, part := range parts {
		d, err := parseDuration(part)
		if err != nil {
			return err
		}
		out[i] = Duration(d)
	}
	c.JetStream.Consumer.BackOff = out
	return nil
}

func setHosts(c *Config, v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.New(emptyOverrideText)
	}
	hosts, err := parseHosts(v)
	if err != nil {
		return err
	}
	c.HTTP.IPPreferenceHosts = hosts
	return nil
}

func splitComma(v string) ([]string, error) {
	if strings.TrimSpace(v) == "" {
		return []string{}, nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, errors.New("empty list entry")
		}
		out = append(out, part)
	}
	return out, nil
}

func setSites(c *Config, v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.New(emptyOverrideText)
	}
	var sites map[string]SiteLimit
	if err := json.Unmarshal([]byte(v), &sites); err != nil {
		return errors.New("must be a JSON object of RSE throughput caps")
	}
	if sites == nil {
		sites = map[string]SiteLimit{}
	}
	c.Limits.Sites = sites
	return nil
}

func parseHosts(v string) (map[string]string, error) {
	parts, err := splitComma(v)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(parts))
	for _, part := range parts {
		host, pref, ok := strings.Cut(part, "=")
		if !ok {
			return nil, errors.New("must be comma-separated host=preference pairs")
		}
		host = strings.TrimSpace(host)
		pref = strings.TrimSpace(pref)
		if host == "" || pref == "" {
			return nil, errors.New("must be comma-separated host=preference pairs")
		}
		if _, dup := out[host]; dup {
			return nil, errors.New("duplicate host " + strconv.Quote(host))
		}
		out[host] = pref
	}
	return out, nil
}

func parseBoolValue(v string) (bool, error) {
	switch strings.TrimSpace(v) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, errors.New("must be true or false")
	}
}

func parseIntValue(v string) (int, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, errors.New("must not be empty")
	}
	if v[0] == '+' || (len(v) > 1 && v[0] == '0') {
		return 0, errors.New("must be a base-10 integer without a leading zero")
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, errors.New("must be an integer")
	}
	if int64(int(n)) != n {
		return 0, errors.New("integer overflows")
	}
	return int(n), nil
}

func parseInt64Value(v string) (int64, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, errors.New("must not be empty")
	}
	if v[0] == '+' || (len(v) > 1 && v[0] == '0') {
		return 0, errors.New("must be a base-10 integer without a leading zero")
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, errors.New("must be an integer")
	}
	return n, nil
}
