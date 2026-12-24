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
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestValidateRejects(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{name: "http scheme", edit: func(c *Config) { c.NATS.Servers = []string{"http://h:4222"} }, want: "nats.servers[0]: scheme must be nats or tls"},
		{name: "missing host", edit: func(c *Config) { c.NATS.Servers = []string{"nats://"} }, want: "nats.servers[0]: host is required"},
		{name: "bare host", edit: func(c *Config) { c.NATS.Servers = []string{"127.0.0.1:4222"} }, want: "nats.servers[0]: scheme must be nats or tls"},
		{name: "empty server", edit: func(c *Config) { c.NATS.Servers = []string{"  "} }, want: "nats.servers[0]: must not be empty"},
		{name: "path", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:4222/queue"} }, want: "must not include a path"},
		{name: "query", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:4222?x=1"} }, want: "must not include a query or fragment"},
		{name: "fragment", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:4222#x"} }, want: "must not include a query or fragment"},
		{name: "port zero", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:0"} }, want: "must be between 1 and 65535"},
		{name: "port high", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:65536"} }, want: "must be between 1 and 65535"},
		{name: "port leading zero", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:0422"} }, want: "leading zero"},
		{name: "duplicate case and default port", edit: func(c *Config) {
			c.NATS.Servers = []string{"nats://Host:4222", "nats://host"}
		}, want: "duplicates nats.servers[0]"},
		{name: "duplicate ipv6", edit: func(c *Config) {
			c.NATS.Servers = []string{"nats://[::1]:4222", "nats://[0:0:0:0:0:0:0:1]:4222"}
		}, want: "duplicates nats.servers[0]"},
		{name: "too many servers", edit: func(c *Config) {
			s := make([]string, 17)
			for i := range s {
				s[i] = "nats://h" + strconv.Itoa(i) + ":4222"
			}
			c.NATS.Servers = s
		}, want: "nats.servers: must have between 1 and 16"},
		{name: "user and token", edit: func(c *Config) { c.NATS.User, c.NATS.Token = "rta", "tok" }, want: "set only one of user/password, token, or creds_file"},
		{name: "user and creds", edit: func(c *Config) { c.NATS.User, c.NATS.CredsFile = "rta", "/tmp/rta.creds" }, want: "set only one of"},
		{name: "password without user", edit: func(c *Config) { c.NATS.Password = "secret" }, want: "nats.user: required when nats.password is set"},
		{name: "token whitespace", edit: func(c *Config) { c.NATS.Token = "a b" }, want: "nats.token: must not contain whitespace"},
		{name: "password control", edit: func(c *Config) { c.NATS.User, c.NATS.Password = "rta", "a\nb" }, want: "nats.password: must not contain control characters"},
		{name: "cert without key", edit: func(c *Config) {
			c.NATS.TLS.Enabled = true
			c.NATS.TLS.CertFile = "/tmp/cert.pem"
		}, want: "cert_file and key_file must both be set"},
		{name: "insecure and ca", edit: func(c *Config) {
			c.NATS.TLS.Enabled = true
			c.NATS.TLS.InsecureSkipVerify = true
			c.NATS.TLS.CAFile = "/tmp/ca.pem"
		}, want: "insecure_skip_verify and ca_file are mutually exclusive"},
		{name: "tls material while disabled", edit: func(c *Config) { c.NATS.TLS.CAFile = "/tmp/ca.pem" }, want: "nats.tls.enabled: must be true"},
		{name: "tls url while disabled", edit: func(c *Config) { c.NATS.Servers = []string{"tls://h:4222"} }, want: "nats.servers[0]: scheme must be nats when nats.tls.enabled is false"},
		{name: "plaintext while tls enabled", edit: func(c *Config) { c.NATS.TLS.Enabled = true }, want: "nats.servers[0]: scheme must be tls when nats.tls.enabled is true"},
		{name: "mixed schemes", edit: func(c *Config) {
			c.NATS.TLS.Enabled = true
			c.NATS.Servers = []string{"tls://a:4222", "nats://b:4222"}
		}, want: "nats.servers[1]: scheme must be tls when nats.tls.enabled is true"},
		{name: "relative creds", edit: func(c *Config) { c.NATS.CredsFile = "rta.creds" }, want: "nats.creds_file: must be an absolute path"},
		{name: "unclean cert", edit: func(c *Config) {
			c.NATS.TLS.Enabled = true
			c.NATS.TLS.CertFile = "/tmp/../tmp/cert.pem"
			c.NATS.TLS.KeyFile = "/tmp/key.pem"
		}, want: "nats.tls.cert_file: must be a clean absolute path"},
		{name: "root ca", edit: func(c *Config) {
			c.NATS.TLS.Enabled = true
			c.NATS.TLS.CAFile = "/"
		}, want: "must not be the filesystem root"},
		{name: "max active zero", edit: func(c *Config) { c.Agent.MaxActive = 0 }, want: "agent.max_active: must be between 1 and 1000000"},
		{name: "max active huge", edit: func(c *Config) { c.Agent.MaxActive = 1_000_001 }, want: "agent.max_active:"},
		{name: "low lane starved", edit: func(c *Config) { c.Agent.MaxActive = 9 }, want: `gives 0 slots to "low"`},
		{name: "fetch zero", edit: func(c *Config) { c.Agent.FetchBatch = 0 }, want: "agent.fetch_batch: must be between 1 and 256"},
		{name: "fetch over cap", edit: func(c *Config) { c.Agent.FetchBatch = 257 }, want: "agent.fetch_batch:"},
		{name: "lane zero", edit: func(c *Config) { c.Agent.Lanes.Low = 0 }, want: "agent.lanes.low:"},
		{name: "low floor negative", edit: func(c *Config) { c.Agent.Lanes.LowFloor = -1 }, want: "agent.lanes.low_floor:"},
		{name: "low floor over 100", edit: func(c *Config) { c.Agent.Lanes.LowFloor = 101 }, want: "agent.lanes.low_floor: must be between 0 and 100"},
		{name: "heartbeat zero", edit: func(c *Config) { c.Agent.HeartbeatInterval = 0 }, want: "agent.heartbeat_interval:"},
		{name: "heartbeat too long for ack", edit: func(c *Config) { c.Agent.HeartbeatInterval = Duration(46 * time.Second) }, want: "agent.heartbeat_interval: must be at most 45s"},
		{name: "ack wait inside margin", edit: func(c *Config) {
			c.Agent.HeartbeatInterval = Duration(time.Second)
			c.JetStream.Consumer.AckWait = Duration(30 * time.Second)
		}, want: "jetstream.consumer.ack_wait: must be greater than 30s"},
		{name: "drain zero", edit: func(c *Config) { c.Agent.DrainTimeout = 0 }, want: "agent.drain_timeout:"},
		{name: "bad agent id", edit: func(c *Config) { c.Agent.ID = ".rta" }, want: "agent.id:"},
		{name: "agent id space", edit: func(c *Config) { c.Agent.ID = "rta 1" }, want: "agent.id:"},
		{name: "relative liveness", edit: func(c *Config) { c.Agent.LivenessFile = "rta.live" }, want: "agent.liveness_file: must be an absolute path"},
		{name: "per host over active", edit: func(c *Config) { c.Limits.PerHost = 2001 }, want: "limits.per_host: must be between 0 and 2000"},
		{name: "per link negative", edit: func(c *Config) { c.Limits.PerLink = -1 }, want: "limits.per_link:"},
		{name: "holding zero", edit: func(c *Config) { c.Limits.HoldingQueue = 0 }, want: "limits.holding_queue:"},
		{name: "max in negative", edit: func(c *Config) { c.Limits.MaxInBps = -1 }, want: "limits.max_in_bps:"},
		{name: "site rse invalid", edit: func(c *Config) {
			c.Limits.Sites = map[string]SiteLimit{"SITE.A": {MaxInBps: 1}}
		}, want: "limits.sites:"},
		{name: "base zero", edit: func(c *Config) { c.Timeouts.Base = 0 }, want: "timeouts.base:"},
		{name: "sec per mib negative", edit: func(c *Config) { c.Timeouts.SecPerMiB = -1 }, want: "timeouts.sec_per_mib: must be between 0 and 3600"},
		{name: "sec per mib high", edit: func(c *Config) { c.Timeouts.SecPerMiB = 3601 }, want: "timeouts.sec_per_mib:"},
		{name: "marker idle zero", edit: func(c *Config) { c.Timeouts.MarkerIdle = 0 }, want: "timeouts.marker_idle:"},
		{name: "no progress zero", edit: func(c *Config) { c.Timeouts.NoProgress = 0 }, want: "timeouts.no_progress:"},
		{name: "connect zero", edit: func(c *Config) { c.HTTP.ConnectTimeout = 0 }, want: "http.connect_timeout:"},
		{name: "connect over cap", edit: func(c *Config) { c.HTTP.ConnectTimeout = Duration(10*time.Minute + time.Second) }, want: "http.connect_timeout:"},
		{name: "metadata timeout zero", edit: func(c *Config) { c.HTTP.MetadataTimeout = 0 }, want: "http.metadata_timeout:"},
		{name: "metadata timeout over header timeout", edit: func(c *Config) {
			c.HTTP.MetadataTimeout = Duration(121 * time.Second)
		}, want: "http.metadata_timeout: must be less than or equal to http.response_header_timeout"},
		{name: "checksum timeout zero", edit: func(c *Config) { c.HTTP.ChecksumTimeout = 0 }, want: "http.checksum_timeout:"},
		{name: "checksum timeout below metadata", edit: func(c *Config) {
			c.HTTP.ChecksumTimeout = Duration(30 * time.Second)
		}, want: "http.checksum_timeout: must be greater than or equal to http.metadata_timeout"},
		{name: "redirects zero", edit: func(c *Config) { c.HTTP.MaxRedirects = 0 }, want: "http.max_redirects: must be between 1 and 10"},
		{name: "redirects over cap", edit: func(c *Config) { c.HTTP.MaxRedirects = 11 }, want: "http.max_redirects:"},
		{name: "session cache zero", edit: func(c *Config) { c.HTTP.SessionCacheSize = 0 }, want: "http.session_cache_size:"},
		{name: "ca empty", edit: func(c *Config) { c.HTTP.CAPath = "" }, want: "http.ca_path: must not be empty"},
		{name: "ca relative", edit: func(c *Config) { c.HTTP.CAPath = "certs" }, want: "http.ca_path: must be an absolute path"},
		{name: "ip preference", edit: func(c *Config) { c.HTTP.IPPreference = "ipv4" }, want: "http.ip_preference: must be any, v4, or v6"},
		{name: "host preference", edit: func(c *Config) {
			c.HTTP.IPPreferenceHosts = map[string]string{"se.example:443": "ipv4"}
		}, want: `host "se.example:443" preference must be any, v4, or v6`},
		{name: "bad host key", edit: func(c *Config) {
			c.HTTP.IPPreferenceHosts = map[string]string{"*": IPv4}
		}, want: "http.ip_preference_hosts: invalid host"},
		{name: "token margin zero", edit: func(c *Config) { c.Token.Margin = 0 }, want: "token.margin:"},
		{name: "token timeout over cap", edit: func(c *Config) { c.Token.RequestTimeout = Duration(time.Minute + time.Second) }, want: "token.request_timeout:"},
		{name: "retries negative", edit: func(c *Config) { c.Token.RequestRetries = -1 }, want: "token.request_retries:"},
		{name: "retries high", edit: func(c *Config) { c.Token.RequestRetries = 101 }, want: "token.request_retries:"},
		{name: "listen empty", edit: func(c *Config) { c.Metrics.Listen = "" }, want: "metrics.listen: must be host:port"},
		{name: "listen missing host", edit: func(c *Config) { c.Metrics.Listen = ":9464" }, want: "metrics.listen:"},
		{name: "listen port zero", edit: func(c *Config) { c.Metrics.Listen = "127.0.0.1:0" }, want: "metrics.listen: port"},
		{name: "listen port high", edit: func(c *Config) { c.Metrics.Listen = "127.0.0.1:99999" }, want: "metrics.listen: port"},
		{name: "listen leading zero", edit: func(c *Config) { c.Metrics.Listen = "127.0.0.1:09464" }, want: "leading zero"},
		{name: "poll zero", edit: func(c *Config) { c.Metrics.QueuePollInterval = 0 }, want: "metrics.queue_poll_interval:"},
		{name: "replicas even", edit: func(c *Config) { c.JetStream.Replicas = 2 }, want: "jetstream.replicas: must be 1, 3, or 5"},
		{name: "jobs duplicates zero", edit: func(c *Config) { c.JetStream.Jobs.Duplicates = 0 }, want: "jetstream.jobs.duplicates:"},
		{name: "jobs duplicates not inside max age", edit: func(c *Config) {
			c.JetStream.Jobs.MaxAge = Duration(2 * time.Hour)
			c.JetStream.Jobs.Duplicates = Duration(2 * time.Hour)
			c.JetStream.CancelTTL = Duration(3 * time.Hour)
		}, want: "jetstream.jobs.duplicates: must be less than jetstream.jobs.max_age"},
		{name: "ack wait zero", edit: func(c *Config) { c.JetStream.Consumer.AckWait = 0 }, want: "jetstream.consumer.ack_wait:"},
		{name: "max deliver zero", edit: func(c *Config) { c.JetStream.Consumer.MaxDeliver = 0 }, want: "jetstream.consumer.max_deliver:"},
		{name: "backoff empty", edit: func(c *Config) { c.JetStream.Consumer.BackOff = nil }, want: "jetstream.consumer.backoff: must have between 1 and 16"},
		{name: "backoff not increasing", edit: func(c *Config) {
			c.JetStream.Consumer.BackOff = []Duration{Duration(time.Minute), Duration(time.Minute)}
		}, want: "jetstream.consumer.backoff: must be strictly increasing"},
		{name: "backoff longer than max deliver", edit: func(c *Config) {
			c.JetStream.Consumer.MaxDeliver = 1
			c.JetStream.Consumer.BackOff = []Duration{Duration(time.Second), Duration(2 * time.Second)}
		}, want: "has 2 intervals but max_deliver is 1"},
		{name: "ack pending below max active", edit: func(c *Config) { c.JetStream.Consumer.MaxAckPending = 1999 }, want: "jetstream.consumer.max_ack_pending: must be between 2000 and 10000000"},
		{name: "results duplicates not inside max age", edit: func(c *Config) {
			c.JetStream.Results.MaxAge = Duration(time.Hour)
			c.JetStream.Results.Duplicates = Duration(time.Hour)
		}, want: "jetstream.results.duplicates: must be less than"},
		{name: "cancel ttl short of margin", edit: func(c *Config) {
			c.JetStream.Jobs.MaxAge = Duration(48 * time.Hour)
			c.JetStream.CancelMargin = Duration(24 * time.Hour)
			c.JetStream.CancelTTL = Duration(72*time.Hour - time.Second)
		}, want: "must be at least jetstream.jobs.max_age plus jetstream.cancel_margin"},
		{name: "state ttl zero", edit: func(c *Config) { c.JetStream.StateTTL = 0 }, want: "jetstream.state_ttl:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.edit(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q, want substring %q", err.Error(), tt.want)
			}
			for line := range strings.SplitSeq(err.Error(), "\n") {
				if strings.HasSuffix(line, ".") {
					t.Fatalf("error line ends with a period: %q", line)
				}
			}
		})
	}
}

func TestValidateAcceptsBoundaries(t *testing.T) {
	tests := []struct {
		name string
		edit func(*Config)
	}{
		{name: "ipv6 server", edit: func(c *Config) { c.NATS.Servers = []string{"nats://[2001:db8::1]:4222"} }},
		{name: "trailing slash", edit: func(c *Config) { c.NATS.Servers = []string{"nats://h:4222/"} }},
		{name: "uppercase scheme", edit: func(c *Config) { c.NATS.Servers = []string{"NATS://h:4222"} }},
		{name: "user only", edit: func(c *Config) { c.NATS.User = "rta" }},
		{name: "password with spaces", edit: func(c *Config) { c.NATS.User, c.NATS.Password = "rta", " secret " }},
		{name: "token only", edit: func(c *Config) { c.NATS.Token = "tok" }},
		{name: "creds file", edit: func(c *Config) { c.NATS.CredsFile = "/tmp/rta.creds" }},
		{name: "tls url", edit: func(c *Config) {
			c.NATS.Servers = []string{"tls://h:4222"}
			c.NATS.TLS.Enabled = true
		}},
		{name: "insecure tls", edit: func(c *Config) {
			c.NATS.Servers = []string{"tls://h:4222"}
			c.NATS.TLS.Enabled = true
			c.NATS.TLS.InsecureSkipVerify = true
		}},
		{name: "client cert", edit: func(c *Config) {
			c.NATS.Servers = []string{"tls://h:4222"}
			c.NATS.TLS.Enabled = true
			c.NATS.TLS.CertFile = "/tmp/cert.pem"
			c.NATS.TLS.KeyFile = "/tmp/key.pem"
		}},
		{name: "max active gives every lane a slot", edit: func(c *Config) { c.Agent.MaxActive = 10 }},
		{name: "equal weights", edit: func(c *Config) {
			c.Agent.Lanes = Lanes{High: 1, Normal: 1, Low: 1}
			c.Agent.MaxActive = 3
		}},
		{name: "fetch edges", edit: func(c *Config) { c.Agent.FetchBatch = 1 }},
		{name: "fetch cap", edit: func(c *Config) { c.Agent.FetchBatch = 256 }},
		{name: "heartbeat fills the window", edit: func(c *Config) { c.Agent.HeartbeatInterval = Duration(45 * time.Second) }},
		{name: "ack wait exactly fits two heartbeats", edit: func(c *Config) { c.JetStream.Consumer.AckWait = Duration(90 * time.Second) }},
		{name: "agent id", edit: func(c *Config) { c.Agent.ID = "a.b_c-1" }},
		{name: "liveness", edit: func(c *Config) { c.Agent.LivenessFile = "/tmp/rta.live" }},
		{name: "per host at the cap", edit: func(c *Config) { c.Limits.PerHost = 2000 }},
		{name: "sec per mib zero", edit: func(c *Config) { c.Timeouts.SecPerMiB = 0 }},
		{name: "sec per mib cap", edit: func(c *Config) { c.Timeouts.SecPerMiB = 3600 }},
		{name: "redirect edges", edit: func(c *Config) { c.HTTP.MaxRedirects = 1 }},
		{name: "redirect cap", edit: func(c *Config) { c.HTTP.MaxRedirects = 10 }},
		{name: "ip v6", edit: func(c *Config) { c.HTTP.IPPreference = IPv6 }},
		{name: "host preferences", edit: func(c *Config) {
			c.HTTP.IPPreferenceHosts = map[string]string{
				"se.example":      IPv4,
				"se.example:8443": IPv6,
				"[::1]:443":       IPAny,
				"127.0.0.1":       IPv4,
			}
		}},
		{name: "listen ipv6", edit: func(c *Config) { c.Metrics.Listen = "[::1]:9464" }},
		{name: "listen all interfaces", edit: func(c *Config) { c.Metrics.Listen = "0.0.0.0:9464" }},
		{name: "metrics on", edit: func(c *Config) { c.Metrics.Enabled = true }},
		{name: "replicas one and five", edit: func(c *Config) { c.JetStream.Replicas = 1 }},
		{name: "ack pending equals max active", edit: func(c *Config) { c.JetStream.Consumer.MaxAckPending = 2000 }},
		{name: "retries zero", edit: func(c *Config) { c.Token.RequestRetries = 0 }},
		{name: "token timeout cap", edit: func(c *Config) { c.Token.RequestTimeout = Duration(time.Minute) }},
		{name: "cancel ttl meets margin", edit: func(c *Config) {
			c.JetStream.Jobs.MaxAge = Duration(48 * time.Hour)
			c.JetStream.CancelMargin = Duration(24 * time.Hour)
			c.JetStream.CancelTTL = Duration(72 * time.Hour)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.edit(&cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
	cfg := validConfig()
	cfg.JetStream.Replicas = 5
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestUserinfoIsNotEchoed(t *testing.T) {
	cfg := validConfig()
	cfg.NATS.Servers = []string{"nats://user-Zz9:s3cret@h:4222"}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "user-Zz9") {
		t.Fatalf("secret leaked: %s", err.Error())
	}
	if !strings.Contains(err.Error(), "must not include userinfo") {
		t.Fatal(err)
	}
}

func TestValidateReportsEveryProblem(t *testing.T) {
	cfg := validConfig()
	cfg.Agent.MaxActive = 0
	cfg.Timeouts.SecPerMiB = -1
	cfg.NATS.Servers = []string{"http://h"}
	err := cfg.Validate()
	fields := map[string]bool{}
	for _, fe := range fieldErrors(err) {
		fields[fe.Field] = true
	}
	for _, field := range []string{"agent.max_active", "timeouts.sec_per_mib", "nats.servers[0]"} {
		if !fields[field] {
			t.Fatalf("missing %s in %v", field, err)
		}
	}
}

func TestLongAgentID(t *testing.T) {
	cfg := validConfig()
	cfg.Agent.ID = strings.Repeat("a", 128)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Agent.ID = strings.Repeat("a", 129)
	if err := cfg.Validate(); err == nil {
		t.Fatal("129-byte id accepted")
	}
}

func fieldErrors(err error) []*FieldError {
	if err == nil {
		return nil
	}
	type multi interface{ Unwrap() []error }
	if m, ok := err.(multi); ok {
		var out []*FieldError
		for _, e := range m.Unwrap() {
			out = append(out, fieldErrors(e)...)
		}
		return out
	}
	if fe, ok := errors.AsType[*FieldError](err); ok {
		return []*FieldError{fe}
	}
	return nil
}
