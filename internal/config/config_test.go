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
	"bytes"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"
)

func TestDefaultsMatchDesign(t *testing.T) {
	cfg := Defaults()
	if cfg.Agent.MaxActive != 2000 || cfg.Agent.FetchBatch != 256 {
		t.Fatalf("agent concurrency: %+v", cfg.Agent)
	}
	if cfg.Agent.Lanes != (Lanes{High: 60, Normal: 30, Low: 10, LowFloor: 10}) {
		t.Fatalf("lanes: %+v", cfg.Agent.Lanes)
	}
	if cfg.Agent.HeartbeatInterval != Duration(30*time.Second) || cfg.Agent.DrainTimeout != Duration(10*time.Minute) {
		t.Fatalf("lifecycle: heartbeat %s drain %s", cfg.Agent.HeartbeatInterval, cfg.Agent.DrainTimeout)
	}
	if cfg.Agent.ID != "" || cfg.Agent.LivenessFile != "" {
		t.Fatalf("id %q liveness %q", cfg.Agent.ID, cfg.Agent.LivenessFile)
	}
	if cfg.Limits.PerHost != 0 || cfg.Limits.PerLink != 0 || cfg.Limits.HoldingQueue != 2000 {
		t.Fatalf("limits: %+v", cfg.Limits)
	}
	if cfg.Limits.MaxInBps != 0 || cfg.Limits.MaxOutBps != 0 || cfg.Limits.MaxTotalBps != 0 || len(cfg.Limits.Sites) != 0 {
		t.Fatalf("throughput limits: %+v", cfg.Limits)
	}
	if cfg.Timeouts.Base != Duration(600*time.Second) || cfg.Timeouts.SecPerMiB != 2 {
		t.Fatalf("transfer formula: %+v", cfg.Timeouts)
	}
	if cfg.Timeouts.MarkerIdle != Duration(300*time.Second) || cfg.Timeouts.NoProgress != Duration(600*time.Second) {
		t.Fatalf("stalls: %+v", cfg.Timeouts)
	}
	if cfg.HTTP.ConnectTimeout != Duration(10*time.Second) || cfg.HTTP.Keepalive != Duration(30*time.Second) {
		t.Fatalf("dial: %+v", cfg.HTTP)
	}
	if cfg.HTTP.ResponseHeaderTimeout != Duration(120*time.Second) || cfg.HTTP.MetadataTimeout != Duration(90*time.Second) || cfg.HTTP.ChecksumTimeout != Duration(300*time.Second) || cfg.HTTP.IdleConnTimeout != Duration(90*time.Second) {
		t.Fatalf("http timeouts: %+v", cfg.HTTP)
	}
	if cfg.HTTP.MaxRedirects != 10 || cfg.HTTP.SessionCacheSize != 4096 {
		t.Fatalf("redirects %d cache %d", cfg.HTTP.MaxRedirects, cfg.HTTP.SessionCacheSize)
	}
	if cfg.HTTP.CAPath != "/etc/grid-security/certificates" || bool(cfg.HTTP.AppendSystemRoots) || cfg.HTTP.IPPreference != IPAny {
		t.Fatalf("trust: %+v", cfg.HTTP)
	}
	if cfg.Token.Margin != Duration(300*time.Second) || cfg.Token.RequestTimeout != Duration(5*time.Second) || cfg.Token.RequestRetries != 2 {
		t.Fatalf("token: %+v", cfg.Token)
	}
	if bool(cfg.Metrics.Enabled) || cfg.Metrics.Listen != "127.0.0.1:9464" || bool(cfg.Metrics.AggregateLinks) {
		t.Fatalf("metrics: %+v", cfg.Metrics)
	}
	if cfg.Metrics.QueuePollInterval != Duration(15*time.Second) {
		t.Fatalf("poll %s", cfg.Metrics.QueuePollInterval)
	}
	if cfg.JetStream.Replicas != 3 || cfg.JetStream.Consumer.AckWait != Duration(120*time.Second) || cfg.JetStream.Consumer.MaxDeliver != 5 {
		t.Fatalf("jetstream: %+v", cfg.JetStream)
	}
	if cfg.JetStream.Consumer.MaxAckPending != 10000 {
		t.Fatalf("ack pending %d", cfg.JetStream.Consumer.MaxAckPending)
	}
	wantBack := []Duration{Duration(2 * time.Minute), Duration(5 * time.Minute), Duration(10 * time.Minute)}
	if len(cfg.JetStream.Consumer.BackOff) != len(wantBack) {
		t.Fatalf("backoff %+v", cfg.JetStream.Consumer.BackOff)
	}
	for i := range wantBack {
		if cfg.JetStream.Consumer.BackOff[i] != wantBack[i] {
			t.Fatalf("backoff[%d] = %s", i, cfg.JetStream.Consumer.BackOff[i])
		}
	}
	week := Duration(7 * 24 * time.Hour)
	// Decision log #10: RTA_JOBS MaxAge is 1 day, matching Rucio [rta] jobs_max_age (86400s).
	if cfg.JetStream.Jobs.Duplicates != Duration(15*time.Minute) || cfg.JetStream.Jobs.MaxAge != Duration(24*time.Hour) {
		t.Fatalf("jobs: %+v", cfg.JetStream.Jobs)
	}
	if cfg.JetStream.Results.MaxAge != week || cfg.JetStream.Results.Duplicates != Duration(time.Hour) {
		t.Fatalf("results: %+v", cfg.JetStream.Results)
	}
	if cfg.JetStream.CancelTTL != Duration(14*24*time.Hour) || cfg.JetStream.CancelMargin != Duration(7*24*time.Hour) || cfg.JetStream.StateTTL != week {
		t.Fatalf("ttl cancel %s state %s", cfg.JetStream.CancelTTL, cfg.JetStream.StateTTL)
	}
	// rta_cancel must outlive the queue time and the transfer.
	if cfg.JetStream.CancelTTL < cfg.JetStream.Jobs.MaxAge+cfg.JetStream.CancelMargin {
		t.Fatalf("cancel ttl %s is below jobs max age %s plus cancel margin %s",
			cfg.JetStream.CancelTTL, cfg.JetStream.Jobs.MaxAge, cfg.JetStream.CancelMargin)
	}
	if len(cfg.NATS.Servers) != 0 || cfg.NATS.User != "" || bool(cfg.NATS.TLS.Enabled) {
		t.Fatalf("nats should be unset: %+v", cfg.NATS)
	}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "nats.servers") {
		t.Fatalf("defaults without servers: %v", err)
	}
}

func TestDefaultsDoNotShareBacking(t *testing.T) {
	a := Defaults()
	a.JetStream.Consumer.BackOff[0] = 0
	a.HTTP.IPPreferenceHosts["se.example"] = IPv4
	a.Limits.Sites["SITE_A"] = SiteLimit{MaxInBps: 1}
	b := Defaults()
	if b.JetStream.Consumer.BackOff[0] == 0 {
		t.Fatal("backoff slice is shared")
	}
	if _, ok := b.HTTP.IPPreferenceHosts["se.example"]; ok {
		t.Fatal("host map is shared")
	}
	if _, ok := b.Limits.Sites["SITE_A"]; ok {
		t.Fatal("site map is shared")
	}
}

func TestValidConfigPasses(t *testing.T) {
	cfg := validConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	high, normal, low, err := cfg.LaneSlots()
	if err != nil {
		t.Fatal(err)
	}
	if high != 1200 || normal != 600 || low != 200 {
		t.Fatalf("slots %d %d %d", high, normal, low)
	}
}

func TestLaneSlotsRemainderAndFloor(t *testing.T) {
	cfg := validConfig()
	cfg.Agent.Lanes = Lanes{High: 1, Normal: 1, Low: 1}
	cfg.Agent.MaxActive = 5
	high, normal, low, err := cfg.LaneSlots()
	if err != nil {
		t.Fatal(err)
	}
	if high != 1 || normal != 1 || low != 1 {
		t.Fatalf("slots %d %d %d", high, normal, low)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}

	cfg.Agent.MaxActive = 2
	if _, _, _, err := cfg.LaneSlots(); err == nil || !strings.Contains(err.Error(), "agent.max_active") {
		t.Fatalf("starvation: %v", err)
	}
}

func TestTransferTimeout(t *testing.T) {
	cfg := validConfig()
	const mib int64 = 1024 * 1024
	tests := []struct {
		size int64
		want time.Duration
	}{
		{0, 600 * time.Second},
		{1, 600 * time.Second},
		{mib - 1, 600 * time.Second},
		{mib, 602 * time.Second},
		{10 * mib, 620 * time.Second},
	}
	for _, tt := range tests {
		got, err := cfg.TransferTimeout(tt.size)
		if err != nil {
			t.Fatalf("size %d: %v", tt.size, err)
		}
		if got != tt.want {
			t.Fatalf("size %d: got %s want %s", tt.size, got, tt.want)
		}
	}
	cfg.Timeouts.SecPerMiB = 0
	got, err := cfg.TransferTimeout(10 * mib)
	if err != nil || got != 600*time.Second {
		t.Fatalf("flat timeout %s %v", got, err)
	}
	cfg.Timeouts.SecPerMiB = 2
	if _, err := cfg.TransferTimeout(math.MaxInt64); err == nil || !strings.Contains(err.Error(), "overflows") {
		t.Fatalf("overflow: %v", err)
	}
	if _, err := cfg.TransferTimeout(-1); err == nil {
		t.Fatal("negative size accepted")
	}
	cfg.Timeouts.SecPerMiB = -1
	if _, err := cfg.TransferTimeout(mib); err == nil || !strings.Contains(err.Error(), "timeouts.sec_per_mib") {
		t.Fatalf("negative rate: %v", err)
	}
}

func TestNilConfig(t *testing.T) {
	var cfg *Config
	if err := cfg.Validate(); err == nil {
		t.Fatal("nil Validate")
	}
	if _, _, _, err := cfg.LaneSlots(); err == nil {
		t.Fatal("nil LaneSlots")
	}
	if _, err := cfg.TransferTimeout(0); err == nil {
		t.Fatal("nil TransferTimeout")
	}
	if err := (&Config{}).Validate(); err == nil {
		t.Fatal("zero config")
	}
}

func TestCloneDoesNotShareBacking(t *testing.T) {
	orig := validConfig()
	orig.HTTP.IPPreferenceHosts = map[string]string{"se.example": IPv4}
	orig.Limits.Sites = map[string]SiteLimit{"SITE_A": {MaxInBps: 9}}
	cloned := orig.Clone()
	cloned.NATS.Servers[0] = "nats://other:4222"
	cloned.JetStream.Consumer.BackOff[0] = 0
	cloned.HTTP.IPPreferenceHosts["se.example"] = IPv6
	cloned.Limits.Sites["SITE_A"] = SiteLimit{MaxInBps: 1}
	if orig.NATS.Servers[0] != "nats://127.0.0.1:4222" {
		t.Fatalf("servers shared: %v", orig.NATS.Servers)
	}
	if orig.JetStream.Consumer.BackOff[0] == 0 {
		t.Fatal("backoff shared")
	}
	if orig.HTTP.IPPreferenceHosts["se.example"] != IPv4 {
		t.Fatal("host map shared")
	}
	if orig.Limits.Sites["SITE_A"].MaxInBps != 9 {
		t.Fatal("site map shared")
	}
}

func TestLogValueRedactsSecrets(t *testing.T) {
	cfg := validConfig()
	cfg.NATS.User = "rta"
	cfg.NATS.Password = "s3cret-pass"
	cfg.NATS.Token = "s3cret-token"
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("cfg", "config", cfg)
	logger.Info("n", "nats", cfg.NATS)
	got := buf.String()
	if strings.Contains(got, "s3cret-pass") || strings.Contains(got, "s3cret-token") {
		t.Fatalf("secret leaked: %s", got)
	}
	if !strings.Contains(got, "redacted") || !strings.Contains(got, "rta") {
		t.Fatalf("log %s", got)
	}
}

func validConfig() Config {
	cfg := Defaults()
	cfg.NATS.Servers = []string{"nats://127.0.0.1:4222"}
	return cfg
}
