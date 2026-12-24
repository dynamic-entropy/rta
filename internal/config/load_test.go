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
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestParsePartialKeepsDefaults(t *testing.T) {
	cfg, err := Parse([]byte("nats:\n  servers:\n    - nats://127.0.0.1:4222\nagent:\n  max_active: 50\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.MaxActive != 50 || cfg.Agent.FetchBatch != 256 || cfg.Timeouts.SecPerMiB != 2 {
		t.Fatalf("%+v", cfg.Agent)
	}
	if cfg.Metrics.Listen != "127.0.0.1:9464" || bool(cfg.Metrics.Enabled) {
		t.Fatalf("metrics %+v", cfg.Metrics)
	}
}

func TestParseSiteThroughputLimits(t *testing.T) {
	body := "nats:\n  servers: [nats://127.0.0.1:4222]\nlimits:\n  max_in_bps: 1000\n  max_out_bps: 2000\n  max_total_bps: 3000\n  sites:\n    \"*\":\n      max_in_bps: 4000\n    SITE_A:\n      max_out_bps: 5000\n"
	cfg, err := Parse([]byte(body), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Limits.MaxInBps != 1000 || cfg.Limits.MaxOutBps != 2000 || cfg.Limits.MaxTotalBps != 3000 {
		t.Fatalf("defaults %+v", cfg.Limits)
	}
	star := cfg.Limits.Site("OTHER")
	if star.MaxInBps != 4000 || star.MaxOutBps != 0 || star.MaxTotalBps != 0 {
		t.Fatalf("wildcard %+v", star)
	}
	site := cfg.Limits.Site("SITE_A")
	if site.MaxInBps != 0 || site.MaxOutBps != 5000 || site.MaxTotalBps != 0 {
		t.Fatalf("override %+v", site)
	}
	if !cfg.Limits.RateLimited() || !cfg.Limits.Shared() {
		t.Fatal("expected shared throughput caps")
	}
}

func TestParseExplicitZero(t *testing.T) {
	cfg, err := Parse([]byte("nats:\n  servers: [nats://127.0.0.1:4222]\ntimeouts:\n  sec_per_mib: 0\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Timeouts.SecPerMiB != 0 || cfg.Timeouts.Base != Duration(600*time.Second) {
		t.Fatalf("%+v", cfg.Timeouts)
	}
}

func TestParseIntegerSecondsAndDays(t *testing.T) {
	body := "nats:\n  servers: [nats://127.0.0.1:4222]\ntimeouts:\n  marker_idle: 30\njetstream:\n  jobs:\n    max_age: 2d\n  cancel_margin: 1d\n  cancel_ttl: 3d\n"
	cfg, err := Parse([]byte(body), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Timeouts.MarkerIdle != Duration(30*time.Second) {
		t.Fatalf("marker %s", cfg.Timeouts.MarkerIdle)
	}
	if cfg.JetStream.Jobs.MaxAge != Duration(48*time.Hour) || cfg.JetStream.CancelTTL != Duration(72*time.Hour) {
		t.Fatalf("age %s cancel %s", cfg.JetStream.Jobs.MaxAge, cfg.JetStream.CancelTTL)
	}
}

func TestParseTrimsUserButNotPassword(t *testing.T) {
	body := "nats:\n  servers: [nats://127.0.0.1:4222]\n  user: \" rta \"\n  password: \" secret \"\n"
	cfg, err := Parse([]byte(body), nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NATS.User != "rta" || cfg.NATS.Password != " secret " {
		t.Fatalf("user %q password %q", cfg.NATS.User, cfg.NATS.Password)
	}
}

func TestParseRejects(t *testing.T) {
	const servers = "nats:\n  servers: [nats://127.0.0.1:4222]\n"
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "unknown field", in: servers + "agent:\n  max_activ: 1\n", want: "max_activ"},
		{name: "duplicate key", in: "nats:\n  user: a\n  user: b\n", want: "duplicate key"},
		{name: "multiple documents", in: servers + "---\nagent:\n  max_active: 10\n", want: "multiple documents"},
		{name: "alias", in: "n: &a [nats://127.0.0.1:4222]\nnats:\n  servers: *a\n", want: "aliases are not allowed"},
		{name: "merge", in: "d: &d\n  max_active: 20\nagent:\n  <<: *d\n", want: "merge keys are not allowed"},
		{name: "null", in: servers + "agent:\n  max_active: null\n", want: "must not be null"},
		{name: "float", in: servers + "timeouts:\n  sec_per_mib: 1.5\n", want: "floating-point"},
		{name: "leading zero", in: servers + "agent:\n  max_active: 020\n", want: "leading zero"},
		{name: "tab", in: "nats:\n\tservers: [nats://127.0.0.1:4222]\n", want: "parse config"},
		{name: "root list", in: "- nats://127.0.0.1:4222\n", want: "must be a mapping"},
		{name: "too big", in: string(bytes.Repeat([]byte("a"), maxConfigBytes+1)), want: "larger than"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Parse([]byte(tt.in), nil)
			if err == nil || cfg != nil {
				t.Fatalf("cfg %#v err %v", cfg, err)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error %q, want %q", err.Error(), tt.want)
			}
		})
	}
}

func TestParseBOMAndCRLF(t *testing.T) {
	body := []byte("\xef\xbb\xbfnats:\r\n  servers:\r\n    - nats://127.0.0.1:4222\r\n")
	cfg, err := Parse(body, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.NATS.Servers) != 1 {
		t.Fatalf("%v", cfg.NATS.Servers)
	}
}

func TestParseReportsEnvAndValidationTogether(t *testing.T) {
	body := []byte("nats:\n  servers: [nats://127.0.0.1:4222]\nagent:\n  max_active: 0\n")
	_, err := Parse(body, []string{"RTA_NOPE=1"})
	if err == nil || !strings.Contains(err.Error(), "RTA_NOPE: unknown setting") || !strings.Contains(err.Error(), "agent.max_active") {
		t.Fatal(err)
	}
}

func TestParseCollidingHostKeys(t *testing.T) {
	body := []byte("nats:\n  servers: [nats://127.0.0.1:4222]\nhttp:\n  ip_preference_hosts:\n    \" se.example \": v4\n    se.example: v6\n")
	_, err := Parse(body, nil)
	if err == nil || !strings.Contains(err.Error(), "duplicate host") {
		t.Fatal(err)
	}
}

func TestParseBadDurationsKeepOtherErrors(t *testing.T) {
	body := []byte("" +
		"nats:\n  servers: [nats://127.0.0.1:4222]\n" +
		"agent:\n  heartbeat_interval: nope\n  drain_timeout: also-bad\n  max_activ: 1\n")
	cfg, err := Parse(body, nil)
	if cfg != nil || err == nil {
		t.Fatalf("cfg %#v err %v", cfg, err)
	}
	got := err.Error()
	for _, want := range []string{
		"agent.heartbeat_interval: must be a duration such as 300s, 10m, or 7d",
		"agent.drain_timeout: must be a duration such as 300s, 10m, or 7d",
		"agent.max_activ: unknown field",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("error %q, missing %q", got, want)
		}
	}
}

func TestParseKeepsNumericPasswordText(t *testing.T) {
	for _, password := range []string{"0123", "1.5"} {
		body := "nats:\n  servers: [nats://127.0.0.1:4222]\n  user: rta\n  password: " + password + "\n"
		cfg, err := Parse([]byte(body), nil)
		if err != nil {
			t.Fatalf("%s: %v", password, err)
		}
		if cfg.NATS.Password != password {
			t.Fatalf("password %q, want %q", cfg.NATS.Password, password)
		}
	}
}

func TestParseBoolSpelling(t *testing.T) {
	const servers = "nats:\n  servers: [nats://127.0.0.1:4222]\nmetrics:\n  enabled: "
	for _, word := range []string{"yes", "off", "True", "1"} {
		_, err := Parse([]byte(servers+word+"\n"), nil)
		if err == nil || !strings.Contains(err.Error(), "metrics.enabled: must be true or false") {
			t.Fatalf("%s: %v", word, err)
		}
	}
	cfg, err := Parse([]byte(servers+"true\n"), nil)
	if err != nil || !cfg.Metrics.Enabled {
		t.Fatal(err)
	}
	for _, word := range []string{`"true"`, `'true'`, `"false"`, `'false'`} {
		loaded, err := Parse([]byte(servers+word+"\n"), nil)
		if err != nil {
			t.Fatalf("%s: %v", word, err)
		}
		want := word == `"true"` || word == `'true'`
		if bool(loaded.Metrics.Enabled) != want {
			t.Fatalf("%s: enabled %v", word, loaded.Metrics.Enabled)
		}
	}
}

func TestParseStoresCanonicalServer(t *testing.T) {
	cfg, err := Parse([]byte("nats:\n  servers: [\"NATS://Host:4222/\"]\n"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.NATS.Servers) != 1 || cfg.NATS.Servers[0] != "nats://host:4222" {
		t.Fatalf("%v", cfg.NATS.Servers)
	}
}

func TestParseCommentOnlyNeedsServers(t *testing.T) {
	_, err := Parse([]byte("# just a comment\n"), nil)
	if err == nil || !strings.Contains(err.Error(), "nats.servers") {
		t.Fatal(err)
	}
}

func TestLoadFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rta.yaml")
	if err := os.WriteFile(path, []byte("nats:\n  servers: [nats://127.0.0.1:4222]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFile(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.MaxActive != 2000 {
		t.Fatalf("%d", cfg.Agent.MaxActive)
	}
	t.Chdir(dir)
	rel, err := LoadFile("rta.yaml", nil)
	if err != nil || rel.NATS.Servers[0] != "nats://127.0.0.1:4222" {
		t.Fatal(err)
	}
	if _, err := LoadFile(filepath.Join(dir, "missing.yaml"), nil); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatal(err)
	}
	if _, err := LoadFile(dir, nil); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatal(err)
	}
	big := filepath.Join(dir, "big.yaml")
	if err := os.WriteFile(big, bytes.Repeat([]byte("a"), maxConfigBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(big, nil); err == nil || !strings.Contains(err.Error(), "larger than") {
		t.Fatal(err)
	}
}

func TestExampleConfig(t *testing.T) {
	cfg, err := LoadFile(examplePath(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := Defaults()
	want.NATS.Servers = []string{
		"nats://127.0.0.1:4222",
		"nats://127.0.0.1:4223",
		"nats://127.0.0.1:4224",
	}
	want.NATS.User = "rta"
	want.NATS.Password = "dev-rta-pass"
	if !reflect.DeepEqual(cfg, &want) {
		t.Fatalf("example differs\n got %#v\nwant %#v", cfg, &want)
	}
}

func TestExampleDocumentsEnv(t *testing.T) {
	body, err := os.ReadFile(examplePath(t))
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	if !strings.Contains(text, "RTA_CONFIG") {
		t.Fatal("example does not mention RTA_CONFIG")
	}
	for key := range envSetters {
		if !strings.Contains(text, key) {
			t.Errorf("example does not mention %s", key)
		}
	}
}

func examplePath(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Join(filepath.Dir(file), "..", "..", "deploy", "rta.example.yaml")
}
