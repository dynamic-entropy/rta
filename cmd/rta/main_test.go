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
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestVersionFlag(t *testing.T) {
	for _, arg := range []string{"--version", "-version"} {
		t.Run(arg, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run([]string{arg}, &stdout, &stderr); code != 0 {
				t.Fatalf("exit %d, stderr %q", code, stderr.String())
			}
			if got := strings.TrimSpace(stdout.String()); got != version {
				t.Fatalf("stdout %q, want version %q", got, version)
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr %q", stderr.String())
			}
		})
	}
}

func TestUsageWithoutArgs(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(nil, &stdout, &stderr); code != 2 {
		t.Fatalf("exit %d, want 2", code)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout %q", stdout.String())
	}
	if !strings.Contains(stderr.String(), "usage: rta --version") {
		t.Fatalf("stderr %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "rta run") {
		t.Fatalf("stderr %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "rta config check") {
		t.Fatalf("stderr %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "rta admin init") {
		t.Fatalf("stderr %q", stderr.String())
	}
}

func TestRunUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"run", "--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d, stderr %q", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "usage: rta run") {
		t.Fatalf("stderr %q", stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"run", "--config", filepath.Join(t.TempDir(), "missing.yaml")}, &stdout, &stderr); code != 1 || !strings.Contains(stderr.String(), "no such file") {
		t.Fatalf("missing config: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"run", "extra"}, &stdout, &stderr); code != 2 || !strings.Contains(stderr.String(), "unexpected argument") {
		t.Fatalf("extra: exit %d stderr %q", code, stderr.String())
	}
}

func TestHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--help"}, &stdout, &stderr); code != 0 {
		t.Fatalf("exit %d, stderr %q", code, stderr.String())
	}
}

func TestRejectsUnknownFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--nope"}, &stdout, &stderr); code != 2 {
		t.Fatalf("exit %d, want 2; stderr %q", code, stderr.String())
	}
}

func TestRejectsUnexpectedArgument(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"--version", "extra"}, &stdout, &stderr); code != 2 {
		t.Fatalf("exit %d, want 2", code)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout %q", stdout.String())
	}
}

func TestVersionIgnoresBrokenConfigEnv(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runWith([]string{"--version"}, &stdout, &stderr, []string{"RTA_AGENT_MAX_ACTIVE=nope"})
	if code != 0 || strings.TrimSpace(stdout.String()) != version || stderr.Len() != 0 {
		t.Fatalf("exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
}

func TestConfigCheck(t *testing.T) {
	valid := writeConfig(t, "nats:\n  servers: [nats://127.0.0.1:4222]\n")
	invalid := writeConfig(t, "nats:\n  servers: [nats://127.0.0.1:4222]\nagent:\n  max_active: 0\n")

	var stdout, stderr bytes.Buffer
	if code := runWith([]string{"config", "check", "--config", valid}, &stdout, &stderr, nil); code != 0 || stdout.String() != "config ok\n" || stderr.Len() != 0 {
		t.Fatalf("valid: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"config", "check", "--config", invalid}, &stdout, &stderr, nil); code != 1 || stdout.Len() != 0 || !strings.Contains(stderr.String(), "agent.max_active") {
		t.Fatalf("invalid: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"config", "check", "--config", invalid}, &stdout, &stderr, []string{"RTA_AGENT_MAX_ACTIVE=2000"}); code != 0 {
		t.Fatalf("env repair: exit %d stderr %q", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	environ := []string{"RTA_CONFIG=" + invalid}
	if code := runWith([]string{"config", "check", "--config", valid}, &stdout, &stderr, environ); code != 0 {
		t.Fatalf("flag wins: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"config", "check"}, &stdout, &stderr, []string{"RTA_CONFIG=" + valid}); code != 0 || stdout.String() != "config ok\n" {
		t.Fatalf("RTA_CONFIG: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"config", "check", "--config", filepath.Join(t.TempDir(), "missing.yaml")}, &stdout, &stderr, nil); code != 1 || !strings.Contains(stderr.String(), "no such file") {
		t.Fatalf("missing: exit %d stderr %q", code, stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"config"}, &stdout, &stderr, nil); code != 2 || !strings.Contains(stderr.String(), checkUsage) {
		t.Fatalf("bare config: exit %d stderr %q", code, stderr.String())
	}
	if code := runWith([]string{"config", "--help"}, &stdout, &stderr, nil); code != 0 {
		t.Fatalf("config help: exit %d", code)
	}
	if code := runWith([]string{"config", "check", "--help"}, &stdout, &stderr, nil); code != 0 {
		t.Fatalf("check help: exit %d stderr %q", code, stderr.String())
	}
	if code := runWith([]string{"config", "nope"}, &stdout, &stderr, nil); code != 2 || !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("unknown: exit %d stderr %q", code, stderr.String())
	}
	if code := runWith([]string{"config", "check", valid}, &stdout, &stderr, nil); code != 2 {
		t.Fatalf("extra arg: exit %d stderr %q", code, stderr.String())
	}
	if code := runWith([]string{"config", "check", "--config"}, &stdout, &stderr, nil); code != 2 {
		t.Fatalf("missing flag value: exit %d", code)
	}
}

func TestAdminUsage(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := runWith([]string{"admin"}, &stdout, &stderr, nil); code != 2 || !strings.Contains(stderr.String(), adminUsage) {
		t.Fatalf("bare admin: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"admin", "--help"}, &stdout, &stderr, nil); code != 0 || !strings.Contains(stderr.String(), adminUsage) {
		t.Fatalf("admin help: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"admin", "nope"}, &stdout, &stderr, nil); code != 2 || !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("unknown admin: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"admin", "init", "--help"}, &stdout, &stderr, nil); code != 0 {
		t.Fatalf("init help: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"admin", "init", "extra"}, &stdout, &stderr, nil); code != 2 {
		t.Fatalf("extra arg: exit %d stderr %q", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := runWith([]string{"admin", "init", "--vo", ""}, &stdout, &stderr, nil); code != 2 {
		t.Fatalf("empty vo: exit %d stderr %q", code, stderr.String())
	}
}

func TestAdminInit(t *testing.T) {
	if server.VERSION != "2.15.3" {
		t.Fatalf("nats-server %s, want 2.15.3", server.VERSION)
	}
	// Dev fixture password, the same published login as deploy/dev/nats.conf.
	opts := &server.Options{ //nolint:gosec // G101: dev password is not a secret
		ServerName:         "rta-cli",
		Host:               "127.0.0.1",
		Port:               -1,
		NoLog:              true,
		NoSigs:             true,
		JetStream:          true,
		JetStreamMaxMemory: 32 * 1024 * 1024,
		JetStreamMaxStore:  64 * 1024 * 1024,
		StoreDir:           t.TempDir(),
		Username:           "rta",
		Password:           "dev-rta-pass",
	}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	ns.Start()
	t.Cleanup(func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server not ready")
	}
	body := "nats:\n  servers: [" + ns.ClientURL() + "]\n  user: rta\n  password: dev-rta-pass\njetstream:\n  replicas: 1\n"
	path := writeConfig(t, body)

	var stdout, stderr bytes.Buffer
	code := runWith([]string{"admin", "init", "--config", path, "--vo", "atlas"}, &stdout, &stderr, nil)
	if code != 0 || stderr.Len() != 0 || !strings.Contains(stdout.String(), "created stream RTA_JOBS\n") || !strings.Contains(stdout.String(), "created consumer rucio-atlas\n") {
		t.Fatalf("create: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = runWith([]string{"admin", "init", "--vo", "atlas"}, &stdout, &stderr, []string{"RTA_CONFIG=" + path})
	if code != 0 || stderr.Len() != 0 || !strings.Contains(stdout.String(), "unchanged stream RTA_JOBS\n") || strings.Contains(stdout.String(), "created") {
		t.Fatalf("second: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}

	nc, err := nats.Connect(ns.ClientURL(), nats.UserInfo("rta", "dev-rta-pass"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	st, err := js.Stream(ctx, "RTA_JOBS")
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	changed := info.Config
	changed.MaxAge = 48 * time.Hour
	if _, err := js.UpdateStream(ctx, changed); err != nil {
		t.Fatal(err)
	}

	stdout.Reset()
	stderr.Reset()
	code = runWith([]string{"admin", "init", "--config", path, "--vo", "atlas"}, &stdout, &stderr, nil)
	if code != 1 || !strings.Contains(stdout.String(), "differs stream RTA_JOBS\n") || !strings.Contains(stdout.String(), "max_age: 48h -> 24h\n") || !strings.Contains(stdout.String(), "pass --apply to update\n") {
		t.Fatalf("diff: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
	info, err = st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.MaxAge != 48*time.Hour {
		t.Fatalf("diff wrote the stream: %s", info.Config.MaxAge)
	}

	stdout.Reset()
	stderr.Reset()
	code = runWith([]string{"admin", "init", "--config", path, "--apply", "--vo", "atlas"}, &stdout, &stderr, nil)
	if code != 0 || stderr.Len() != 0 || !strings.Contains(stdout.String(), "updated stream RTA_JOBS\n") {
		t.Fatalf("apply: exit %d stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
	info, err = st.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.MaxAge != 24*time.Hour {
		t.Fatalf("apply left max age %s", info.Config.MaxAge)
	}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rta.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
