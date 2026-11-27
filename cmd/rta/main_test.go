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
	if !strings.Contains(stderr.String(), "rta config check") {
		t.Fatalf("stderr %q", stderr.String())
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

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rta.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
