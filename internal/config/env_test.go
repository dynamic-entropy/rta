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
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestEnvCoversEveryField(t *testing.T) {
	fields := yamlFields(reflect.TypeFor[Config]())
	seen := map[string]string{}
	for _, field := range fields {
		env := "RTA_" + strings.ToUpper(strings.ReplaceAll(field.path, ".", "_"))
		if _, ok := envSetters[env]; !ok {
			t.Errorf("no env override for %s (%s)", field.path, env)
		}
		if prev, ok := seen[env]; ok {
			t.Errorf("env %s used by %s and %s", env, prev, field.path)
		}
		seen[env] = field.path
	}
	for env := range envSetters {
		if _, ok := seen[env]; !ok {
			t.Errorf("env %s does not match a YAML field", env)
		}
	}
	if len(fields) != len(envSetters) {
		t.Fatalf("fields %d setters %d", len(fields), len(envSetters))
	}
}

func TestEachEnvOverridesItsField(t *testing.T) {
	for _, field := range yamlFields(reflect.TypeFor[Config]()) {
		env := "RTA_" + strings.ToUpper(strings.ReplaceAll(field.path, ".", "_"))
		raw, want := envSample(field.path, field.typ)
		t.Run(env, func(t *testing.T) {
			cfg := Defaults()
			if err := applyEnv(&cfg, []string{env + "=" + raw}); err != nil {
				t.Fatal(err)
			}
			got := valueAt(&cfg, field.path)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %#v want %#v", got, want)
			}
		})
	}
}

func TestEnvCanClearBools(t *testing.T) {
	for _, field := range yamlFields(reflect.TypeFor[Config]()) {
		if field.typ.Kind() != reflect.Bool {
			continue
		}
		env := "RTA_" + strings.ToUpper(strings.ReplaceAll(field.path, ".", "_"))
		t.Run(env, func(t *testing.T) {
			cfg := Defaults()
			target := reflect.ValueOf(&cfg).Elem()
			for part := range strings.SplitSeq(field.path, ".") {
				target = fieldByYAML(target, part)
			}
			target.SetBool(true)
			if err := applyEnv(&cfg, []string{env + "=false"}); err != nil {
				t.Fatal(err)
			}
			if target.Bool() {
				t.Fatal("still true")
			}
		})
	}
}

func TestEnvPrecedenceAndParseErrors(t *testing.T) {
	body := []byte("nats:\n  servers: [nats://file:4222]\nagent:\n  max_active: 50\nmetrics:\n  enabled: true\n")
	cfg, err := Parse(body, []string{"RTA_AGENT_MAX_ACTIVE=80", "RTA_METRICS_ENABLED=false", "PATH=/bin", "RTA_CONFIG=/ignored"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agent.MaxActive != 80 || bool(cfg.Metrics.Enabled) || cfg.NATS.Servers[0] != "nats://file:4222" {
		t.Fatalf("%+v", cfg)
	}

	cfg, err = Parse(body, []string{"RTA_AGENT_MAX_ACTIVE=10", "RTA_AGENT_MAX_ACTIVE=40"})
	if err != nil || cfg.Agent.MaxActive != 40 {
		t.Fatalf("%v %v", cfg, err)
	}

	cfg, err = Parse(body, []string{"RTA_NOPE=1", "RTA_AGENT_MAX_ACTIVE=abc"})
	if err == nil || cfg != nil {
		t.Fatal("expected failure")
	}
	if !strings.Contains(err.Error(), "RTA_NOPE: unknown setting") || !strings.Contains(err.Error(), "RTA_AGENT_MAX_ACTIVE: must be an integer") {
		t.Fatal(err)
	}

	if _, err := Parse(body, []string{"RTA_AGENT_MAX_ACTIVE=020"}); err == nil || !strings.Contains(err.Error(), "leading zero") {
		t.Fatal(err)
	}
	for _, v := range []string{"yes", "1", "0", "t", "f"} {
		if _, err := Parse(body, []string{"RTA_METRICS_ENABLED=" + v}); err == nil || !strings.Contains(err.Error(), "RTA_METRICS_ENABLED: must be true or false") {
			t.Fatalf("%s: %v", v, err)
		}
	}
	if _, err := Parse(body, []string{"RTA_NATS_SERVERS=nats://a:4222,,nats://b:4222"}); err == nil || !strings.Contains(err.Error(), "empty list entry") {
		t.Fatal(err)
	}
	if _, err := Parse(body, []string{"RTA_HTTP_IP_PREFERENCE_HOSTS=se.example=v4,se.example=v6"}); err == nil || !strings.Contains(err.Error(), "duplicate host") {
		t.Fatal(err)
	}

	cfg, err = Parse(nil, []string{"RTA_NATS_SERVERS=nats://127.0.0.1:4222"})
	if err != nil || cfg.Agent.MaxActive != 2000 {
		t.Fatalf("%v %v", cfg, err)
	}
	cfg, err = Parse(body, []string{"RTA_NATS_PASSWORD= secret ", "RTA_NATS_USER= rta "})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NATS.Password != " secret " || cfg.NATS.User != "rta" {
		t.Fatalf("user %q password %q", cfg.NATS.User, cfg.NATS.Password)
	}
}

func TestEmptySensitiveEnvRejected(t *testing.T) {
	body := []byte("nats:\n  servers: [tls://127.0.0.1:4222]\n  user: rta\n  password: from-file\n  token: from-file-token\n  creds_file: /tmp/rta.creds\n  tls:\n    enabled: true\n    ca_file: /tmp/ca.pem\n    cert_file: /tmp/cert.pem\n    key_file: /tmp/key.pem\nhttp:\n  ip_preference_hosts:\n    se.example: v4\n")
	// The file itself is invalid (several auth methods). Each empty
	// variable must still be reported, and must not be the only signal
	// that the file value disappeared.
	for _, key := range []string{
		"RTA_NATS_PASSWORD",
		"RTA_NATS_TOKEN",
		"RTA_NATS_CREDS_FILE",
		"RTA_NATS_TLS_CA_FILE",
		"RTA_NATS_TLS_CERT_FILE",
		"RTA_NATS_TLS_KEY_FILE",
		"RTA_HTTP_IP_PREFERENCE_HOSTS",
	} {
		t.Run(key, func(t *testing.T) {
			cfg, err := Parse(body, []string{key + "="})
			if cfg != nil || err == nil || !strings.Contains(err.Error(), key+": must not be empty; unset the variable to keep the file value") {
				t.Fatalf("%v", err)
			}
		})
	}
	// A chart-rendered empty password must not turn a valid file into
	// an anonymous client that config check accepts.
	valid := []byte("nats:\n  servers: [nats://127.0.0.1:4222]\n  user: rta\n  password: from-file\n")
	cfg, err := Parse(valid, []string{"RTA_NATS_PASSWORD="})
	if err == nil || cfg != nil {
		t.Fatal("empty password accepted")
	}
}

func TestEnvReplacesYAMLHostMap(t *testing.T) {
	body := []byte("nats:\n  servers: [nats://127.0.0.1:4222]\nhttp:\n  ip_preference_hosts:\n    \" se.example \": v4\n    se.example: v6\n")
	cfg, err := Parse(body, []string{"RTA_HTTP_IP_PREFERENCE_HOSTS=other.example:443=v4"})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.HTTP.IPPreferenceHosts) != 1 || cfg.HTTP.IPPreferenceHosts["other.example:443"] != IPv4 {
		t.Fatalf("%v", cfg.HTTP.IPPreferenceHosts)
	}
}

func yamlFields(t reflect.Type) []yamlField {
	var out []yamlField
	var walk func(reflect.Type, string)
	walk = func(t reflect.Type, prefix string) {
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		for f := range t.Fields() {
			tag, _, _ := strings.Cut(f.Tag.Get("yaml"), ",")
			if tag == "" || tag == "-" {
				panic("missing yaml tag on " + f.Name)
			}
			path := tag
			if prefix != "" {
				path = prefix + "." + tag
			}
			ft := f.Type
			if ft.Kind() == reflect.Struct && ft != reflect.TypeFor[Duration]() {
				walk(ft, path)
				continue
			}
			out = append(out, yamlField{path: path, typ: ft})
		}
	}
	walk(t, "")
	return out
}

type yamlField struct {
	path string
	typ  reflect.Type
}

func envSample(path string, typ reflect.Type) (string, any) {
	switch path {
	case "nats.servers":
		return "nats://h:4222", []string{"nats://h:4222"}
	case "jetstream.consumer.backoff":
		return "45s,90s", []Duration{Duration(45 * time.Second), Duration(90 * time.Second)}
	case "http.ip_preference_hosts":
		return "se.example=v6", map[string]string{"se.example": IPv6}
	case "limits.sites":
		return `{"SITE_A":{"max_in_bps":1000,"max_out_bps":2000,"max_total_bps":3000}}`, map[string]SiteLimit{
			"SITE_A": {MaxInBps: 1000, MaxOutBps: 2000, MaxTotalBps: 3000},
		}
	case "http.ip_preference":
		return IPv6, IPv6
	case "metrics.listen":
		return "10.1.2.3:9464", "10.1.2.3:9464"
	case "http.ca_path":
		return "/var/lib/rta/certs", "/var/lib/rta/certs"
	}
	if typ == reflect.TypeFor[Duration]() {
		return "45s", Duration(45 * time.Second)
	}
	switch typ.Kind() {
	case reflect.Bool:
		return "true", Bool(true)
	case reflect.Int:
		return "4", 4
	case reflect.Int64:
		return "4", int64(4)
	case reflect.String:
		return "override", "override"
	default:
		panic(path + " " + typ.String())
	}
}

func valueAt(cfg *Config, path string) any {
	v := reflect.ValueOf(cfg).Elem()
	for part := range strings.SplitSeq(path, ".") {
		v = fieldByYAML(v, part)
	}
	return v.Interface()
}

func fieldByYAML(v reflect.Value, name string) reflect.Value {
	for f := range v.Type().Fields() {
		tag, _, _ := strings.Cut(f.Tag.Get("yaml"), ",")
		if tag == name {
			return v.FieldByIndex(f.Index)
		}
	}
	panic("no yaml field " + name)
}
