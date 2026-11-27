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

package msg

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

func TestTransferJobExampleRoundTrip(t *testing.T) {
	t.Parallel()
	data := example(t, "transfer_job.json")
	job, encoded := stableRoundTrip(t, data, ParseTransferJob)

	if job.Version != Version || job.Lane != LaneNormal || job.Attempt != 2 {
		t.Fatalf("identity %+v", job)
	}
	if job.TransferID != "8c1e4f2a-6b7c-4d8e-9f01-23456789abcd" {
		t.Fatalf("transfer_id %s", job.TransferID)
	}
	if job.RequestID != "b4d2e8f0a1c2436590ab12cd34ef5678" || job.VO != "atlas" {
		t.Fatalf("request %s vo %s", job.RequestID, job.VO)
	}
	if job.Activity != "Production Input" || job.Priority != 3 {
		t.Fatalf("activity %q priority %d", job.Activity, job.Priority)
	}
	created := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	expires := time.Date(2026, 11, 27, 21, 0, 0, 0, time.UTC)
	if !job.CreatedAt.Equal(created) || !job.ExpiresAt.Equal(expires) {
		t.Fatalf("times %s %s", job.CreatedAt, job.ExpiresAt)
	}
	if len(job.Sources) != 1 {
		t.Fatalf("sources %d", len(job.Sources))
	}
	src := job.Sources[0]
	if src.URL != "davs://se1.example:443/atlas/mc23/EVNT.123._000001.pool.root.1" {
		t.Fatalf("source url %s", src.URL)
	}
	if src.RSE != "SITE_A_DATADISK" || src.RSEID != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("source rse %s %s", src.RSE, src.RSEID)
	}
	if src.Token == "" || job.Destination.Token == "" {
		t.Fatal("token was dropped")
	}
	if job.Destination.RSE != "SITE_B_DATADISK" || job.Destination.RSEID != "22222222-2222-4222-8222-222222222222" {
		t.Fatalf("dest rse %s %s", job.Destination.RSE, job.Destination.RSEID)
	}
	if job.File.Scope != "mc23" || job.File.Name != "EVNT.123._000001.pool.root.1" || job.File.Size != 1234567890 {
		t.Fatalf("file %+v", job.File)
	}
	if job.File.Checksums["adler32"] != "0a1b2c3d" {
		t.Fatalf("checksums %v", job.File.Checksums)
	}
	opt := job.Options
	if opt.ChecksumMode != ChecksumBoth || opt.ChecksumAlgo != "adler32" || !opt.Overwrite {
		t.Fatalf("checksum options %+v", opt)
	}
	if opt.StrictCopy || !opt.CreateParent || !opt.CleanupOnFailure || opt.FallbackPush {
		t.Fatalf("flags %+v", opt)
	}
	if opt.CopyMode != CopyPull || opt.Streams != 1 || opt.TimeoutSeconds != 0 || opt.SciTag != 2753 {
		t.Fatalf("copy options %+v", opt)
	}
	if opt.IPPreference != PreferAny {
		t.Fatalf("ip %s", opt.IPPreference)
	}
	if !bytes.Equal(bytes.TrimSpace(job.Metadata), []byte("{}")) {
		t.Fatalf("metadata %s", job.Metadata)
	}
	for _, fragment := range []string{
		`"strict_copy":false`,
		`"fallback_push":false`,
		`"timeout_s":0`,
		`"scitag":2753`,
		`"overwrite":true`,
	} {
		if !bytes.Contains(encoded, []byte(fragment)) {
			t.Fatalf("encoded job missing %s: %s", fragment, encoded)
		}
	}

	var viaUnmarshal TransferJob
	if err := json.Unmarshal(data, &viaUnmarshal); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mustMarshal(t, &viaUnmarshal), encoded) {
		t.Fatal("Unmarshal and Parse diverged")
	}
}

func TestTransferJobIgnoresUnknownFields(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_job.json"), func(obj map[string]any) {
		obj["optimizer"] = map[string]any{"window": 1}
		jobSource(obj)["macaroon"] = "drop-me"
	})
	job, err := ParseTransferJob(data)
	if err != nil {
		t.Fatal(err)
	}
	encoded := mustMarshal(t, job)
	if bytes.Contains(encoded, []byte("optimizer")) || bytes.Contains(encoded, []byte("macaroon")) {
		t.Fatalf("unknown field leaked: %s", encoded)
	}
}

func TestNewTransferJobDefaultsAndIsolation(t *testing.T) {
	t.Parallel()
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	job.Version = 0
	job.Options.CopyMode = ""
	job.Options.Streams = 0
	job.Options.IPPreference = ""
	out, err := NewTransferJob(job)
	if err != nil {
		t.Fatal(err)
	}
	if job.Version != 0 || job.Options.CopyMode != "" || job.Options.Streams != 0 || job.Options.IPPreference != "" {
		t.Fatal("constructor modified the caller")
	}
	if out.Version != Version || out.Options.CopyMode != CopyPull || out.Options.Streams != 1 || out.Options.IPPreference != PreferAny {
		t.Fatalf("defaults %+v", out.Options)
	}
	out.Sources[0].RSE = "CHANGED"
	out.File.Checksums["md5"] = "abcd"
	out.Metadata = append(out.Metadata, ' ')
	if job.Sources[0].RSE == "CHANGED" {
		t.Fatal("source slice is aliased")
	}
	if _, ok := job.File.Checksums["md5"]; ok {
		t.Fatal("checksum map is aliased")
	}
	if bytes.Contains(job.Metadata, []byte(" ")) {
		t.Fatal("metadata is aliased")
	}
}

func TestNewTransferJobRejectsNil(t *testing.T) {
	t.Parallel()
	_, err := NewTransferJob(nil)
	requireValidation(t, err, "transfer_job")
}

func TestTransferJobAcceptsEdgeCases(t *testing.T) {
	t.Parallel()
	base := example(t, "transfer_job.json")
	cases := []struct {
		name   string
		mutate func(map[string]any)
		check  func(*testing.T, *TransferJob)
	}{
		{
			name: "checksum mode none",
			mutate: func(obj map[string]any) {
				jobOptions(obj)["checksum_mode"] = "none"
			},
		},
		{
			name: "checksum modes source and target",
			mutate: func(obj map[string]any) {
				jobOptions(obj)["checksum_mode"] = "source"
			},
		},
		{
			name: "ipv6 url and query",
			mutate: func(obj map[string]any) {
				jobSource(obj)["url"] = "https://[2001:db8::1]:8443/path?a=1&b=2"
			},
			check: func(t *testing.T, job *TransferJob) {
				t.Helper()
				if job.Sources[0].URL != "https://[2001:db8::1]:8443/path?a=1&b=2" {
					t.Fatalf("url %s", job.Sources[0].URL)
				}
				again, err := ParseTransferJob(mustMarshal(t, job))
				if err != nil {
					t.Fatal(err)
				}
				if again.Sources[0].URL != job.Sources[0].URL {
					t.Fatalf("url changed %s", again.Sources[0].URL)
				}
			},
		},
		{
			name: "second source kept in order",
			mutate: func(obj map[string]any) {
				first := jobSource(obj)
				second := map[string]any{ //nolint:gosec // G101: fixture token, not a secret
					"url":    "https://se3.example/atlas/other",
					"rse":    "SITE_C_DATADISK",
					"rse_id": "33333333-3333-4333-8333-333333333333",
					"token":  "opaque-token",
				}
				obj["sources"] = []any{first, second}
			},
			check: func(t *testing.T, job *TransferJob) {
				t.Helper()
				if len(job.Sources) != 2 || job.Sources[1].RSE != "SITE_C_DATADISK" {
					t.Fatalf("sources %+v", job.Sources)
				}
			},
		},
		{
			name: "zero size and priority",
			mutate: func(obj map[string]any) {
				obj["priority"] = 0
				obj["file"].(map[string]any)["size"] = 0
			},
		},
		{
			name: "checksum mode none with empty map",
			mutate: func(obj map[string]any) {
				jobOptions(obj)["checksum_mode"] = "none"
				obj["file"].(map[string]any)["checksums"] = map[string]any{}
			},
		},
		{
			name: "large file size",
			mutate: func(obj map[string]any) {
				obj["file"].(map[string]any)["size"] = float64(1<<53) + 3
			},
			check: func(t *testing.T, job *TransferJob) {
				t.Helper()
				// 2^53+3 is not an exact float64, so build it on the struct.
				job.File.Size = (1 << 53) + 3
				again, err := ParseTransferJob(mustMarshal(t, job))
				if err != nil {
					t.Fatal(err)
				}
				if again.File.Size != (1<<53)+3 {
					t.Fatalf("size %d", again.File.Size)
				}
			},
		},
		{
			name: "expires with a numeric offset",
			mutate: func(obj map[string]any) {
				obj["expires_at"] = "2026-11-27T08:30:00-01:00"
			},
			check: func(t *testing.T, job *TransferJob) {
				t.Helper()
				want := time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC)
				if !job.ExpiresAt.Equal(want) {
					t.Fatalf("expires %s", job.ExpiresAt)
				}
			},
		},
		{
			name: "verbatim metadata",
			mutate: func(obj map[string]any) {
				obj["metadata"] = map[string]any{
					"issuer":        "rucio",
					"multi_sources": false,
					"n":             1,
					"tags":          []any{"a", "b"},
					"q":             "a&b",
				}
			},
			check: func(t *testing.T, job *TransferJob) {
				t.Helper()
				assertMetadataValue(t, job.Metadata, "a&b")
				// encoding/json escapes &, <, and >. The value is preserved, and a
				// payload without those characters is echoed byte for byte.
				job.Metadata = json.RawMessage(`{"n":1,"ok":true,"tags":["a","b"]}`)
				again, err := ParseTransferJob(mustMarshal(t, job))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(again.Metadata, job.Metadata) {
					t.Fatalf("metadata not verbatim: %s", again.Metadata)
				}
			},
		},
		{
			name: "push fallback and strict copy",
			mutate: func(obj map[string]any) {
				opt := jobOptions(obj)
				opt["copy_mode"] = "push"
				opt["fallback_push"] = true
				opt["strict_copy"] = true
				opt["ip_preference"] = "v6"
				opt["streams"] = 4
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			job, err := ParseTransferJob(mutate(t, base, tc.mutate))
			if err != nil {
				t.Fatal(err)
			}
			if tc.check != nil {
				tc.check(t, job)
			}
		})
	}
}

func TestTransferJobRejectsInvalid(t *testing.T) {
	t.Parallel()
	base := example(t, "transfer_job.json")
	cases := []struct {
		name   string
		raw    string
		mutate func(map[string]any)
		field  string
	}{
		{name: "missing transfer id", mutate: func(obj map[string]any) { delete(obj, "transfer_id") }, field: "transfer_id"},
		{name: "empty transfer id", mutate: func(obj map[string]any) { obj["transfer_id"] = "" }, field: "transfer_id"},
		{name: "blank transfer id", mutate: func(obj map[string]any) { obj["transfer_id"] = "  " }, field: "transfer_id"},
		{name: "bad lane", mutate: func(obj map[string]any) { obj["lane"] = "urgent" }, field: "lane"},
		{name: "lane case", mutate: func(obj map[string]any) { obj["lane"] = "HIGH" }, field: "lane"},
		{name: "empty lane", mutate: func(obj map[string]any) { obj["lane"] = "" }, field: "lane"},
		{name: "http url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "http://se1.example/atlas/file" }, field: "sources[0].url"},
		{name: "dav url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "dav://se1.example/atlas/file" }, field: "sources[0].url"},
		{name: "ftp url", mutate: func(obj map[string]any) { jobDestination(obj)["url"] = "ftp://se1.example/atlas/file" }, field: "destination.url"},
		{name: "root url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "root://se1.example/atlas/file" }, field: "sources[0].url"},
		{name: "gsiftp url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "gsiftp://se1.example/atlas/file" }, field: "sources[0].url"},
		{name: "s3 url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "s3://bucket/atlas/file" }, field: "sources[0].url"},
		{name: "uppercase scheme", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "HTTPS://se1.example/atlas/file" }, field: "sources[0].url"},
		{name: "relative url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "/atlas/file" }, field: "sources[0].url"},
		{name: "missing host", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "https:///atlas/file" }, field: "sources[0].url"},
		{name: "userinfo", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "https://user:pass@se1.example/atlas/file" }, field: "sources[0].url"},
		{name: "port zero", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "https://se1.example:0/atlas/file" }, field: "sources[0].url"},
		{name: "port too high", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "davs://se1.example:65536/atlas/file" }, field: "sources[0].url"},
		{name: "space in url", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "https://se1.example/atlas/my file" }, field: "sources[0].url"},
		{name: "unknown checksum mode", mutate: func(obj map[string]any) { jobOptions(obj)["checksum_mode"] = "sometimes" }, field: "options.checksum_mode"},
		{name: "checksum mode is an algorithm", mutate: func(obj map[string]any) { jobOptions(obj)["checksum_mode"] = "adler32" }, field: "options.checksum_mode"},
		{name: "empty checksum mode", mutate: func(obj map[string]any) { jobOptions(obj)["checksum_mode"] = "" }, field: "options.checksum_mode"},
		{name: "missing v", mutate: func(obj map[string]any) { delete(obj, "v") }, field: "v"},
		{name: "v zero", mutate: func(obj map[string]any) { obj["v"] = 0 }, field: "v"},
		{name: "v two", mutate: func(obj map[string]any) { obj["v"] = 2 }, field: "v"},
		{name: "negative attempt", mutate: func(obj map[string]any) { obj["attempt"] = -1 }, field: "attempt"},
		{name: "negative priority", mutate: func(obj map[string]any) { obj["priority"] = -1 }, field: "priority"},
		{name: "empty sources", mutate: func(obj map[string]any) { obj["sources"] = []any{} }, field: "sources"},
		{name: "null destination", mutate: func(obj map[string]any) { obj["destination"] = nil }, field: "destination"},
		{name: "empty token", mutate: func(obj map[string]any) { jobSource(obj)["token"] = "" }, field: "sources[0].token"},
		{name: "token with space", mutate: func(obj map[string]any) { jobSource(obj)["token"] = "eyJ hb" }, field: "sources[0].token"},
		{name: "missing rse id", mutate: func(obj map[string]any) { delete(jobSource(obj), "rse_id") }, field: "sources[0].rse_id"},
		{name: "bad copy mode", mutate: func(obj map[string]any) { jobOptions(obj)["copy_mode"] = "stream" }, field: "options.copy_mode"},
		{name: "missing copy mode", mutate: func(obj map[string]any) { delete(jobOptions(obj), "copy_mode") }, field: "options.copy_mode"},
		{name: "streams zero", mutate: func(obj map[string]any) { jobOptions(obj)["streams"] = 0 }, field: "options.streams"},
		{name: "streams negative", mutate: func(obj map[string]any) { jobOptions(obj)["streams"] = -1 }, field: "options.streams"},
		{name: "streams too high", mutate: func(obj map[string]any) { jobOptions(obj)["streams"] = 17 }, field: "options.streams"},
		{name: "negative timeout", mutate: func(obj map[string]any) { jobOptions(obj)["timeout_s"] = -1 }, field: "options.timeout_s"},
		{name: "negative scitag", mutate: func(obj map[string]any) { jobOptions(obj)["scitag"] = -1 }, field: "options.scitag"},
		{name: "bad ip preference", mutate: func(obj map[string]any) { jobOptions(obj)["ip_preference"] = "ipv4" }, field: "options.ip_preference"},
		{name: "missing overwrite", mutate: func(obj map[string]any) { delete(jobOptions(obj), "overwrite") }, field: "options.overwrite"},
		{name: "expires equal created", mutate: func(obj map[string]any) { obj["expires_at"] = obj["created_at"] }, field: "expires_at"},
		{name: "expires before created", mutate: func(obj map[string]any) { obj["expires_at"] = "2026-11-27T08:00:00Z" }, field: "expires_at"},
		{name: "metadata array", mutate: func(obj map[string]any) { obj["metadata"] = []any{} }, field: "metadata"},
		{name: "metadata null", mutate: func(obj map[string]any) { obj["metadata"] = nil }, field: "metadata"},
		{name: "metadata string", mutate: func(obj map[string]any) { obj["metadata"] = "x" }, field: "metadata"},
		{name: "negative size", mutate: func(obj map[string]any) { obj["file"].(map[string]any)["size"] = -1 }, field: "file.size"},
		{name: "empty checksums", mutate: func(obj map[string]any) { obj["file"].(map[string]any)["checksums"] = map[string]any{} }, field: "file.checksums"},
		{name: "bad checksum hex", mutate: func(obj map[string]any) {
			obj["file"].(map[string]any)["checksums"] = map[string]any{"adler32": "zz"}
		}, field: "file.checksums.adler32"},
		{name: "uppercase adler32", mutate: func(obj map[string]any) {
			obj["file"].(map[string]any)["checksums"] = map[string]any{"adler32": "0A1B2C3D"}
		}, field: "file.checksums.adler32"},
		{name: "short adler32", mutate: func(obj map[string]any) {
			obj["file"].(map[string]any)["checksums"] = map[string]any{"adler32": "a"}
		}, field: "file.checksums.adler32"},
		{name: "short md5", mutate: func(obj map[string]any) {
			obj["file"].(map[string]any)["checksums"] = map[string]any{"md5": "0A1B2C3D4E5F6789"}
			jobOptions(obj)["checksum_algo"] = "md5"
			jobOptions(obj)["checksum_mode"] = "both"
		}, field: "file.checksums.md5"},
		{name: "algo missing from checksums", mutate: func(obj map[string]any) {
			jobOptions(obj)["checksum_algo"] = "md5"
		}, field: "file.checksums.md5"},
		{name: "vo with dot", mutate: func(obj map[string]any) { obj["vo"] = "atlas.prod" }, field: "vo"},
		{name: "transfer id wildcard", mutate: func(obj map[string]any) { obj["transfer_id"] = "abc.def*" }, field: "transfer_id"},
		{name: "leading zero port", mutate: func(obj map[string]any) { jobSource(obj)["url"] = "https://se1.example:080/file" }, field: "sources[0].url"},
		{name: "bad checksum algorithm", mutate: func(obj map[string]any) {
			obj["file"].(map[string]any)["checksums"] = map[string]any{"Adler32": "0a1b"}
		}, field: "file.checksums.Adler32"},
		{name: "activity padded", mutate: func(obj map[string]any) { obj["activity"] = " Production Input" }, field: "activity"},
		{name: "second source bad url", mutate: func(obj map[string]any) {
			first := jobSource(obj)
			obj["sources"] = []any{first, map[string]any{
				"url": "http://se3.example/file", "rse": "SITE_C", "rse_id": "id", "token": "tok",
			}}
		}, field: "sources[1].url"},
		{name: "empty object", raw: `{}`, field: "v"},
		{name: "null", raw: `null`},
		{name: "array", raw: `[]`},
		{name: "empty", raw: ``},
		{name: "truncated", raw: `{`},
		{name: "trailing value", raw: `{}{}`},
		{name: "v string", mutate: func(obj map[string]any) { obj["v"] = "1" }},
		{name: "attempt fraction", mutate: func(obj map[string]any) { obj["attempt"] = 1.5 }},
		{name: "sources object", mutate: func(obj map[string]any) { obj["sources"] = map[string]any{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.raw)
			if tc.mutate != nil {
				data = mutate(t, base, tc.mutate)
			}
			_, err := ParseTransferJob(data)
			if tc.field == "" {
				requireError(t, err)
				return
			}
			requireValidation(t, err, tc.field)
		})
	}
}

func TestMarshalTransferJobRejectsInvalidValue(t *testing.T) {
	t.Parallel()
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	job.Lane = "sideways"
	if _, err := json.Marshal(job); err == nil {
		t.Fatal("marshal accepted a bad lane")
	}
}

func FuzzParseTransferJob(f *testing.F) {
	f.Add(example(f, "transfer_job.json"))
	f.Fuzz(func(t *testing.T, data []byte) {
		job, err := ParseTransferJob(data)
		if err != nil {
			return
		}
		encoded, err := json.Marshal(job)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseTransferJob(encoded); err != nil {
			t.Fatal(err)
		}
	})
}

func jobDestination(obj map[string]any) map[string]any {
	return obj["destination"].(map[string]any)
}

func TestTransferJobChecksumOrderIsStable(t *testing.T) {
	t.Parallel()
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	job.File.Checksums["md5"] = "0123456789abcdef0123456789abcdef"
	job.File.Checksums["sha256"] = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	a := mustMarshal(t, job)
	b := mustMarshal(t, job)
	if !bytes.Equal(a, b) {
		t.Fatalf("unstable\n%s\n%s", a, b)
	}
	if !slices.Contains(splitChecksumKeys(a), "adler32") {
		t.Fatalf("checksums dropped: %s", a)
	}
}

func splitChecksumKeys(encoded []byte) []string {
	var obj map[string]any
	if err := json.Unmarshal(encoded, &obj); err != nil {
		return nil
	}
	file := obj["file"].(map[string]any)
	sums := file["checksums"].(map[string]any)
	keys := make([]string, 0, len(sums))
	for key := range sums {
		keys = append(keys, key)
	}
	return keys
}
