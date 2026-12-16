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

package webdav_test

import (
	"strings"
	"testing"

	"go.uber.org/goleak"

	"github.com/dynamic-entropy/rta/internal/webdav"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestParseDigestAdler32ZeroPadding(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{name: "one digit", value: "adler32=a", want: "0000000a"},
		{name: "seven digits", value: "adler32=1234567", want: "01234567"},
		{name: "already eight", value: "adler32=0a1b2c3d", want: "0a1b2c3d"},
		{name: "uppercase algorithm and value", value: "ADLER32=ABC", want: "00000abc"},
		{name: "quoted", value: `adler32="00ab"`, want: "000000ab"},
		{name: "space around equals", value: "adler32 = 1", want: "00000001"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := webdav.ParseDigest(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			if got["adler32"] != tc.want {
				t.Fatalf("adler32 = %q, want %q", got["adler32"], tc.want)
			}
		})
	}
}

func TestParseDigestMultiple(t *testing.T) {
	// md5("") is d41d8cd98f00b204e9800998ecf8427e.
	// RFC 3230 encodes that digest as base64, the same way as Content-MD5.
	const header = "adler32=ff, md5=1B2M2Y8AsgTpgAmY7PhCfg=="
	got, err := webdav.ParseDigest(header)
	if err != nil {
		t.Fatal(err)
	}
	if got["adler32"] != "000000ff" {
		t.Fatalf("adler32 = %q, want 000000ff", got["adler32"])
	}
	const wantMD5 = "d41d8cd98f00b204e9800998ecf8427e"
	if got["md5"] != wantMD5 {
		t.Fatalf("md5 = %q, want %s", got["md5"], wantMD5)
	}
}

func TestParseDigestQuotedMD5AndUnknownAlgorithm(t *testing.T) {
	// Base64 of md5("hello") = 5d41402abc4b2a76b9719d911017c592.
	const header = `sha-256=abc, md5="XUFAKrxLKna5cZ2REBfFkg==", adler32=10`
	got, err := webdav.ParseDigest(header)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got["sha-256"]; ok {
		t.Fatalf("unknown algorithm was returned: %v", got)
	}
	if got["adler32"] != "00000010" {
		t.Fatalf("adler32 = %q", got["adler32"])
	}
	if got["md5"] != "5d41402abc4b2a76b9719d911017c592" {
		t.Fatalf("md5 = %q", got["md5"])
	}
}

func TestParseDigestKeepsFirstValue(t *testing.T) {
	got, err := webdav.ParseDigest("adler32=1, adler32=2")
	if err != nil {
		t.Fatal(err)
	}
	if got["adler32"] != "00000001" {
		t.Fatalf("adler32 = %q, want the first value", got["adler32"])
	}
}

func TestParseDigestRejectsBadValues(t *testing.T) {
	cases := []string{
		"adler32=zz",
		"adler32=12zz",
		"adler32=123456789",
		"adler32=",
		"md5=not-base64",
		"md5=YQ==", // decodes, but not 16 bytes
		"no-equals",
	}
	for _, value := range cases {
		t.Run(value, func(t *testing.T) {
			got, err := webdav.ParseDigest(value)
			if err == nil {
				t.Fatalf("ParseDigest(%q) = %v, want an error", value, got)
			}
		})
	}
}

func TestParseDigestEmpty(t *testing.T) {
	got, err := webdav.ParseDigest("   ")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("digests = %v, want none", got)
	}
}

func TestParseDigestAcceptsHexMD5(t *testing.T) {
	got, err := webdav.ParseDigest("md5=D41D8CD98F00B204E9800998ECF8427E")
	if err != nil {
		t.Fatal(err)
	}
	if got["md5"] != "d41d8cd98f00b204e9800998ecf8427e" {
		t.Fatalf("md5 = %q", got["md5"])
	}
	if strings.Contains(got["md5"], "=") {
		t.Fatal("md5 still looks like base64")
	}
}
