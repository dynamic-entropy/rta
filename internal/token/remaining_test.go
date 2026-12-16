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

package token

import (
	"encoding/base64"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestRemainingJWT(t *testing.T) {
	t.Parallel()
	const exp int64 = 1795770000
	tok := jwt(t, `{"exp":1795770000}`)
	// A junk signature must not matter: exp is read, not verified.
	tok = tok[:len(tok)-len("sig")] + "not-a-signature"
	at := time.Unix(exp, 0)

	got, known := Remaining(msg.Secret(tok), at.Add(-90*time.Second))
	if !known || got != 90*time.Second {
		t.Fatalf("remaining %s known %v, want 90s", got, known)
	}
	got, known = Remaining(msg.Secret(tok), at)
	if !known || got != 0 {
		t.Fatalf("at exp %s known %v, want 0", got, known)
	}
	got, known = Remaining(msg.Secret(tok), at.Add(10*time.Second))
	if !known || got != -10*time.Second {
		t.Fatalf("past exp %s known %v, want -10s", got, known)
	}
}

func TestRemainingFractionalExp(t *testing.T) {
	t.Parallel()
	tok := jwt(t, `{"exp":1795770000.5}`)
	got, known := Remaining(msg.Secret(tok), time.Unix(1795770000, 0))
	if !known || got != 500*time.Millisecond {
		t.Fatalf("remaining %s known %v, want 500ms", got, known)
	}
}

func TestRemainingOpaqueIsUnknown(t *testing.T) {
	t.Parallel()
	now := time.Unix(1795770000, 0)
	cases := []struct {
		name string
		tok  string
	}{
		{name: "opaque", tok: "macaroon-not-a-jwt"},
		{name: "empty"},
		{name: "bearer prefixed", tok: "Bearer " + jwt(t, `{"exp":1795770000}`)},
		{name: "two segments", tok: "aaa.bbb"},
		{name: "jwt without exp", tok: "eyJhbGciOiJub25lIn0.eyJzdWIiOiJzcmMifQ.sig"},
		{name: "exp string", tok: jwt(t, `{"exp":"1795770000"}`)},
		{name: "exp null", tok: jwt(t, `{"exp":null}`)},
		{name: "exp zero", tok: jwt(t, `{"exp":0}`)},
		{name: "exp negative", tok: jwt(t, `{"exp":-1}`)},
		{name: "milliseconds", tok: jwt(t, `{"exp":1795770000000}`)},
		{name: "not json", tok: jwt(t, `not-json`)},
		{name: "bad payload", tok: "eyJhbGciOiJub25lIn0.!!!!.sig"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, known := Remaining(msg.Secret(tc.tok), now)
			if known || got != 0 {
				t.Fatalf("remaining %s known %v, want unknown", got, known)
			}
		})
	}
}

func TestRemainingAcceptsPaddedPayload(t *testing.T) {
	t.Parallel()
	// 10 bytes is not a multiple of 3, so URLEncoding adds padding.
	payload := base64.URLEncoding.EncodeToString([]byte(`{"exp":10}`))
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`))
	tok := header + "." + payload + ".sig"
	if !strings.Contains(payload, "=") {
		t.Fatal("fixture payload was not padded")
	}
	got, known := Remaining(msg.Secret(tok), time.Unix(10, 0).Add(-time.Second))
	if !known || got != time.Second {
		t.Fatalf("remaining %s known %v, want 1s", got, known)
	}
}

func TestRemainingUpperBound(t *testing.T) {
	t.Parallel()
	tok := jwt(t, `{"exp":`+strconv.FormatInt(msg.MaxTokenExp, 10)+`}`)
	got, known := Remaining(msg.Secret(tok), time.Unix(msg.MaxTokenExp, 0).Add(-time.Second))
	if !known || got != time.Second {
		t.Fatalf("remaining %s known %v, want 1s", got, known)
	}
	over := jwt(t, `{"exp":`+strconv.FormatInt(msg.MaxTokenExp+1, 10)+`}`)
	if _, known := Remaining(msg.Secret(over), time.Unix(1, 0)); known {
		t.Fatal("exp above unix seconds was treated as known")
	}
}

func jwt(t *testing.T, payload string) string {
	t.Helper()
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"none"}`)) + "." + enc([]byte(payload)) + ".sig"
}
