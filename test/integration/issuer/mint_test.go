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
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSignTokenClaimsAndSignature(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	raw, exp, err := signToken(key, "https://issuer:8443", "rta-it", time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	if exp != now.Add(time.Hour).Unix() {
		t.Fatalf("exp %d", exp)
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		t.Fatalf("token %q", raw)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims jwtClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatal(err)
	}
	if claims.Iss != "https://issuer:8443" || len(claims.Aud) != 1 || claims.Aud[0] != "rta-it" || claims.Scope != scope || claims.Ver != "scitokens:2.0" {
		t.Fatalf("claims %+v", claims)
	}
	if !strings.Contains(claims.Scope, "storage.read:/") || !strings.Contains(claims.Scope, "storage.create:/") || !strings.Contains(claims.Scope, "storage.modify:/") {
		t.Fatalf("scope %q", claims.Scope)
	}
	signing := parts[0] + "." + parts[1]
	sum := sha256.Sum256([]byte(signing))
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatal(err)
	}
	if err := rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, sum[:], sig); err != nil {
		t.Fatal(err)
	}
}

func TestDiscoveryAndJWKS(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	mux := newMux(key, "https://issuer:8443", "rta-it")
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/.well-known/openid-configuration", nil)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("discovery %d %s", rec.Code, rec.Body.String())
	}
	var doc map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc["issuer"] != "https://issuer:8443" || doc["jwks_uri"] != "https://issuer:8443/jwks" {
		t.Fatalf("discovery %v", doc)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/jwks", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"kid":"rta-it-1"`) {
		t.Fatalf("jwks %d %s", rec.Code, rec.Body.String())
	}
}

func TestTokenEndpointMints(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	mux := newMux(key, "https://issuer:8443", "rta-it")
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/token", strings.NewReader(`{"ttl_s":7200}`))
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("token %d %s", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	raw, _ := body["access_token"].(string)
	if !strings.Contains(raw, ".") || body["scope"] != scope {
		t.Fatalf("body %v", body)
	}
}
