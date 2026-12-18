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

// Command issuer is the integration SciTokens issuer.
//
// It serves OIDC discovery and a JWKS for one RSA key, and mints
// tokens whose scope is storage.read:/, storage.create:/, and
// storage.modify:/. XRootD fetches the JWKS from the issuer URL in
// the token. The process does not log tokens.
package main

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"os"
	"strconv"
	"time"
)

const (
	kid = "rta-it-1"
	// storage.* is the WLCG profile. XRootD 5.9's SciTokens plugin
	// installs ACLs only for the SciTokens names read, write, create,
	// and modify, so those are minted alongside the WLCG scopes.
	scope = "storage.read:/ storage.create:/ storage.modify:/ read:/ write:/"
	sub   = "rta-integration"

	defaultTTL = 6 * time.Hour
	minTTL     = time.Minute
	maxTTL     = 24 * time.Hour
	skew       = 2 * time.Minute
)

func main() {
	listen := flag.String("listen", ":8443", "HTTPS listen address")
	certFile := flag.String("cert", "", "TLS certificate PEM")
	keyFile := flag.String("key", "", "RSA private key PEM")
	issuer := flag.String("issuer", "https://issuer:8443", "issuer URL, also the token iss claim")
	audience := flag.String("aud", "rta-it", "token audience")
	flag.Parse()
	if flag.NArg() > 0 || *certFile == "" || *keyFile == "" || *issuer == "" || *audience == "" {
		fmt.Fprintf(os.Stderr, "usage: issuer -cert file -key file [-listen addr] [-issuer url] [-aud name]\n")
		os.Exit(2)
	}
	key, err := loadKey(*keyFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "issuer: %s\n", err)
		os.Exit(1)
	}
	cert, err := tls.LoadX509KeyPair(*certFile, *keyFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "issuer: %s\n", err)
		os.Exit(1)
	}
	srv := &http.Server{
		Addr:    *listen,
		Handler: newMux(key, *issuer, *audience),
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		},
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	log.Printf("issuer listening on %s as %s", *listen, *issuer)
	if err := srv.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "issuer: %s\n", err)
		os.Exit(1)
	}
}

func loadKey(path string) (*rsa.PrivateKey, error) {
	// The path is the operator's key file, not a request field.
	raw, err := os.ReadFile(path) //nolint:gosec // G304: -key is a local path from the command line
	if err != nil {
		return nil, err
	}
	key, err := parsePKCS1(raw)
	if err != nil {
		return nil, fmt.Errorf("parse key: %w", err)
	}
	return key, nil
}

type server struct {
	key *rsa.PrivateKey
	iss string
	aud string
	now func() time.Time
}

func newMux(key *rsa.PrivateKey, issuer, audience string) http.Handler {
	s := &server{key: key, iss: issuer, aud: audience, now: time.Now}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /.well-known/openid-configuration", s.discovery)
	mux.HandleFunc("GET /jwks", s.jwks)
	mux.HandleFunc("POST /token", s.token)
	return mux
}

func (s *server) health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "ok\n")
}

func (s *server) discovery(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]any{
		"issuer":                                s.iss,
		"jwks_uri":                              s.iss + "/jwks",
		"response_types_supported":              []string{"token"},
		"subject_types_supported":               []string{"public"},
		"id_token_signing_alg_values_supported": []string{"RS256"},
		"scopes_supported":                      []string{"storage.read:/", "storage.create:/", "storage.modify:/"},
	})
}

func (s *server) jwks(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]any{"keys": []any{jwk(s.key)}})
}

func (s *server) token(w http.ResponseWriter, r *http.Request) {
	ttl := defaultTTL
	if r.Body != nil {
		defer func() { _ = r.Body.Close() }()
		var req struct {
			TTL int64 `json:"ttl_s"`
		}
		dec := json.NewDecoder(io.LimitReader(r.Body, 4096))
		if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		if req.TTL > 0 {
			ttl = time.Duration(req.TTL) * time.Second
		}
	}
	if ttl < minTTL {
		ttl = minTTL
	}
	if ttl > maxTTL {
		ttl = maxTTL
	}
	raw, exp, err := signToken(s.key, s.iss, s.aud, ttl, s.now())
	if err != nil {
		http.Error(w, "token error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, map[string]any{
		"access_token": raw,
		"token_type":   "Bearer",
		"expires_in":   int64(ttl / time.Second),
		"exp":          exp,
		"scope":        scope,
	})
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
	Kid string `json:"kid"`
}

type jwtClaims struct {
	Iss   string   `json:"iss"`
	Sub   string   `json:"sub"`
	Aud   []string `json:"aud"`
	Exp   int64    `json:"exp"`
	Nbf   int64    `json:"nbf"`
	Iat   int64    `json:"iat"`
	JTI   string   `json:"jti"`
	Scope string   `json:"scope"`
	Ver   string   `json:"ver"`
}

func signToken(key *rsa.PrivateKey, issuer, audience string, ttl time.Duration, now time.Time) (string, int64, error) {
	if key == nil {
		return "", 0, errors.New("nil key")
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", 0, err
	}
	exp := now.Add(ttl).Unix()
	claims := jwtClaims{
		Iss:   issuer,
		Sub:   sub,
		Aud:   []string{audience},
		Exp:   exp,
		Nbf:   now.Add(-skew).Unix(),
		Iat:   now.Unix(),
		JTI:   base64.RawURLEncoding.EncodeToString(buf[:]),
		Scope: scope,
		Ver:   "scitokens:2.0",
	}
	header, err := json.Marshal(jwtHeader{Alg: "RS256", Typ: "JWT", Kid: kid})
	if err != nil {
		return "", 0, err
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", 0, err
	}
	signing := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	sum := sha256.Sum256([]byte(signing))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		return "", 0, err
	}
	return signing + "." + base64.RawURLEncoding.EncodeToString(sig), exp, nil
}

type jwkDoc struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	N   string `json:"n"`
	E   string `json:"e"`
}

func jwk(key *rsa.PrivateKey) jwkDoc {
	return jwkDoc{
		Kty: "RSA",
		Use: "sig",
		Alg: "RS256",
		Kid: kid,
		N:   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "encode error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}
