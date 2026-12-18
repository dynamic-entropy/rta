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

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/adler32"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/msg"
)

const (
	rseA    = "XRD_A"
	rseB    = "XRD_B"
	rseAID  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	rseBID  = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	vo      = "atlas"
	subject = "rta.v1.jobs.normal.atlas.XRD_B"
)

type env struct {
	nats      string
	issuer    string
	ca        string
	xrdA      string
	xrdB      string
	redir     string
	slow      string
	logDir    string
	dataA     string
	dataB     string
	dataRedir string
}

func loadEnv(t *testing.T) env {
	t.Helper()
	e := env{
		nats:      os.Getenv("RTA_IT_NATS"),
		issuer:    os.Getenv("RTA_IT_ISSUER"),
		ca:        os.Getenv("RTA_IT_CA"),
		xrdA:      os.Getenv("RTA_IT_XRD_A"),
		xrdB:      os.Getenv("RTA_IT_XRD_B"),
		redir:     os.Getenv("RTA_IT_REDIR"),
		slow:      os.Getenv("RTA_IT_SLOW"),
		logDir:    os.Getenv("RTA_IT_LOG_DIR"),
		dataA:     os.Getenv("RTA_IT_DATA_A"),
		dataB:     os.Getenv("RTA_IT_DATA_B"),
		dataRedir: os.Getenv("RTA_IT_DATA_REDIR"),
	}
	if e.nats == "" || e.issuer == "" || e.ca == "" || e.xrdA == "" || e.xrdB == "" || e.redir == "" || e.slow == "" {
		t.Fatal("integration environment is unset; run make integration")
	}
	return e
}

type harness struct {
	t       *testing.T
	env     env
	http    *http.Client
	nc      *nats.Conn
	js      natsjs.JetStream
	results chan *nats.Msg
	sub     *nats.Subscription
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	e := loadEnv(t)
	pool := x509.NewCertPool()
	pem, err := os.ReadFile(e.ca)
	if err != nil {
		t.Fatal(err)
	}
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("ca file has no certificates")
	}
	nc, err := nats.Connect(e.nats, nats.Timeout(10*time.Second), nats.Name("rta-it-test"))
	if err != nil {
		t.Fatal(err)
	}
	js, err := natsjs.New(nc)
	if err != nil {
		nc.Close()
		t.Fatal(err)
	}
	results := make(chan *nats.Msg, 64)
	sub, err := nc.ChanSubscribe("rta.v1.results."+vo, results)
	if err != nil {
		nc.Close()
		t.Fatal(err)
	}
	if err := nc.FlushTimeout(5 * time.Second); err != nil {
		nc.Close()
		t.Fatal(err)
	}
	h := &harness{
		t:       t,
		env:     e,
		http:    &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}, CheckRedirect: refuseRedirect},
		nc:      nc,
		js:      js,
		results: results,
		sub:     sub,
	}
	t.Cleanup(h.close)
	return h
}

func refuseRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func (h *harness) close() {
	if h.sub != nil {
		_ = h.sub.Unsubscribe()
	}
	if h.nc != nil {
		h.nc.Close()
	}
}

func (h *harness) token(ctx context.Context) string {
	h.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.env.issuer+"/token", strings.NewReader(`{"ttl_s":21600}`))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.http.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		h.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("token status %d", resp.StatusCode)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		Scope       string `json:"scope"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		h.t.Fatal(err)
	}
	if out.AccessToken == "" || !strings.Contains(out.Scope, "storage.read:/") || !strings.Contains(out.Scope, "storage.modify:/") || !strings.Contains(out.Scope, "storage.create:/") {
		h.t.Fatal("issuer token is missing storage scopes")
	}
	return out.AccessToken
}

func (h *harness) put(ctx context.Context, rawURL, token string, body []byte) {
	h.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, rawURL, bytes.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.ContentLength = int64(len(body))
	resp, err := h.http.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
	default:
		h.t.Fatalf("PUT %s: %d %s", rawURL, resp.StatusCode, snippet)
	}
}

func (h *harness) status(ctx context.Context, rawURL, token string) int {
	h.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, rawURL, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := h.http.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

type jobSpec struct {
	name      string
	src       string
	dst       string
	srcToken  string
	dstToken  string
	body      []byte
	sum       string
	mode      msg.CopyMode
	overwrite bool
	scitag    int64
}

func (h *harness) publish(ctx context.Context, spec jobSpec) string {
	h.t.Helper()
	id := newID(h.t)
	now := time.Now().UTC()
	job, err := msg.NewTransferJob(&msg.TransferJob{
		TransferID: id,
		RequestID:  id,
		Attempt:    1,
		VO:         vo,
		Activity:   "Integration",
		Priority:   3,
		Lane:       msg.LaneNormal,
		CreatedAt:  now,
		ExpiresAt:  now.Add(12 * time.Hour),
		Sources: []msg.Endpoint{{
			URL:   spec.src,
			RSE:   rseA,
			RSEID: rseAID,
			Token: msg.Secret(spec.srcToken),
		}},
		Destination: msg.Endpoint{
			URL:   spec.dst,
			RSE:   rseB,
			RSEID: rseBID,
			Token: msg.Secret(spec.dstToken),
		},
		File: msg.File{
			Scope:     "test",
			Name:      spec.name,
			Size:      int64(len(spec.body)),
			Checksums: map[string]string{"adler32": spec.sum},
		},
		Options: msg.Options{
			ChecksumMode:     msg.ChecksumBoth,
			ChecksumAlgo:     "adler32",
			Overwrite:        spec.overwrite,
			StrictCopy:       false,
			CreateParent:     true,
			CleanupOnFailure: true,
			CopyMode:         spec.mode,
			FallbackPush:     false,
			Streams:          1,
			SciTag:           spec.scitag,
			IPPreference:     msg.PreferAny,
		},
		Metadata: json.RawMessage(`{}`),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	raw, err := msg.Encode(job)
	if err != nil {
		h.t.Fatal(err)
	}
	pub, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := h.js.Publish(pub, subject, raw, natsjs.WithMsgID(id)); err != nil {
		h.t.Fatal(err)
	}
	return id
}

func (h *harness) waitResult(ctx context.Context, id string) *msg.TransferResult {
	h.t.Helper()
	for {
		select {
		case <-ctx.Done():
			h.t.Fatalf("no result for %s: %v", id, ctx.Err())
		case m := <-h.results:
			if m == nil {
				h.t.Fatal("result subscription closed")
			}
			res, err := msg.ParseTransferResult(m.Data)
			if err != nil {
				continue
			}
			if res.TransferID == id {
				return res
			}
		}
	}
}

func (h *harness) cancel(ctx context.Context, id string) {
	h.t.Helper()
	raw, err := msg.Encode(&msg.Cancel{
		Version:    1,
		TransferID: id,
		RequestID:  id,
		Reason:     "integration abort",
		IssuedAt:   time.Now().UTC(),
	})
	if err != nil {
		h.t.Fatal(err)
	}
	kv, err := h.js.KeyValue(ctx, "rta_cancel")
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := kv.Put(ctx, id, raw); err != nil {
		h.t.Fatal(err)
	}
}

func newID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

func sumOf(body []byte) string {
	return fmt.Sprintf("%08x", adler32.Checksum(body))
}

func findNamed(root, name string) []string {
	var hits []string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.Contains(d.Name(), name) {
			hits = append(hits, path)
		}
		return nil
	})
	return hits
}

func listTree(root string) []string {
	var hits []string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		hits = append(hits, path)
		return nil
	})
	return hits
}
