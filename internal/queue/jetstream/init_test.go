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

package jetstream_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
	rjs "github.com/dynamic-entropy/rta/internal/queue/jetstream"
)

func TestInitCreatesLayoutAndSecondRunIsNoop(t *testing.T) {
	if server.VERSION != "2.15.3" {
		t.Fatalf("nats-server %s, want 2.15.3 to match deploy/dev", server.VERSION)
	}
	ns := startServer(t, true)
	cfg := serverConfig(t, ns, "rta", "dev-rta-pass")
	ctx := t.Context()

	report, err := rjs.Init(ctx, cfg, rjs.Options{VOs: []string{"atlas"}})
	if err != nil {
		t.Fatal(err)
	}
	if report.NeedsApply() {
		t.Fatalf("first run wants apply:\n%s", report)
	}
	wantCreated := "" +
		"created stream RTA_JOBS\n" +
		"created consumer rta-high\n" +
		"created consumer rta-normal\n" +
		"created consumer rta-low\n" +
		"created stream RTA_RESULTS\n" +
		"created consumer rucio-atlas\n" +
		"created bucket rta_cancel\n" +
		"created bucket rta_state\n" +
		"created bucket rta_limits\n"
	if report.String() != wantCreated {
		t.Fatalf("report:\n%s", report)
	}

	js := client(t, cfg)
	assertLayout(t, js, cfg)
	jobsCreated, resultsCreated := streamCreated(t, js, "RTA_JOBS"), streamCreated(t, js, "RTA_RESULTS")
	highCreated := consumerCreated(t, js, "RTA_JOBS", "rta-high")
	jobSeq := publish(t, js, "rta.v1.jobs.high.atlas.SITE_A", "job-1")
	resultSeq := publish(t, js, "rta.v1.results.atlas", "result-1")
	putState(t, js, "transfer-1", "owned")

	again, err := rjs.Init(ctx, cfg, rjs.Options{VOs: []string{"atlas"}})
	if err != nil {
		t.Fatal(err)
	}
	if again.NeedsApply() || strings.Contains(again.String(), "created") || strings.Contains(again.String(), "updated") || strings.Contains(again.String(), "differs") {
		t.Fatalf("second run changed something:\n%s", again)
	}
	wantSame := strings.ReplaceAll(wantCreated, "created", "unchanged")
	if again.String() != wantSame {
		t.Fatalf("second report:\n%s", again)
	}
	if got := streamCreated(t, js, "RTA_JOBS"); !got.Equal(jobsCreated) {
		t.Fatalf("RTA_JOBS recreated: %s -> %s", jobsCreated, got)
	}
	if got := streamCreated(t, js, "RTA_RESULTS"); !got.Equal(resultsCreated) {
		t.Fatalf("RTA_RESULTS recreated: %s -> %s", resultsCreated, got)
	}
	if got := consumerCreated(t, js, "RTA_JOBS", "rta-high"); !got.Equal(highCreated) {
		t.Fatalf("rta-high recreated: %s -> %s", highCreated, got)
	}
	if got := payload(t, js, "RTA_JOBS", jobSeq); got != "job-1" {
		t.Fatalf("job payload %q", got)
	}
	if got := payload(t, js, "RTA_RESULTS", resultSeq); got != "result-1" {
		t.Fatalf("result payload %q", got)
	}
	if got := getState(t, js, "transfer-1"); got != "owned" {
		t.Fatalf("state %q", got)
	}
	assertLayout(t, js, cfg)
}

func TestInitReportsDiffUntilApply(t *testing.T) {
	ns := startServer(t, true)
	cfg := serverConfig(t, ns, "rta", "dev-rta-pass")
	ctx := t.Context()
	if _, err := rjs.Init(ctx, cfg, rjs.Options{VOs: []string{"atlas"}}); err != nil {
		t.Fatal(err)
	}
	js := client(t, cfg)
	if err := updateStreamAge(ctx, js, "RTA_JOBS", 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := updateAckPending(ctx, js, "RTA_JOBS", "rta-high", 50); err != nil {
		t.Fatal(err)
	}
	if err := updateStreamAge(ctx, js, "KV_rta_cancel", 10*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	putState(t, js, "transfer-1", "owned")

	report, err := rjs.Init(ctx, cfg, rjs.Options{VOs: []string{"atlas"}})
	if err != nil {
		t.Fatal(err)
	}
	if !report.NeedsApply() {
		t.Fatalf("expected a diff:\n%s", report)
	}
	text := report.String()
	for _, line := range []string{
		"differs stream RTA_JOBS\n",
		"  max_age: 48h -> 24h\n",
		"differs consumer rta-high\n",
		"  max_ack_pending: 50 -> 10000\n",
		"differs bucket rta_cancel\n",
		"  ttl: 240h -> 336h\n",
		"unchanged consumer rta-normal\n",
		"unchanged stream RTA_RESULTS\n",
		"pass --apply to update\n",
	} {
		if !strings.Contains(text, line) {
			t.Errorf("report missing %q\n%s", line, text)
		}
	}
	if err := expectAge(ctx, js, "RTA_JOBS", 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := expectAckPending(ctx, js, "RTA_JOBS", "rta-high", 50); err != nil {
		t.Fatal(err)
	}
	if err := expectAge(ctx, js, "KV_rta_cancel", 10*24*time.Hour); err != nil {
		t.Fatal(err)
	}

	applied, err := rjs.Init(ctx, cfg, rjs.Options{Apply: true, VOs: []string{"atlas"}})
	if err != nil || applied.NeedsApply() {
		t.Fatalf("apply: %v\n%s", err, applied)
	}
	if !strings.Contains(applied.String(), "updated stream RTA_JOBS\n") || !strings.Contains(applied.String(), "updated consumer rta-high\n") || !strings.Contains(applied.String(), "updated bucket rta_cancel\n") {
		t.Fatalf("apply report:\n%s", applied)
	}
	if err := expectAge(ctx, js, "RTA_JOBS", 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := expectAckPending(ctx, js, "RTA_JOBS", "rta-high", 10000); err != nil {
		t.Fatal(err)
	}
	if err := expectAge(ctx, js, "KV_rta_cancel", 14*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if got := getState(t, js, "transfer-1"); got != "owned" {
		t.Fatalf("state lost on apply: %q", got)
	}
	third, err := rjs.Init(ctx, cfg, rjs.Options{VOs: []string{"atlas"}})
	if err != nil || third.NeedsApply() || strings.Contains(third.String(), "updated") || strings.Contains(third.String(), "differs") {
		t.Fatalf("after apply: %v\n%s", err, third)
	}
}

func TestInitRecreatesMissingConsumer(t *testing.T) {
	ns := startServer(t, false)
	cfg := serverConfig(t, ns, "", "")
	ctx := t.Context()
	if _, err := rjs.Init(ctx, cfg, rjs.Options{}); err != nil {
		t.Fatal(err)
	}
	js := client(t, cfg)
	if err := js.DeleteConsumer(ctx, "RTA_JOBS", "rta-low"); err != nil {
		t.Fatal(err)
	}
	report, err := rjs.Init(ctx, cfg, rjs.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(report.String(), "created consumer rta-low\n") || !strings.Contains(report.String(), "unchanged stream RTA_JOBS\n") || !strings.Contains(report.String(), "unchanged consumer rta-high\n") {
		t.Fatalf("report:\n%s", report)
	}
	if _, err := js.Consumer(ctx, "RTA_JOBS", "rta-low"); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Consumer(ctx, "RTA_RESULTS", "rucio-atlas"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("unexpected results consumer: %v", err)
	}
}

func TestInitRejectsBadInput(t *testing.T) {
	if _, err := rjs.Init(t.Context(), nil, rjs.Options{}); err == nil {
		t.Fatal("nil config accepted")
	}
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{"nats://127.0.0.1:4222"}
	if _, err := rjs.Init(t.Context(), &cfg, rjs.Options{VOs: []string{"bad.vo"}}); err == nil || !strings.Contains(err.Error(), "bad.vo") {
		t.Fatalf("bad vo: %v", err)
	}
	if _, err := rjs.Init(t.Context(), &cfg, rjs.Options{VOs: []string{"atlas", "atlas"}}); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate vo: %v", err)
	}

	ns := startServer(t, true)
	good := serverConfig(t, ns, "rta", "dev-rta-pass")
	good.NATS.Password = "nope"
	_, err := rjs.Init(t.Context(), good, rjs.Options{})
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "authorization") || strings.Contains(err.Error(), "nope") || strings.Contains(err.Error(), "dev-rta-pass") {
		t.Fatalf("auth error leaked or succeeded: %v", err)
	}

	alone := serverConfig(t, ns, "rta", "dev-rta-pass")
	alone.JetStream.Replicas = 3
	if _, err := rjs.Init(t.Context(), alone, rjs.Options{}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "replica") {
		t.Fatalf("replicas 3 on one node: %v", err)
	}
}

func TestInitConnectsWithTLS(t *testing.T) {
	caFile, certFile, keyFile := writeServerCert(t)
	tlsCfg, err := server.GenTLSConfig(&server.TLSConfigOpts{CertFile: certFile, KeyFile: keyFile})
	if err != nil {
		t.Fatal(err)
	}
	opts := &server.Options{
		ServerName:         "rta-tls",
		Host:               "127.0.0.1",
		Port:               -1,
		NoLog:              true,
		NoSigs:             true,
		JetStream:          true,
		JetStreamMaxMemory: 32 * 1024 * 1024,
		JetStreamMaxStore:  64 * 1024 * 1024,
		StoreDir:           t.TempDir(),
		TLSConfig:          tlsCfg,
		TLSTimeout:         5,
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
	u, err := url.Parse(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{"tls://" + u.Host}
	cfg.NATS.TLS.Enabled = true
	cfg.NATS.TLS.CAFile = caFile
	cfg.JetStream.Replicas = 1
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	report, err := rjs.Init(t.Context(), &cfg, rjs.Options{VOs: []string{"atlas"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(report.String(), "created stream RTA_JOBS\n") {
		t.Fatalf("report:\n%s", report)
	}

	insecure := cfg.Clone()
	insecure.NATS.TLS.CAFile = ""
	insecure.NATS.TLS.InsecureSkipVerify = true
	again, err := rjs.Init(t.Context(), &insecure, rjs.Options{VOs: []string{"atlas"}})
	if err != nil || again.NeedsApply() || !strings.Contains(again.String(), "unchanged stream RTA_JOBS\n") {
		t.Fatalf("insecure: %v\n%s", err, again)
	}
}

func writeServerCert(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "rta-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caTmpl, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	caFile = filepath.Join(dir, "ca.pem")
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	writePEM(t, caFile, "CERTIFICATE", caDER)
	writePEM(t, certFile, "CERTIFICATE", leafDER)
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, keyFile, "EC PRIVATE KEY", keyDER)
	return caFile, certFile, keyFile
}

func writePEM(t *testing.T, path, kind string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertLayout(t *testing.T, js jetstream.JetStream, cfg *config.Config) {
	t.Helper()
	jobs := streamInfo(t, js, "RTA_JOBS")
	if jobs.Config.Name != "RTA_JOBS" {
		t.Errorf("jobs name %s", jobs.Config.Name)
	}
	if jobs.Config.Description != "work queue for rta.v1.jobs.<lane>.<vo>.<dst_rse>" {
		t.Errorf("jobs description %q", jobs.Config.Description)
	}
	if !sameSet(jobs.Config.Subjects, []string{"rta.v1.jobs.high.>", "rta.v1.jobs.normal.>", "rta.v1.jobs.low.>"}) {
		t.Errorf("jobs subjects %v", jobs.Config.Subjects)
	}
	if jobs.Config.Retention != jetstream.WorkQueuePolicy {
		t.Errorf("jobs retention %s", jobs.Config.Retention)
	}
	if jobs.Config.Discard != jetstream.DiscardOld {
		t.Errorf("jobs discard %s", jobs.Config.Discard)
	}
	if jobs.Config.MaxAge != 24*time.Hour {
		t.Errorf("jobs max age %s", jobs.Config.MaxAge)
	}
	if jobs.Config.Duplicates != 15*time.Minute {
		t.Errorf("jobs duplicates %s", jobs.Config.Duplicates)
	}
	if jobs.Config.Storage != jetstream.FileStorage {
		t.Errorf("jobs storage %s", jobs.Config.Storage)
	}
	if jobs.Config.Replicas != cfg.JetStream.Replicas {
		t.Errorf("jobs replicas %d", jobs.Config.Replicas)
	}
	assertUnlimited(t, "jobs", jobs.Config)
	if jobs.Config.DenyDelete || jobs.Config.DenyPurge || jobs.Config.AllowRollup || jobs.Config.AllowDirect || jobs.Config.NoAck {
		t.Errorf("jobs flags %+v", jobs.Config)
	}
	if jobs.Config.Compression != jetstream.NoCompression {
		t.Errorf("jobs compression %s", jobs.Config.Compression)
	}

	backoff := []time.Duration{2 * time.Minute, 5 * time.Minute, 10 * time.Minute}
	for _, lane := range []string{"high", "normal", "low"} {
		name := "rta-" + lane
		info := consumerInfo(t, js, "RTA_JOBS", name)
		c := info.Config
		if c.Name != name || c.Durable != name {
			t.Errorf("%s name %q durable %q", name, c.Name, c.Durable)
		}
		if c.Description != "durable pull consumer for rta.v1.jobs."+lane+".>" {
			t.Errorf("%s description %q", name, c.Description)
		}
		if c.DeliverPolicy != jetstream.DeliverAllPolicy {
			t.Errorf("%s deliver %s", name, c.DeliverPolicy)
		}
		if c.AckPolicy != jetstream.AckExplicitPolicy {
			t.Errorf("%s ack %s", name, c.AckPolicy)
		}
		// nats-server 2.15.3 stores ack_wait as backoff[0]. The default
		// schedule starts at 2m, so the stored lease equals the
		// configured 120s ack_wait.
		if c.AckWait != backoff[0] || c.AckWait != time.Duration(cfg.JetStream.Consumer.AckWait) {
			t.Errorf("%s ack wait %s, config %s, first backoff %s", name, c.AckWait, cfg.JetStream.Consumer.AckWait, backoff[0])
		}
		if c.MaxDeliver != 5 {
			t.Errorf("%s max deliver %d", name, c.MaxDeliver)
		}
		if !slices.Equal(c.BackOff, backoff) {
			t.Errorf("%s backoff %v", name, c.BackOff)
		}
		if filterOf(c) != "rta.v1.jobs."+lane+".>" {
			t.Errorf("%s filter %q subjects %v", name, c.FilterSubject, c.FilterSubjects)
		}
		if c.ReplayPolicy != jetstream.ReplayInstantPolicy {
			t.Errorf("%s replay %s", name, c.ReplayPolicy)
		}
		if c.MaxAckPending != 10000 {
			t.Errorf("%s max ack pending %d", name, c.MaxAckPending)
		}
		if c.MaxWaiting != 512 {
			t.Errorf("%s max waiting %d", name, c.MaxWaiting)
		}
		if c.Replicas != cfg.JetStream.Replicas {
			t.Errorf("%s replicas %d", name, c.Replicas)
		}
		if c.MemoryStorage || c.HeadersOnly || c.InactiveThreshold != 0 || c.RateLimit != 0 || c.MaxRequestBatch != 0 || c.MaxRequestExpires != 0 || c.MaxRequestMaxBytes != 0 {
			t.Errorf("%s extra %+v", name, c)
		}
	}

	results := streamInfo(t, js, "RTA_RESULTS")
	if results.Config.Name != "RTA_RESULTS" {
		t.Errorf("results name %s", results.Config.Name)
	}
	if results.Config.Description != "results for rta.v1.results.<vo>" {
		t.Errorf("results description %q", results.Config.Description)
	}
	if !sameSet(results.Config.Subjects, []string{"rta.v1.results.>"}) {
		t.Errorf("results subjects %v", results.Config.Subjects)
	}
	if results.Config.Retention != jetstream.LimitsPolicy {
		t.Errorf("results retention %s", results.Config.Retention)
	}
	if results.Config.Discard != jetstream.DiscardOld {
		t.Errorf("results discard %s", results.Config.Discard)
	}
	if results.Config.MaxAge != 7*24*time.Hour {
		t.Errorf("results max age %s", results.Config.MaxAge)
	}
	if results.Config.Duplicates != time.Hour {
		t.Errorf("results duplicates %s", results.Config.Duplicates)
	}
	if results.Config.Storage != jetstream.FileStorage || results.Config.Replicas != cfg.JetStream.Replicas {
		t.Errorf("results storage %s replicas %d", results.Config.Storage, results.Config.Replicas)
	}
	assertUnlimited(t, "results", results.Config)
	if results.Config.DenyDelete || results.Config.DenyPurge || results.Config.AllowRollup || results.Config.AllowDirect || results.Config.NoAck {
		t.Errorf("results flags %+v", results.Config)
	}
	if results.Config.Compression != jetstream.NoCompression {
		t.Errorf("results compression %s", results.Config.Compression)
	}

	rc := consumerInfo(t, js, "RTA_RESULTS", "rucio-atlas").Config
	if rc.Name != "rucio-atlas" || rc.Durable != "rucio-atlas" {
		t.Errorf("rucio name %q durable %q", rc.Name, rc.Durable)
	}
	if rc.Description != "durable pull consumer for rta.v1.results.atlas" {
		t.Errorf("rucio description %q", rc.Description)
	}
	if rc.DeliverPolicy != jetstream.DeliverAllPolicy || rc.AckPolicy != jetstream.AckExplicitPolicy || rc.ReplayPolicy != jetstream.ReplayInstantPolicy {
		t.Errorf("rucio policies deliver %s ack %s replay %s", rc.DeliverPolicy, rc.AckPolicy, rc.ReplayPolicy)
	}
	if rc.AckWait != 120*time.Second {
		t.Errorf("rucio ack wait %s", rc.AckWait)
	}
	if rc.MaxDeliver != -1 {
		t.Errorf("rucio max deliver %d", rc.MaxDeliver)
	}
	if len(rc.BackOff) != 0 {
		t.Errorf("rucio backoff %v", rc.BackOff)
	}
	if filterOf(rc) != "rta.v1.results.atlas" {
		t.Errorf("rucio filter %q subjects %v", rc.FilterSubject, rc.FilterSubjects)
	}
	if rc.MaxAckPending != 10000 || rc.MaxWaiting != 512 || rc.Replicas != cfg.JetStream.Replicas {
		t.Errorf("rucio pending %d waiting %d replicas %d", rc.MaxAckPending, rc.MaxWaiting, rc.Replicas)
	}
	if rc.MemoryStorage || rc.HeadersOnly || rc.InactiveThreshold != 0 {
		t.Errorf("rucio extra %+v", rc)
	}

	cancelTTL := 14 * 24 * time.Hour
	if cancelTTL < jobs.Config.MaxAge+time.Duration(cfg.JetStream.CancelMargin) {
		t.Errorf("rta_cancel ttl %s is below jobs max age %s plus cancel margin %s",
			cancelTTL, jobs.Config.MaxAge, cfg.JetStream.CancelMargin)
	}
	assertBucket(t, js, "rta_cancel", "cancel tombstones keyed by transfer id", cancelTTL, cfg.JetStream.Replicas, time.Minute)
	assertBucket(t, js, "rta_state", "transfer state keyed by transfer id", 7*24*time.Hour, cfg.JetStream.Replicas, 0)
	assertBucket(t, js, "rta_limits", "fleet-wide per-host and per-link slot leases", 0, cfg.JetStream.Replicas, 0)
}

func assertUnlimited(t *testing.T, name string, cfg jetstream.StreamConfig) {
	t.Helper()
	if cfg.MaxMsgs != -1 || cfg.MaxBytes != -1 || cfg.MaxMsgsPerSubject != -1 || cfg.MaxConsumers != -1 || cfg.MaxMsgSize != -1 {
		t.Errorf("%s limits msgs %d bytes %d per subject %d consumers %d msg size %d",
			name, cfg.MaxMsgs, cfg.MaxBytes, cfg.MaxMsgsPerSubject, cfg.MaxConsumers, cfg.MaxMsgSize)
	}
}

func assertBucket(t *testing.T, js jetstream.JetStream, bucket, description string, ttl time.Duration, replicas int, marker time.Duration) {
	t.Helper()
	ctx := t.Context()
	info := streamInfo(t, js, "KV_"+bucket)
	c := info.Config
	if c.Name != "KV_"+bucket {
		t.Errorf("bucket stream %s", c.Name)
	}
	if c.Description != description {
		t.Errorf("%s description %q", bucket, c.Description)
	}
	if !sameSet(c.Subjects, []string{"$KV." + bucket + ".>"}) {
		t.Errorf("%s subjects %v", bucket, c.Subjects)
	}
	if c.Retention != jetstream.LimitsPolicy {
		t.Errorf("%s retention %s", bucket, c.Retention)
	}
	if c.MaxMsgsPerSubject != 1 {
		t.Errorf("%s history %d", bucket, c.MaxMsgsPerSubject)
	}
	if c.MaxAge != ttl {
		t.Errorf("%s ttl %s", bucket, c.MaxAge)
	}
	if c.Storage != jetstream.FileStorage || c.Replicas != replicas {
		t.Errorf("%s storage %s replicas %d", bucket, c.Storage, c.Replicas)
	}
	if c.Discard != jetstream.DiscardNew {
		t.Errorf("%s discard %s", bucket, c.Discard)
	}
	if c.Duplicates != 2*time.Minute {
		t.Errorf("%s duplicates %s", bucket, c.Duplicates)
	}
	if c.MaxMsgs != -1 || c.MaxBytes != -1 || c.MaxConsumers != -1 || c.MaxMsgSize != -1 {
		t.Errorf("%s limits %+v", bucket, c)
	}
	if !c.AllowRollup || !c.DenyDelete || !c.AllowDirect || c.DenyPurge || c.NoAck {
		t.Errorf("%s flags rollup %v deny delete %v direct %v deny purge %v noack %v",
			bucket, c.AllowRollup, c.DenyDelete, c.AllowDirect, c.DenyPurge, c.NoAck)
	}
	if c.Compression != jetstream.NoCompression {
		t.Errorf("%s compression %s", bucket, c.Compression)
	}
	if c.SubjectDeleteMarkerTTL != marker || c.AllowMsgTTL != (marker > 0) {
		t.Errorf("%s limit marker %s allow msg ttl %v", bucket, c.SubjectDeleteMarkerTTL, c.AllowMsgTTL)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if status.Bucket() != bucket || status.TTL() != ttl || status.History() != 1 || status.BackingStore() != "JetStream" || status.IsCompressed() || status.LimitMarkerTTL() != marker {
		t.Errorf("%s status bucket %s ttl %s history %d store %s compressed %v marker %s",
			bucket, status.Bucket(), status.TTL(), status.History(), status.BackingStore(), status.IsCompressed(), status.LimitMarkerTTL())
	}
}

func filterOf(cfg jetstream.ConsumerConfig) string {
	if cfg.FilterSubject != "" {
		return cfg.FilterSubject
	}
	if len(cfg.FilterSubjects) == 1 {
		return cfg.FilterSubjects[0]
	}
	return ""
}

func sameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	g := append([]string(nil), got...)
	w := append([]string(nil), want...)
	slices.Sort(g)
	slices.Sort(w)
	return slices.Equal(g, w)
}

func startServer(t *testing.T, auth bool) *server.Server {
	t.Helper()
	opts := &server.Options{
		ServerName:         "rta-test",
		Host:               "127.0.0.1",
		Port:               -1,
		NoLog:              true,
		NoSigs:             true,
		JetStream:          true,
		JetStreamMaxMemory: 32 * 1024 * 1024,
		JetStreamMaxStore:  64 * 1024 * 1024,
		StoreDir:           t.TempDir(),
	}
	if auth {
		opts.Username = "rta"
		opts.Password = "dev-rta-pass" //nolint:gosec // dev fixture, matches deploy/dev/nats.conf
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
	return ns
}

func serverConfig(t *testing.T, ns *server.Server, user, password string) *config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{ns.ClientURL()}
	cfg.NATS.User = user
	cfg.NATS.Password = password
	cfg.JetStream.Replicas = 1
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return &cfg
}

func client(t *testing.T, cfg *config.Config) jetstream.JetStream {
	t.Helper()
	opts := []nats.Option{nats.Name("rta-test")}
	if cfg.NATS.User != "" {
		opts = append(opts, nats.UserInfo(cfg.NATS.User, cfg.NATS.Password))
	}
	nc, err := nats.Connect(cfg.NATS.Servers[0], opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

func streamInfo(t *testing.T, js jetstream.JetStream, name string) *jetstream.StreamInfo {
	t.Helper()
	ctx := t.Context()
	st, err := js.Stream(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

func consumerInfo(t *testing.T, js jetstream.JetStream, stream, name string) *jetstream.ConsumerInfo {
	t.Helper()
	ctx := t.Context()
	cons, err := js.Consumer(ctx, stream, name)
	if err != nil {
		t.Fatal(err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

func streamCreated(t *testing.T, js jetstream.JetStream, name string) time.Time {
	t.Helper()
	return streamInfo(t, js, name).Created
}

func consumerCreated(t *testing.T, js jetstream.JetStream, stream, name string) time.Time {
	t.Helper()
	return consumerInfo(t, js, stream, name).Created
}

func publish(t *testing.T, js jetstream.JetStream, subject, body string) uint64 {
	t.Helper()
	ctx := t.Context()
	ack, err := js.Publish(ctx, subject, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return ack.Sequence
}

func payload(t *testing.T, js jetstream.JetStream, stream string, seq uint64) string {
	t.Helper()
	ctx := t.Context()
	st, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := st.GetMsg(ctx, seq)
	if err != nil {
		t.Fatal(err)
	}
	return string(msg.Data)
}

func putState(t *testing.T, js jetstream.JetStream, key, value string) {
	t.Helper()
	ctx := t.Context()
	kv, err := js.KeyValue(ctx, "rta_state")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Put(ctx, key, []byte(value)); err != nil {
		t.Fatal(err)
	}
}

func getState(t *testing.T, js jetstream.JetStream, key string) string {
	t.Helper()
	ctx := t.Context()
	kv, err := js.KeyValue(ctx, "rta_state")
	if err != nil {
		t.Fatal(err)
	}
	entry, err := kv.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(entry.Value())
}

func updateStreamAge(ctx context.Context, js jetstream.JetStream, name string, age time.Duration) error {
	st, err := js.Stream(ctx, name)
	if err != nil {
		return err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return err
	}
	cfg := info.Config
	cfg.MaxAge = age
	_, err = js.UpdateStream(ctx, cfg)
	return err
}

func updateAckPending(ctx context.Context, js jetstream.JetStream, stream, name string, pending int) error {
	cons, err := js.Consumer(ctx, stream, name)
	if err != nil {
		return err
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return err
	}
	cfg := info.Config
	cfg.MaxAckPending = pending
	_, err = js.UpdateConsumer(ctx, stream, cfg)
	return err
}

func expectAge(ctx context.Context, js jetstream.JetStream, name string, age time.Duration) error {
	st, err := js.Stream(ctx, name)
	if err != nil {
		return err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return err
	}
	if info.Config.MaxAge != age {
		return errors.New(name + " max age " + info.Config.MaxAge.String())
	}
	return nil
}

func expectAckPending(ctx context.Context, js jetstream.JetStream, stream, name string, pending int) error {
	cons, err := js.Consumer(ctx, stream, name)
	if err != nil {
		return err
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return err
	}
	if info.Config.MaxAckPending != pending {
		return errors.New(name + " max ack pending")
	}
	return nil
}
