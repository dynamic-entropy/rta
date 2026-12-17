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
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/queue/jetstream"
)

func TestServeDisabledOpensNoListener(t *testing.T) {
	cfg := serveConfig(t, false, "")
	before := listenSet(t)
	stop := startServe(t, cfg)
	waitLiveness(t, cfg.Agent.LivenessFile)
	if added := listenDiff(before, listenSet(t)); len(added) != 0 {
		t.Fatalf("metrics disabled opened %v", added)
	}
	stop()
}

func TestServeEnabledListensOnMetrics(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := serveConfig(t, true, addr)
	before := listenSet(t)
	stop := startServe(t, cfg)
	waitLiveness(t, cfg.Agent.LivenessFile)
	added := listenDiff(before, listenSet(t))
	if len(added) != 1 || added[0] != addr {
		t.Fatalf("listeners %v, want %s", added, addr)
	}
	stop()
	if again := listenDiff(before, listenSet(t)); len(again) != 0 {
		t.Fatalf("listener left open: %v", again)
	}
}

func serveConfig(t *testing.T, metricsOn bool, listen string) *config.Config {
	t.Helper()
	ns := startServeNATS(t)
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{ns.ClientURL()}
	cfg.JetStream.Replicas = 1
	cfg.Agent.ID = "rta-test"
	cfg.Agent.LivenessFile = filepath.Join(t.TempDir(), "live")
	cfg.HTTP.CAPath = writeServeCA(t)
	cfg.Metrics.Enabled = config.Bool(metricsOn)
	if listen != "" {
		cfg.Metrics.Listen = listen
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := jetstream.Init(t.Context(), &cfg, jetstream.Options{}); err != nil {
		t.Fatal(err)
	}
	return &cfg
}

func startServe(t *testing.T, cfg *config.Config) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- serve(ctx, cfg, slog.New(slog.DiscardHandler)) }()
	return func() {
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("serve did not stop")
		}
	}
}

func startServeNATS(t *testing.T) *server.Server {
	t.Helper()
	opts := &server.Options{
		ServerName: "rta-serve",
		Host:       "127.0.0.1",
		Port:       -1,
		NoLog:      true,
		NoSigs:     true,
		JetStream:  true,
		StoreDir:   t.TempDir(),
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
		t.Fatal("nats did not start")
	}
	return ns
}

func writeServeCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	raw := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(filepath.Join(dir, "01234567.0"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func waitLiveness(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := os.Stat(path); err == nil && st.Size() > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("liveness file was not written")
}

func listenSet(t *testing.T) map[string]struct{} {
	t.Helper()
	inodes := map[string]struct{}{}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		target, err := os.Readlink("/proc/self/fd/" + entry.Name())
		if err != nil || !strings.HasPrefix(target, "socket:[") {
			continue
		}
		inodes[strings.TrimSuffix(strings.TrimPrefix(target, "socket:["), "]")] = struct{}{}
	}
	out := map[string]struct{}{}
	for _, path := range []string{"/proc/self/net/tcp", "/proc/self/net/tcp6"} {
		f, err := os.Open(path) //nolint:gosec // G304: path is /proc/self/net/tcp or tcp6
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			fields := strings.Fields(sc.Text())
			if len(fields) < 10 || fields[3] != "0A" {
				continue
			}
			if _, ok := inodes[fields[9]]; !ok {
				continue
			}
			addr, ok := procAddr(fields[1])
			if ok {
				out[addr] = struct{}{}
			}
		}
		if err := sc.Err(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()
	}
	return out
}

func listenDiff(before, after map[string]struct{}) []string {
	var added []string
	for addr := range after {
		if _, ok := before[addr]; !ok {
			added = append(added, addr)
		}
	}
	return added
}

func procAddr(hex string) (string, bool) {
	ipHex, portHex, ok := strings.Cut(hex, ":")
	if !ok {
		return "", false
	}
	port, err := strconv.ParseUint(portHex, 16, 16)
	if err != nil {
		return "", false
	}
	var ip net.IP
	switch len(ipHex) {
	case 8:
		v, err := strconv.ParseUint(ipHex, 16, 32)
		if err != nil {
			return "", false
		}
		ip = net.IPv4(byte(v), byte(v>>8), byte(v>>16), byte(v>>24)) //nolint:gosec // G115: v is one big-endian IPv4 word
	default:
		return "", false
	}
	return net.JoinHostPort(ip.String(), strconv.FormatUint(port, 10)), true
}
