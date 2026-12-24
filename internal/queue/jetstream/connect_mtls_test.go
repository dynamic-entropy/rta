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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nkeys"

	"github.com/dynamic-entropy/rta/internal/config"
	rjs "github.com/dynamic-entropy/rta/internal/queue/jetstream"
)

func TestInitConnectsWithMTLSAndCreds(t *testing.T) {
	fix := startMTLSOperator(t)
	cfg := mtlsCredsConfig(t, fix)
	report, err := rjs.Init(t.Context(), cfg, rjs.Options{VOs: []string{"atlas"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(report.String(), "created stream RTA_JOBS\n") {
		t.Fatalf("report:\n%s", report)
	}

	broker, err := rjs.Open(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := broker.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestInitRejectsMissingClientCertOrCreds(t *testing.T) {
	fix := startMTLSOperator(t)

	noCert := mtlsCredsConfig(t, fix)
	noCert.NATS.TLS.CertFile = ""
	noCert.NATS.TLS.KeyFile = ""
	if err := noCert.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := rjs.Init(t.Context(), noCert, rjs.Options{}); err == nil {
		t.Fatal("connect without a client certificate succeeded")
	}

	noCreds := mtlsCredsConfig(t, fix)
	noCreds.NATS.CredsFile = ""
	if err := noCreds.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := rjs.Init(t.Context(), noCreds, rjs.Options{}); err == nil {
		t.Fatal("connect without a credentials file succeeded")
	}
}

type mtlsFixture struct {
	serverURL string
	caFile    string
	certFile  string
	keyFile   string
	credsFile string
}

func mtlsCredsConfig(t *testing.T, fix mtlsFixture) *config.Config {
	t.Helper()
	cfg := config.Defaults()
	cfg.NATS.Servers = []string{fix.serverURL}
	cfg.NATS.CredsFile = fix.credsFile
	cfg.NATS.TLS.Enabled = true
	cfg.NATS.TLS.CAFile = fix.caFile
	cfg.NATS.TLS.CertFile = fix.certFile
	cfg.NATS.TLS.KeyFile = fix.keyFile
	cfg.JetStream.Replicas = 1
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return &cfg
}

func startMTLSOperator(t *testing.T) mtlsFixture {
	t.Helper()
	certs := writeMTLSCerts(t)
	credsFile := writeUserCreds(t)

	tlsCfg, err := server.GenTLSConfig(&server.TLSConfigOpts{
		CertFile: certs.serverCert,
		KeyFile:  certs.serverKey,
		CaFile:   certs.caFile,
		Verify:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	resolver := &server.MemAccResolver{}
	if err := resolver.Store(credsFile.sysPub, credsFile.sysJWT); err != nil {
		t.Fatal(err)
	}
	if err := resolver.Store(credsFile.accPub, credsFile.accJWT); err != nil {
		t.Fatal(err)
	}
	opc, err := jwt.DecodeOperatorClaims(credsFile.opJWT)
	if err != nil {
		t.Fatal(err)
	}
	opts := &server.Options{
		ServerName:         "rta-mtls",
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
		TLSVerify:          true,
		TrustedOperators:   []*jwt.OperatorClaims{opc},
		SystemAccount:      credsFile.sysPub,
		AccountResolver:    resolver,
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
	return mtlsFixture{
		serverURL: "tls://" + u.Host,
		caFile:    certs.caFile,
		certFile:  certs.clientCert,
		keyFile:   certs.clientKey,
		credsFile: credsFile.path,
	}
}

type issuedCreds struct {
	path   string
	opJWT  string
	sysPub string
	sysJWT string
	accPub string
	accJWT string
}

func writeUserCreds(t *testing.T) issuedCreds {
	t.Helper()
	opKP, err := nkeys.CreateOperator()
	if err != nil {
		t.Fatal(err)
	}
	opPub, err := opKP.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	sysKP, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	sysPub, err := sysKP.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	accKP, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	accPub, err := accKP.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	userKP, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	userPub, err := userKP.PublicKey()
	if err != nil {
		t.Fatal(err)
	}

	oc := jwt.NewOperatorClaims(opPub)
	oc.Name = "RTAOP"
	oc.SystemAccount = sysPub
	opJWT, err := oc.Encode(opKP)
	if err != nil {
		t.Fatal(err)
	}

	sysClaims := jwt.NewAccountClaims(sysPub)
	sysClaims.Name = "SYS"
	sysJWT, err := sysClaims.Encode(opKP)
	if err != nil {
		t.Fatal(err)
	}

	accClaims := jwt.NewAccountClaims(accPub)
	accClaims.Name = "RTA"
	accClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{
		MemoryStorage: jwt.NoLimit,
		DiskStorage:   jwt.NoLimit,
		Streams:       jwt.NoLimit,
		Consumer:      jwt.NoLimit,
	}
	accJWT, err := accClaims.Encode(opKP)
	if err != nil {
		t.Fatal(err)
	}

	userClaims := jwt.NewUserClaims(userPub)
	userClaims.Name = "rta"
	userJWT, err := userClaims.Encode(accKP)
	if err != nil {
		t.Fatal(err)
	}
	seed, err := userKP.Seed()
	if err != nil {
		t.Fatal(err)
	}
	creds, err := jwt.FormatUserConfig(userJWT, seed)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "rta.creds")
	if err := os.WriteFile(path, creds, 0o600); err != nil {
		t.Fatal(err)
	}
	return issuedCreds{
		path:   path,
		opJWT:  opJWT,
		sysPub: sysPub,
		sysJWT: sysJWT,
		accPub: accPub,
		accJWT: accJWT,
	}
}

type mtlsCerts struct {
	caFile     string
	serverCert string
	serverKey  string
	clientCert string
	clientKey  string
}

func writeMTLSCerts(t *testing.T) mtlsCerts {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "rta-mtls-ca"},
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
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out := mtlsCerts{
		caFile:     filepath.Join(dir, "ca.pem"),
		serverCert: filepath.Join(dir, "server.pem"),
		serverKey:  filepath.Join(dir, "server-key.pem"),
		clientCert: filepath.Join(dir, "client.pem"),
		clientKey:  filepath.Join(dir, "client-key.pem"),
	}
	writePEM(t, out.caFile, "CERTIFICATE", caDER)
	writeLeaf(t, caCert, caKey, 2, "127.0.0.1", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, true, out.serverCert, out.serverKey)
	writeLeaf(t, caCert, caKey, 3, "rta-client", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, false, out.clientCert, out.clientKey)
	return out
}

func writeLeaf(t *testing.T, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, serial int64, cn string, eku []x509.ExtKeyUsage, server bool, certFile, keyFile string) {
	t.Helper()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  eku,
	}
	if server {
		tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, certFile, "CERTIFICATE", der)
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	writePEM(t, keyFile, "EC PRIVATE KEY", keyDER)
}
