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

package tpc_test

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestStalledDestinationHeadFailsAtMetadataTimeout(t *testing.T) {
	const limit = 250 * time.Millisecond
	body := []byte("hello rta")
	srv := fakestorage.New(t,
		fakestorage.WithFile("/src/f", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/dst/f",
			Steps:  []fakestorage.Step{fakestorage.Stall()},
		}),
		fakestorage.Copy("/dst/f", fakestorage.Created()),
	)
	eng := engineWithMetadataTimeout(t, srv, limit)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumNone, "")
	start := time.Now()
	rep := mustTransfer(t, eng, job)
	elapsed := time.Since(start)
	assertTransferError(t, rep, msg.ScopeDestination, msg.PhasePreparation, "ETIMEDOUT", true, "")
	if elapsed < limit {
		t.Fatalf("stalled destination HEAD returned in %s, want at least %s", elapsed, limit)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("stalled destination HEAD held the transfer for %s, want about %s", elapsed, limit)
	}
}

func TestCopyMayWaitLongerThanMetadataTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	srv := fakestorage.New(t,
		fakestorage.Copy("/slow", fakestorage.Delay(450*time.Millisecond), fakestorage.Created()),
	)
	eng := engineWithMetadataTimeout(t, srv, limit)
	start := time.Now()
	out := mustCopy(t.Context(), t, eng, baseReq(msg.CopyPull, "https://src.example/f", srv.URL+"/slow"))
	elapsed := time.Since(start)
	if out.Error != nil {
		t.Fatalf("COPY failed after %s: %+v", elapsed, out.Error)
	}
	if elapsed < 450*time.Millisecond {
		t.Fatalf("COPY returned in %s, want the delayed 201", elapsed)
	}
}

func TestChecksumHeadMayWaitLongerThanMetadataTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	body := []byte("hello rta")
	sum := adlerHex(body)
	srv := fakestorage.New(t,
		fakestorage.WithFile("/src/f", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/src/f",
			Steps: []fakestorage.Step{
				fakestorage.Delay(450 * time.Millisecond),
				fakestorage.Status(http.StatusOK, ""),
			},
		}),
		fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
	)
	eng := engineWithMetadataTimeout(t, srv, limit)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumSource, sum)
	rep := mustTransfer(t, eng, job)
	if rep.Error != nil {
		t.Fatalf("checksum HEAD was cut by the metadata timeout: %+v", rep.Error)
	}
}

func TestStalledPostCopyChecksumHeadFailsAtChecksumTimeout(t *testing.T) {
	const metadata = 2 * time.Second
	const checksum = 250 * time.Millisecond
	body := []byte("hello rta")
	sum := adlerHex(body)
	srv := fakestorage.New(t,
		fakestorage.WithFile("/src/f", body),
		fakestorage.WithDir("/dst"),
		fakestorage.Copy("/dst/f", fakestorage.Store("/dst/f", body), fakestorage.Created()),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/dst/f",
			Steps: []fakestorage.Step{
				fakestorage.Status(http.StatusNotFound, ""),
				fakestorage.Stall(),
			},
		}),
	)
	eng := engineWithTimeouts(t, srv, metadata, checksum)
	job := readyJob(srv.URL+"/src/f", srv.URL+"/dst/f", body, msg.ChecksumTarget, sum)
	start := time.Now()
	rep := mustTransfer(t, eng, job)
	elapsed := time.Since(start)
	assertTransferError(t, rep, msg.ScopeDestination, msg.PhaseFinalization, "ETIMEDOUT", true, "")
	if elapsed < checksum {
		t.Fatalf("stalled checksum HEAD returned in %s, want at least %s", elapsed, checksum)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("stalled checksum HEAD held the transfer for %s, want about %s", elapsed, checksum)
	}
}

func engineWithMetadataTimeout(t *testing.T, srv *fakestorage.Server, limit time.Duration) *tpc.Engine {
	t.Helper()
	return engineWithTimeouts(t, srv, limit, 0)
}

func engineWithTimeouts(t *testing.T, srv *fakestorage.Server, metadata, checksum time.Duration) *tpc.Engine {
	t.Helper()
	pool := x509.NewCertPool()
	if cert := srv.Certificate(); cert != nil {
		pool.AddCert(cert)
	}
	base := &http.Transport{
		ForceAttemptHTTP2: false,
		TLSNextProto:      map[string]func(string, *tls.Conn) http.RoundTripper{},
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		},
	}
	t.Cleanup(base.CloseIdleConnections)
	client := &http.Client{
		Transport: base,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	opts := []tpc.Option{tpc.WithMetadataTimeout(metadata)}
	if checksum > 0 {
		opts = append(opts, tpc.WithChecksumTimeout(checksum))
	}
	eng, err := tpc.New(client, quietTimeouts(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return eng
}
