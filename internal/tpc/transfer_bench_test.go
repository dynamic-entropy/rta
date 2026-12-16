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
	"encoding/binary"
	"encoding/hex"
	"hash/adler32"
	"net/http"
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

// BenchmarkTransferStrictCopy is the COPY alone. BenchmarkTransferPipeline
// is the same copy with the §2.4 steps (source checksum, existence,
// overwrite delete, destination checksum, and the size check).
func BenchmarkTransferStrictCopy(b *testing.B) {
	benchTransfer(b, true)
}

func BenchmarkTransferPipeline(b *testing.B) {
	benchTransfer(b, false)
}

func benchTransfer(b *testing.B, strict bool) {
	b.Helper()
	body := []byte("benchmark-payload-0123456789abcdef")
	sum := benchAdler(body)
	srv := fakestorage.New(b,
		fakestorage.WithFile("/src", body),
		fakestorage.WithFile("/dst", body),
		fakestorage.Route(fakestorage.Scenario{
			Method: fakestorage.MethodCopy,
			Path:   "/dst",
			Loop:   true,
			Steps:  []fakestorage.Step{fakestorage.Store("/dst", body), fakestorage.Created()},
		}),
	)
	eng := benchEngine(b)
	job := tpc.Job{
		Copy: tpc.Request{
			Mode:             msg.CopyPull,
			Source:           srv.URL + "/src",
			Destination:      srv.URL + "/dst",
			SourceToken:      "source-token",
			DestinationToken: "dest-token",
			Overwrite:        true,
			ChecksumMode:     msg.ChecksumBoth,
			Size:             int64(len(body)),
		},
		ChecksumAlgo:     "adler32",
		ExpectedChecksum: sum,
		CleanupOnFailure: true,
		StrictCopy:       strict,
	}
	if _, err := eng.Transfer(b.Context(), job); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		rep, err := eng.Transfer(b.Context(), job)
		if err != nil {
			b.Fatal(err)
		}
		if rep.Error != nil {
			b.Fatal(rep.Error.Message)
		}
	}
}

func benchEngine(b *testing.B) *tpc.Engine {
	b.Helper()
	base := &http.Transport{
		ForceAttemptHTTP2:   false,
		TLSNextProto:        map[string]func(string, *tls.Conn) http.RoundTripper{},
		MaxIdleConns:        8,
		MaxIdleConnsPerHost: 8,
	}
	b.Cleanup(base.CloseIdleConnections)
	client := &http.Client{
		Transport: base,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	eng, err := tpc.New(client, quietTimeouts())
	if err != nil {
		b.Fatal(err)
	}
	return eng
}

func benchAdler(body []byte) string {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], adler32.Checksum(body))
	return hex.EncodeToString(raw[:])
}
