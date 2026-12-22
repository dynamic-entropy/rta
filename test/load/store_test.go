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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFastCopyMarker(t *testing.T) {
	s := newCopyStore(time.Second)
	srv := httptest.NewUnstartedServer(s.handler())
	srv.EnableHTTP2 = false
	srv.Start()
	t.Cleanup(srv.Close)
	req, err := http.NewRequestWithContext(t.Context(), "COPY", srv.URL+"/fast/a", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusAccepted || !strings.Contains(string(body), "success: Created") || !strings.Contains(string(body), "Perf Marker") {
		t.Fatalf("status %d body %s", resp.StatusCode, body)
	}
}

func TestHoldUntilRelease(t *testing.T) {
	s := newCopyStore(20 * time.Millisecond)
	srv := httptest.NewUnstartedServer(s.handler())
	srv.EnableHTTP2 = false
	srv.Start()
	t.Cleanup(srv.Close)
	req, err := http.NewRequestWithContext(t.Context(), "COPY", srv.URL+"/hold/a", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	buf := make([]byte, 64)
	if _, err := resp.Body.Read(buf); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if s.active.Load() != 1 {
		t.Fatalf("active %d", s.active.Load())
	}
	s.releaseAll()
	rest, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(buf)+string(rest), "success: Created") {
		t.Fatalf("body %s %s", buf, rest)
	}
}
