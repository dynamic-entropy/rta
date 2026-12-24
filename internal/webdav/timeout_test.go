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

package webdav_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/webdav"
)

func TestStalledHeadHonorsMetadataTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	c, err := webdav.New(srv.Client(), webdav.WithMetadataTimeout(limit))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = c.Head(t.Context(), srv.URL+"/file", "tok")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("stalled HEAD succeeded")
	}
	var se *webdav.Error
	if !errors.As(err, &se) || se.Code != webdav.CodeETIMEDOUT || !se.Recoverable {
		t.Fatalf("error = %v, want recoverable ETIMEDOUT", err)
	}
	if elapsed < limit {
		t.Fatalf("stalled HEAD returned in %s, want at least %s", elapsed, limit)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stalled HEAD held the request for %s, want about %s", elapsed, limit)
	}
}

func TestDigestHeadKeepsCallerDeadline(t *testing.T) {
	const limit = 200 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(400 * time.Millisecond)
		w.Header().Set("Digest", "adler32=00000001")
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	c, err := webdav.New(srv.Client(), webdav.WithMetadataTimeout(limit))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	meta, err := c.Head(t.Context(), srv.URL+"/file", "tok", "adler32")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("checksum HEAD failed after %s: %v", elapsed, err)
	}
	if meta == nil || !meta.Exists {
		t.Fatalf("meta %+v", meta)
	}
	if elapsed < 400*time.Millisecond {
		t.Fatalf("checksum HEAD returned in %s, want the delayed answer", elapsed)
	}
}

func TestStalledDigestHeadHonorsChecksumTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	c, err := webdav.New(srv.Client(), webdav.WithMetadataTimeout(limit), webdav.WithChecksumTimeout(limit))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = c.Head(t.Context(), srv.URL+"/file", "tok", "adler32")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("stalled checksum HEAD succeeded")
	}
	var se *webdav.Error
	if !errors.As(err, &se) || se.Code != webdav.CodeETIMEDOUT || !se.Recoverable {
		t.Fatalf("error = %v, want recoverable ETIMEDOUT", err)
	}
	if elapsed < limit {
		t.Fatalf("stalled checksum HEAD returned in %s, want at least %s", elapsed, limit)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stalled checksum HEAD held the request for %s, want about %s", elapsed, limit)
	}
}

func TestDigestHeadMayWaitLongerThanMetadataTimeout(t *testing.T) {
	const metadata = 200 * time.Millisecond
	const checksum = 800 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(400 * time.Millisecond)
		w.Header().Set("Digest", "adler32=00000001")
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	c, err := webdav.New(srv.Client(), webdav.WithMetadataTimeout(metadata), webdav.WithChecksumTimeout(checksum))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	meta, err := c.Head(t.Context(), srv.URL+"/file", "tok", "adler32")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("checksum HEAD failed after %s: %v", elapsed, err)
	}
	if meta == nil || !meta.Exists {
		t.Fatalf("meta %+v", meta)
	}
	if elapsed < 400*time.Millisecond {
		t.Fatalf("checksum HEAD returned in %s, want the delayed answer", elapsed)
	}
}

func TestCopyDoIgnoresMetadataTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(400 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(srv.Close)

	c, err := webdav.New(srv.Client(), webdav.WithMetadataTimeout(limit))
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "COPY", srv.URL+"/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	resp, err := c.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("COPY failed after %s: %v", elapsed, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if elapsed < 400*time.Millisecond {
		t.Fatalf("COPY returned in %s, want the delayed answer", elapsed)
	}
}

func TestStalledDeleteHonorsMetadataTimeout(t *testing.T) {
	const limit = 200 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	c, err := webdav.New(srv.Client(), webdav.WithMetadataTimeout(limit))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = c.Delete(t.Context(), srv.URL+"/file", "tok")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("stalled DELETE succeeded")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stalled DELETE held the request for %s, want about %s", elapsed, limit)
	}
}
