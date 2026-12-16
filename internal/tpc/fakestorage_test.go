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
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
	"github.com/dynamic-entropy/rta/test/fakestorage"
)

// TestFakeStorageCopy is the harness the COPY engine tests use: script a
// 202, read the marker stream, and parse it with perfmarker.
func TestFakeStorageCopy(t *testing.T) {
	const remote = "tcp:[2001:db8::1]:8443"
	srv := fakestorage.New(t, fakestorage.Copy("/dst",
		fakestorage.Header("X-Performed-By", "fakestorage"),
		fakestorage.Accepted(),
		fakestorage.Markers(0,
			fakestorage.Marker{Time: time.Unix(100, 0), Bytes: 10, Remote: remote},
			fakestorage.Marker{Time: time.Unix(101, 0), Bytes: 25, Remote: remote},
		),
		fakestorage.Success(),
	))

	req, err := http.NewRequestWithContext(t.Context(), fakestorage.MethodCopy, srv.URL+"/dst", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer dest")
	req.Header.Set("Source", "https://source.example/file")
	req.Header.Set("Credential", "none")
	req.Header.Set("Overwrite", "T")
	resp, err := srv.Client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close body: %v", err)
		}
	}()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if resp.Header.Get("X-Performed-By") != "fakestorage" {
		t.Fatalf("header %q", resp.Header.Get("X-Performed-By"))
	}
	var events []perfmarker.Progress
	out, err := perfmarker.Parse(resp.Body, func(p perfmarker.Progress) {
		events = append(events, p)
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != perfmarker.StatusSuccess || out.Bytes != 25 || out.IP != perfmarker.IPv6 {
		t.Fatalf("outcome %+v", out)
	}
	if len(events) != 2 || events[0].Bytes != 10 || events[1].Bytes != 25 {
		t.Fatalf("events %+v", events)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatal(err)
	}
	got := srv.Requests()
	if len(got) != 1 || got[0].Header.Get("Source") != "https://source.example/file" || got[0].Header.Get("Credential") != "none" {
		t.Fatalf("request %+v", got)
	}
}
