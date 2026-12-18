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
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

func TestXRootDPerfMarkers(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	// Pull through the rate-limited proxy so the 202 body carries
	// more than a zero-byte marker. Push is the direct server stream.
	body := bytes.Repeat([]byte("perf-marker\n"), 16<<10)
	pull := h.capture(ctx, t, body, false, true)
	push := h.capture(ctx, t, body, true, false)
	assertMarkerStream(t, "pull", pull, true)
	assertMarkerStream(t, "push", push, false)
	if dir := os.Getenv("RTA_IT_CAPTURE"); dir != "" {
		writeGolden(t, dir, "xrootd-5.9.9-pull", pull)
		writeGolden(t, dir, "xrootd-5.9.9-push", push)
	}
}

func (h *harness) capture(ctx context.Context, t *testing.T, body []byte, push, slow bool) []byte {
	t.Helper()
	name := newID(t)
	srcTok := h.token(ctx)
	dstTok := h.token(ctx)
	origin := h.env.xrdA + "/data/" + name
	src := origin
	if slow {
		src = h.env.slow + "/data/" + name
	}
	dst := h.env.xrdB + "/data/" + name
	h.put(ctx, origin, srcTok, body)
	var (
		target, passive string
		active, other   string
	)
	if push {
		target, passive = src, dst
		active, other = srcTok, dstTok
	} else {
		target, passive = dst, src
		active, other = dstTok, srcTok
	}
	stream, status := h.tpc(ctx, t, target, passive, active, other, push)
	if status != http.StatusAccepted && status != http.StatusCreated && status != http.StatusNoContent {
		t.Fatalf("COPY status %d body %q", status, clip(stream))
	}
	return stream
}

func (h *harness) tpc(ctx context.Context, t *testing.T, target, passive, active, other string, push bool) ([]byte, int) {
	t.Helper()
	var last []byte
	status := 0
	for hop := 0; hop < 10; hop++ {
		req, err := http.NewRequestWithContext(ctx, "COPY", target, nil)
		if err != nil {
			t.Fatal(err)
		}
		if push {
			req.Header.Set("Destination", passive)
		} else {
			req.Header.Set("Source", passive)
		}
		req.Header.Set("Credential", "none")
		req.Header.Set("Overwrite", "T")
		req.Header["Authorization"] = []string{"Bearer " + active}
		req.Header["TransferHeaderAuthorization"] = []string{"Bearer " + other}
		req.Header["RequireChecksumVerification"] = []string{"false"}
		req.Header["SciTag"] = []string{"2753"}
		resp, err := h.http.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		last, err = io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		status = resp.StatusCode
		if status != http.StatusTemporaryRedirect && status != http.StatusFound && status != http.StatusMovedPermanently && status != http.StatusPermanentRedirect {
			return last, status
		}
		loc := resp.Header.Get("Location")
		if loc == "" || !strings.HasPrefix(loc, "https://") {
			t.Fatalf("redirect %d location %q", status, loc)
		}
		target = loc
	}
	t.Fatal("too many COPY redirects")
	return last, status
}

func assertMarkerStream(t *testing.T, label string, body []byte, wantConn bool) {
	t.Helper()
	if !bytes.Contains(body, []byte("Perf Marker")) || !bytes.Contains(bytes.ToLower(body), []byte("success")) {
		t.Fatalf("%s stream is not an XRootD perf-marker body:\n%s", label, clip(body))
	}
	var events []perfmarker.Progress
	out, err := perfmarker.Parse(bytes.NewReader(body), func(p perfmarker.Progress) {
		events = append(events, p)
	})
	if err != nil {
		t.Fatalf("%s parse: %v\n%s", label, err, clip(body))
	}
	if out.Status != perfmarker.StatusSuccess {
		t.Fatalf("%s status %s message %s", label, out.Status, out.Message)
	}
	if len(events) == 0 {
		t.Fatalf("%s stream has no marker blocks\n%s", label, clip(body))
	}
	if wantConn && !bytes.Contains(body, []byte("RemoteConnections:")) {
		t.Fatalf("%s stream has no RemoteConnections line\n%s", label, clip(body))
	}
}

func writeGolden(t *testing.T, dir, name string, body []byte) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".stream"), body, 0o644); err != nil {
		t.Fatal(err)
	}
	var events []perfmarker.Progress
	out, err := perfmarker.Parse(bytes.NewReader(body), func(p perfmarker.Progress) {
		events = append(events, p)
	})
	if err != nil {
		t.Fatal(err)
	}
	type ev struct {
		Unix  int64  `json:"unix"`
		Bytes int64  `json:"bytes"`
		IP    string `json:"ip"`
	}
	doc := struct {
		Status  string `json:"status"`
		Message string `json:"message"`
		Bytes   int64  `json:"bytes"`
		IP      string `json:"ip"`
		Events  []ev   `json:"events"`
	}{
		Status:  string(out.Status),
		Message: out.Message,
		Bytes:   out.Bytes,
		IP:      string(out.IP),
	}
	for _, e := range events {
		doc.Events = append(doc.Events, ev{Unix: e.Time.Unix(), Bytes: e.Bytes, IP: string(e.IP)})
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(filepath.Join(dir, name+".json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func clip(b []byte) string {
	if len(b) > 800 {
		b = b[:800]
	}
	return string(b)
}
