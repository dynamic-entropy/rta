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

package perfmarker_test

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

//go:embed testdata
var golden embed.FS

func TestGoldenStreams(t *testing.T) {
	matches, err := fs.Glob(golden, "testdata/*.stream")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) == 0 {
		t.Fatal("no golden streams")
	}
	for _, streamPath := range matches {
		t.Run(strings.TrimPrefix(streamPath, "testdata/"), func(t *testing.T) {
			body, err := golden.ReadFile(streamPath)
			if err != nil {
				t.Fatal(err)
			}
			var want goldenFile
			wantPath := strings.TrimSuffix(streamPath, ".stream") + ".json"
			raw, err := golden.ReadFile(wantPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}
			assertParse(t, body, want)
		})
	}
}

func TestCRLFMatchesLF(t *testing.T) {
	body, err := golden.ReadFile("testdata/dcache.stream")
	if err != nil {
		t.Fatal(err)
	}
	lf := parseAll(t, body)
	crlf := parseAll(t, bytes.ReplaceAll(body, []byte("\n"), []byte("\r\n")))
	if lf.outcome != crlf.outcome || len(lf.events) != len(crlf.events) {
		t.Fatalf("CRLF %+v events %d, LF %+v events %d", crlf.outcome, len(crlf.events), lf.outcome, len(lf.events))
	}
	for i := range lf.events {
		if lf.events[i] != crlf.events[i] {
			t.Fatalf("event %d CRLF %+v, LF %+v", i, crlf.events[i], lf.events[i])
		}
	}
}

func TestReadmeTabs(t *testing.T) {
	// src/XrdHttpTpc/README.md indents the example with tabs. davix skips
	// leading whitespace, and so does Parse.
	body := "Perf Marker\n" +
		"\tTimestamp: 1360578938\n" +
		"\tStripe Index: 0\n" +
		"\tStripe Bytes Transferred: 49397760\n" +
		"\tTotal Stripe Count: 1\n" +
		"End\n" +
		"success: Created\n"
	got := parseAll(t, []byte(body))
	if got.outcome.Status != perfmarker.StatusSuccess || got.outcome.Bytes != 49397760 {
		t.Fatalf("outcome %+v", got.outcome)
	}
	if len(got.events) != 1 || got.events[0].Bytes != 49397760 {
		t.Fatalf("events %+v", got.events)
	}
}

func TestStripesSumAndReplace(t *testing.T) {
	body := "" +
		"Perf Marker\nTimestamp: 100\nStripe Index: 0\nStripe Bytes Transferred: 10\nTotal Stripe Count: 2\nEnd\n" +
		"Perf Marker\nTimestamp: 101\nStripe Index: 1\nStripe Bytes Transferred: 7\nTotal Stripe Count: 2\nEnd\n" +
		"Perf Marker\nTimestamp: 102\nStripe Index: 0\nStripe Bytes Transferred: 40\nTotal Stripe Count: 2\nEnd\n" +
		"Perf Marker\nTimestamp: 103\nStripe Index: 0\nStripe Bytes Transferred: 41\nTotal Stripe Count: 1\nEnd\n" +
		"success: Created\n"
	got := parseAll(t, []byte(body))
	want := []int64{10, 17, 47, 41}
	if len(got.events) != len(want) {
		t.Fatalf("events %+v", got.events)
	}
	for i, bytes := range want {
		if got.events[i].Bytes != bytes {
			t.Fatalf("event %d bytes %d, want %d", i, got.events[i].Bytes, bytes)
		}
	}
	if got.outcome.Bytes != 41 {
		t.Fatalf("outcome bytes %d", got.outcome.Bytes)
	}
}

func TestFailureMessageVerbatim(t *testing.T) {
	const msg = `Remote side failed with status code 404; error message: "no such file"`
	cases := []struct {
		line    string
		status  perfmarker.Status
		message string
	}{
		{"failure: " + msg, perfmarker.StatusFailure, msg},
		{"Failed: disk full", perfmarker.StatusFailure, "disk full"},
		{"failed: no space", perfmarker.StatusFailure, "no space"},
		{"FAILURE:Boom", perfmarker.StatusFailure, "Boom"},
		{"aborted: Transfer took too long.", perfmarker.StatusAborted, "Transfer took too long."},
		{"aborted:", perfmarker.StatusAborted, ""},
		{"Success", perfmarker.StatusSuccess, ""},
		{"success: Created", perfmarker.StatusSuccess, ""},
		{"success Created", perfmarker.StatusSuccess, ""},
		{"success : Created", perfmarker.StatusSuccess, ""},
		{"success :", perfmarker.StatusSuccess, ""},
		{"SUCCESS\tCreated", perfmarker.StatusSuccess, ""},
		{"failure disk full", perfmarker.StatusFailure, "disk full"},
		{"failure : disk full", perfmarker.StatusFailure, "disk full"},
		{"  failure\tdisk full  ", perfmarker.StatusFailure, "disk full"},
		{"aborted Transfer took too long.", perfmarker.StatusAborted, "Transfer took too long."},
		{"aborted : Transfer took too long.", perfmarker.StatusAborted, "Transfer took too long."},
	}
	for _, tc := range cases {
		t.Run(tc.line, func(t *testing.T) {
			got := parseAll(t, []byte(tc.line+"\n"))
			if got.outcome.Status != tc.status || got.outcome.Message != tc.message {
				t.Fatalf("status %q message %q", got.outcome.Status, got.outcome.Message)
			}
		})
	}
}

func TestIPv4Mapped(t *testing.T) {
	body := "Perf Marker\n" +
		"Timestamp: 10\n" +
		"Stripe Index: 0\n" +
		"Stripe Bytes Transferred: 1\n" +
		"Total Stripe Count: 1\n" +
		"RemoteConnections: tcp:[::ffff:192.0.2.128]:443\n" +
		"End\n" +
		"success: Created\n"
	got := parseAll(t, []byte(body))
	if got.outcome.IP != perfmarker.IPv4 {
		t.Fatalf("ip %q", got.outcome.IP)
	}
}

func TestTruncated(t *testing.T) {
	cases := []string{
		"",
		"Perf Marker\n",
		"Perf Marker\nTimestamp: 1\nEnd\n",
		"successful copy\n",
		"successCreated\n",
	}
	for _, body := range cases {
		t.Run(body, func(t *testing.T) {
			_, err := perfmarker.Parse(strings.NewReader(body), nil)
			if !errors.Is(err, perfmarker.ErrTruncated) {
				t.Fatalf("err %v", err)
			}
		})
	}
}

func TestLineLength(t *testing.T) {
	ok := strings.Repeat("x", perfmarker.MaxLineLength) + "\nsuccess: Created\n"
	if _, err := perfmarker.Parse(strings.NewReader(ok), nil); err != nil {
		t.Fatalf("max line: %v", err)
	}
	over := strings.Repeat("x", perfmarker.MaxLineLength+1) + "\nsuccess: Created\n"
	_, err := perfmarker.Parse(strings.NewReader(over), nil)
	if !errors.Is(err, perfmarker.ErrLineTooLong) {
		t.Fatalf("err %v", err)
	}
}

func TestSplitReads(t *testing.T) {
	body, err := golden.ReadFile("testdata/dcache.stream")
	if err != nil {
		t.Fatal(err)
	}
	want := parseAll(t, body)
	for _, n := range []int{1, 2, 3, 7, 64} {
		var events []perfmarker.Progress
		out, err := perfmarker.Parse(&chunkReader{data: body, n: n}, func(p perfmarker.Progress) {
			events = append(events, p)
		})
		if err != nil {
			t.Fatalf("chunk %d: %v", n, err)
		}
		got := parsed{outcome: out, events: events}
		if got.outcome != want.outcome || len(got.events) != len(want.events) {
			t.Fatalf("chunk %d outcome %+v events %+v", n, got.outcome, got.events)
		}
		for i := range want.events {
			if got.events[i] != want.events[i] {
				t.Fatalf("chunk %d event %d %+v", n, i, got.events[i])
			}
		}
	}
}

func TestTerminalWithoutNewline(t *testing.T) {
	body, err := golden.ReadFile("testdata/storm.stream")
	if err != nil {
		t.Fatal(err)
	}
	body = bytes.TrimSuffix(body, []byte("\n"))
	got := parseAll(t, body)
	if got.outcome.Status != perfmarker.StatusSuccess || got.outcome.Bytes != 900 {
		t.Fatalf("outcome %+v", got.outcome)
	}
}

func TestStripeCountCap(t *testing.T) {
	body := "Perf Marker\nTimestamp: 1\nStripe Index: 0\nStripe Bytes Transferred: 5\nTotal Stripe Count: 1\nEnd\n" +
		"Perf Marker\nTimestamp: 2\nStripe Index: 0\nStripe Bytes Transferred: 9\nTotal Stripe Count: 8193\nEnd\n" +
		"success: Created\n"
	got := parseAll(t, []byte(body))
	if got.outcome.Bytes != 5 || len(got.events) != 2 || got.events[1].Bytes != 5 {
		t.Fatalf("outcome %+v events %+v", got.outcome, got.events)
	}
	if !got.events[1].Time.Equal(time.Unix(2, 0)) {
		t.Fatalf("time %s", got.events[1].Time)
	}
}

func TestBadConnectionKeepsIP(t *testing.T) {
	body := "Perf Marker\nTimestamp: 1\nStripe Index: 0\nStripe Bytes Transferred: 1\nTotal Stripe Count: 1\nRemoteConnections: tcp:10.0.0.1:9\nEnd\n" +
		"Perf Marker\nTimestamp: 2\nStripe Index: 0\nStripe Bytes Transferred: 2\nTotal Stripe Count: 1\nRemoteConnections: tcp:not-an-ip:9\nEnd\n" +
		"success: Created\n"
	got := parseAll(t, []byte(body))
	if got.outcome.IP != perfmarker.IPv4 || got.events[1].IP != perfmarker.IPv4 {
		t.Fatalf("outcome %+v events %+v", got.outcome, got.events)
	}
}

func TestStripeSumSaturates(t *testing.T) {
	body := fmt.Sprintf(
		"Perf Marker\nTimestamp: 1\nStripe Index: 0\nStripe Bytes Transferred: %d\nTotal Stripe Count: 2\nEnd\n"+
			"Perf Marker\nTimestamp: 2\nStripe Index: 1\nStripe Bytes Transferred: %d\nTotal Stripe Count: 2\nEnd\n"+
			"success: Created\n",
		int64(math.MaxInt64), int64(math.MaxInt64),
	)
	got := parseAll(t, []byte(body))
	if got.outcome.Bytes != math.MaxInt64 || len(got.events) != 2 || got.events[1].Bytes != math.MaxInt64 {
		t.Fatalf("outcome %+v events %+v", got.outcome, got.events)
	}
}

func TestReadError(t *testing.T) {
	_, err := perfmarker.Parse(errReader{}, nil)
	if err == nil || errors.Is(err, perfmarker.ErrTruncated) {
		t.Fatalf("err %v", err)
	}
}

type goldenFile struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	Bytes   int64  `json:"bytes"`
	IP      string `json:"ip"`
	Events  []struct {
		Unix  int64  `json:"unix"`
		Bytes int64  `json:"bytes"`
		IP    string `json:"ip"`
	} `json:"events"`
}

type parsed struct {
	outcome perfmarker.Outcome
	events  []perfmarker.Progress
}

func assertParse(t *testing.T, body []byte, want goldenFile) {
	t.Helper()
	got := parseAll(t, body)
	if string(got.outcome.Status) != want.Status || got.outcome.Message != want.Message {
		t.Fatalf("status %q message %q", got.outcome.Status, got.outcome.Message)
	}
	if got.outcome.Bytes != want.Bytes || string(got.outcome.IP) != want.IP {
		t.Fatalf("bytes %d ip %q", got.outcome.Bytes, got.outcome.IP)
	}
	if len(got.events) != len(want.Events) {
		t.Fatalf("events %+v", got.events)
	}
	for i, ev := range want.Events {
		g := got.events[i]
		if !g.Time.Equal(time.Unix(ev.Unix, 0)) || g.Bytes != ev.Bytes || string(g.IP) != ev.IP {
			t.Fatalf("event %d %+v", i, g)
		}
	}
}

func parseAll(t *testing.T, body []byte) parsed {
	t.Helper()
	var events []perfmarker.Progress
	out, err := perfmarker.Parse(bytes.NewReader(body), func(p perfmarker.Progress) {
		events = append(events, p)
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return parsed{outcome: out, events: events}
}

type chunkReader struct {
	data []byte
	n    int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.data) == 0 {
		return 0, io.EOF
	}
	n := min(c.n, len(p), len(c.data))
	copy(p, c.data[:n])
	c.data = c.data[n:]
	return n, nil
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) {
	return 0, io.ErrUnexpectedEOF
}
