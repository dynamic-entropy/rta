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

package token

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

const (
	srcMarker = "src-marker-SHOULD-NOT-LEAK"
	dstMarker = "dst-marker-SHOULD-NOT-LEAK"
)

func TestRedactHandlerLogsJob(t *testing.T) {
	t.Parallel()
	job := exampleJob(t)
	job.Sources[0].Token = srcMarker
	job.Destination.Token = dstMarker
	// Metadata is opaque and is logged as-is by TransferJob.LogValue.
	// A bearer token parked there must still not reach the log line.
	job.Metadata = json.RawMessage(`{"comment":"Bearer ` + srcMarker + `","token":"` + dstMarker + `"}`)
	wire, err := msg.Encode(job)
	if err != nil {
		t.Fatal(err)
	}
	args := []any{
		"job", job,
		"wire", string(wire),
		"token", srcMarker,
		"authorization", "Bearer " + dstMarker,
		slog.Group("endpoint",
			slog.String("token", dstMarker),
			slog.String("url", job.Destination.URL),
		),
	}

	var plain bytes.Buffer
	slog.New(slog.NewJSONHandler(&plain, nil)).Info("pickup", args...)
	if !strings.Contains(plain.String(), srcMarker) || !strings.Contains(plain.String(), dstMarker) {
		t.Fatalf("plain handler did not leak the fixture:\n%s", plain.String())
	}

	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			var inner slog.Handler
			if format == "json" {
				inner = slog.NewJSONHandler(&buf, nil)
			} else {
				inner = slog.NewTextHandler(&buf, nil)
			}
			slog.New(Redact(inner)).Info("pickup", args...)
			out := buf.String()
			if strings.Contains(out, srcMarker) || strings.Contains(out, dstMarker) {
				t.Fatalf("token leaked:\n%s", out)
			}
			if !strings.Contains(out, "[redacted]") {
				t.Fatalf("redaction marker missing:\n%s", out)
			}
			if !strings.Contains(out, job.TransferID) || !strings.Contains(out, job.Destination.URL) {
				t.Fatalf("job fields were dropped:\n%s", out)
			}
			if strings.Contains(out, "!ERROR:") {
				t.Fatalf("log record failed to encode:\n%s", out)
			}
			if format == "json" {
				assertRedactedJSON(t, buf.Bytes(), job.TransferID)
			}
		})
	}
}

func TestRedactLeavesOrdinaryText(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	slog.New(Redact(slog.NewJSONHandler(&buf, nil))).Info(
		"picked up token job",
		"url", "davs://se.example/x",
		"token_margin", "300s",
	)
	out := buf.String()
	if !strings.Contains(out, "picked up token job") || !strings.Contains(out, "davs://se.example/x") || !strings.Contains(out, "300s") {
		t.Fatalf("ordinary fields changed:\n%s", out)
	}
	if strings.Contains(out, "[redacted]") {
		t.Fatalf("ordinary line was redacted:\n%s", out)
	}
}

func TestRedactWithAttrsAndMessage(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	log := slog.New(Redact(slog.NewJSONHandler(&buf, nil))).With(
		"token", srcMarker,
		slog.Group("hdr", slog.String("authorization", "Bearer "+dstMarker)),
	)
	log.Info("Bearer " + srcMarker)
	out := buf.String()
	if strings.Contains(out, srcMarker) || strings.Contains(out, dstMarker) {
		t.Fatalf("token leaked:\n%s", out)
	}
	if !strings.Contains(out, "[redacted]") {
		t.Fatalf("redaction marker missing:\n%s", out)
	}
}

func assertRedactedJSON(t *testing.T, line []byte, transferID string) {
	t.Helper()
	var rec map[string]json.RawMessage
	if err := json.Unmarshal(line, &rec); err != nil {
		t.Fatalf("log is not JSON: %v\n%s", err, line)
	}
	var jobObj map[string]json.RawMessage
	if err := json.Unmarshal(rec["job"], &jobObj); err != nil {
		t.Fatalf("job: %v\n%s", err, rec["job"])
	}
	var meta map[string]string
	if err := json.Unmarshal(jobObj["metadata"], &meta); err != nil {
		t.Fatalf("metadata: %v\n%s", err, jobObj["metadata"])
	}
	if meta["comment"] != "Bearer [redacted]" || meta["token"] != "[redacted]" {
		t.Fatalf("metadata = %#v", meta)
	}
	var wire string
	if err := json.Unmarshal(rec["wire"], &wire); err != nil {
		t.Fatalf("wire: %v", err)
	}
	if !json.Valid([]byte(wire)) || !strings.Contains(wire, transferID) {
		t.Fatalf("wire is not an intact job: %s", wire)
	}
	if !strings.Contains(wire, `"token":"[redacted]"`) {
		t.Fatalf("wire token was not redacted: %s", wire)
	}
}

func exampleJob(t *testing.T) *msg.TransferJob {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
	path := filepath.Join(dir, "schema", "v1", "examples", "transfer_job.json")
	data, err := os.ReadFile(path) //nolint:gosec // G304: path is the repo example, not user input
	if err != nil {
		t.Fatal(err)
	}
	job, err := msg.ParseTransferJob(data)
	if err != nil {
		t.Fatal(err)
	}
	return job
}
