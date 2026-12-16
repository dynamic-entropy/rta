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

package msg

import (
	"bytes"
	"testing"
	"time"
)

func TestTransferResultExampleRoundTrip(t *testing.T) {
	t.Parallel()
	result, encoded := stableRoundTrip(t, example(t, "transfer_result.json"), ParseTransferResult)
	if result.State != StatusDone || result.AgentID != "rta-7f9c-2" || result.Delivery != 1 {
		t.Fatalf("identity %+v", result)
	}
	if result.IPVersion != ObservedV6 || result.CopyModeUsed != CopyPull {
		t.Fatalf("mode %s ip %s", result.CopyModeUsed, result.IPVersion)
	}
	if result.Bytes != 1234567890 || result.AvgThroughputBps != 412000000 {
		t.Fatalf("bytes %d rate %d", result.Bytes, result.AvgThroughputBps)
	}
	if result.Checksum == nil || result.Checksum.Algo != "adler32" || result.Checksum.Source != "0a1b2c3d" || result.Checksum.Destination != "0a1b2c3d" {
		t.Fatalf("checksum %+v", result.Checksum)
	}
	if result.Error != nil || result.DstFile != nil {
		t.Fatal("success result carried an error")
	}
	submitted := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	if !result.SubmittedAt.Equal(submitted) || result.FinishedAt.Before(result.StartedAt) {
		t.Fatalf("times %s %s %s", result.SubmittedAt, result.StartedAt, result.FinishedAt)
	}
	if !bytes.Contains(encoded, []byte(`"error":null`)) || !bytes.Contains(encoded, []byte(`"dst_file":null`)) {
		t.Fatalf("nulls dropped: %s", encoded)
	}
}

func TestTransferResultFailureExampleRoundTrip(t *testing.T) {
	t.Parallel()
	result, encoded := stableRoundTrip(t, example(t, "transfer_result_failed.json"), ParseTransferResult)
	if result.State != StatusFailed || result.Error == nil || result.DstFile == nil {
		t.Fatalf("failure shape %+v", result)
	}
	errInfo := result.Error
	if errInfo.Scope != ScopeDestination || errInfo.Phase != PhasePreparation || errInfo.Code != CodeEEXIST {
		t.Fatalf("error %+v", errInfo)
	}
	if errInfo.HTTPStatus != 412 || errInfo.Recoverable {
		t.Fatalf("status %d recoverable %v", errInfo.HTTPStatus, errInfo.Recoverable)
	}
	const want = "DESTINATION [17] Destination file exists and overwrite is not enabled"
	if errInfo.Message != want {
		t.Fatalf("message %q", errInfo.Message)
	}
	if result.DstFile.Size != 1234567890 || result.DstFile.ChecksumType != "adler32" || result.DstFile.ChecksumValue != "0a1b2c3d" {
		t.Fatalf("dst file %+v", result.DstFile)
	}
	if result.IPVersion != "" || bytes.Contains(encoded, []byte("ip_version")) {
		t.Fatalf("ip version leaked: %s", result.IPVersion)
	}
	if result.Checksum != nil {
		t.Fatal("checksum was set")
	}
}

func TestTransferResultCanceled(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_result.json"), func(obj map[string]any) {
		obj["state"] = "CANCELED"
		delete(obj, "source_url_used")
		delete(obj, "copy_mode_used")
		delete(obj, "ip_version")
		obj["bytes"] = 0
		obj["avg_throughput_bps"] = 0
		obj["checksum"] = nil
	})
	result, err := ParseTransferResult(data)
	if err != nil {
		t.Fatal(err)
	}
	if result.State != StatusCanceled || result.Error != nil || result.SourceURLUsed != "" {
		t.Fatalf("%+v", result)
	}
}

func TestNewTransferResultDefaultsAndIsolation(t *testing.T) {
	t.Parallel()
	result, err := ParseTransferResult(example(t, "transfer_result_failed.json"))
	if err != nil {
		t.Fatal(err)
	}
	result.Version = 0
	out, err := NewTransferResult(result, []string{result.SourceURLUsed})
	if err != nil {
		t.Fatal(err)
	}
	if result.Version != 0 {
		t.Fatal("constructor modified the caller")
	}
	if out.Version != Version {
		t.Fatalf("version %d", out.Version)
	}
	out.Error.Message = "changed"
	out.DstFile.ChecksumValue = "ffff"
	if result.Error.Message == "changed" || result.DstFile.ChecksumValue == "ffff" {
		t.Fatal("nested result values are aliased")
	}
}

func TestTransferResultRejectsInvalid(t *testing.T) {
	t.Parallel()
	ok := example(t, "transfer_result.json")
	failed := example(t, "transfer_result_failed.json")
	cases := []struct {
		name   string
		base   []byte
		raw    string
		mutate func(map[string]any)
		field  string
	}{
		{name: "missing transfer id", base: ok, mutate: func(obj map[string]any) { delete(obj, "transfer_id") }, field: "transfer_id"},
		{name: "agent id leading dot", base: ok, mutate: func(obj map[string]any) { obj["agent_id"] = ".rta" }, field: "agent_id"},
		{name: "agent id space", base: ok, mutate: func(obj map[string]any) { obj["agent_id"] = "rta 1" }, field: "agent_id"},
		{name: "bad state", base: ok, mutate: func(obj map[string]any) { obj["state"] = "DONE " }, field: "state"},
		{name: "british spelling", base: ok, mutate: func(obj map[string]any) { obj["state"] = "CANCELLED" }, field: "state"},
		{name: "lower state", base: ok, mutate: func(obj map[string]any) { obj["state"] = "done" }, field: "state"},
		{name: "done with error", base: failed, mutate: func(obj map[string]any) { obj["state"] = "DONE" }, field: "error"},
		{name: "done without source", base: ok, mutate: func(obj map[string]any) { delete(obj, "source_url_used") }, field: "source_url_used"},
		{name: "done with http source", base: ok, mutate: func(obj map[string]any) { obj["source_url_used"] = "http://se1.example/file" }, field: "source_url_used"},
		{name: "done with empty source", base: ok, mutate: func(obj map[string]any) { obj["source_url_used"] = "" }, field: "source_url_used"},
		{name: "bad copy mode used", base: ok, mutate: func(obj map[string]any) { obj["copy_mode_used"] = "stream" }, field: "copy_mode_used"},
		{name: "bad ip version", base: ok, mutate: func(obj map[string]any) { obj["ip_version"] = "v6" }, field: "ip_version"},
		{name: "ip version case", base: ok, mutate: func(obj map[string]any) { obj["ip_version"] = "IPv6" }, field: "ip_version"},
		{name: "empty ip version", base: ok, mutate: func(obj map[string]any) { obj["ip_version"] = "" }, field: "ip_version"},
		{name: "started before submitted", base: ok, mutate: func(obj map[string]any) { obj["started_at"] = "2026-11-27T08:59:59Z" }, field: "started_at"},
		{name: "finished before started", base: ok, mutate: func(obj map[string]any) { obj["finished_at"] = "2026-11-27T09:00:00Z" }, field: "finished_at"},
		{name: "negative bytes", base: ok, mutate: func(obj map[string]any) { obj["bytes"] = -1 }, field: "bytes"},
		{name: "negative throughput", base: ok, mutate: func(obj map[string]any) { obj["avg_throughput_bps"] = -1 }, field: "avg_throughput_bps"},
		{name: "failed without error", base: ok, mutate: func(obj map[string]any) { obj["state"] = "FAILED" }, field: "error"},
		{name: "eexist without dst file", base: failed, mutate: func(obj map[string]any) { obj["dst_file"] = nil }, field: "dst_file"},
		{name: "bad scope", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["scope"] = "AGENT" }, field: "error.scope"},
		{name: "bad phase", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["phase"] = "COPY" }, field: "error.phase"},
		{name: "lowercase code", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["code"] = "eexist" }, field: "error.code"},
		{name: "code with space", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["code"] = "NO SPACE" }, field: "error.code"},
		{name: "http status 99", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["http_status"] = 99 }, field: "error.http_status"},
		{name: "http status 600", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["http_status"] = 600 }, field: "error.http_status"},
		{name: "http status zero", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["http_status"] = 0 }, field: "error.http_status"},
		{name: "missing recoverable", base: failed, mutate: func(obj map[string]any) { delete(obj["error"].(map[string]any), "recoverable") }, field: "error.recoverable"},
		{name: "empty message", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["message"] = "" }, field: "error.message"},
		{name: "bad dst checksum", base: failed, mutate: func(obj map[string]any) { obj["dst_file"].(map[string]any)["checksum_value"] = "zz" }, field: "dst_file.checksum_value"},
		{name: "negative dst size", base: failed, mutate: func(obj map[string]any) { obj["dst_file"].(map[string]any)["size"] = -1 }, field: "dst_file.size"},
		{name: "bad checksum algo", base: ok, mutate: func(obj map[string]any) { obj["checksum"].(map[string]any)["algo"] = "Adler32" }, field: "checksum.algo"},
		{name: "v two", base: ok, mutate: func(obj map[string]any) { obj["v"] = 2 }, field: "v"},
		{name: "null body", raw: `null`},
		{name: "missing metadata", base: ok, mutate: func(obj map[string]any) { delete(obj, "metadata") }, field: "metadata"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.raw)
			if tc.mutate != nil {
				data = mutate(t, tc.base, tc.mutate)
			}
			_, err := ParseTransferResult(data)
			if tc.field == "" {
				requireError(t, err)
				return
			}
			requireValidation(t, err, tc.field)
		})
	}
}

func TestTransferResultAcceptsFQDNAgentID(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_result.json"), func(obj map[string]any) {
		obj["agent_id"] = "rta-01.cern.ch"
	})
	result, err := ParseTransferResult(data)
	if err != nil {
		t.Fatal(err)
	}
	if result.AgentID != "rta-01.cern.ch" {
		t.Fatalf("agent id %q", result.AgentID)
	}
	again, err := NewTransferResult(result, []string{result.SourceURLUsed})
	if err != nil {
		t.Fatal(err)
	}
	if again.AgentID != "rta-01.cern.ch" {
		t.Fatalf("copied agent id %q", again.AgentID)
	}
}

func TestTransferResultAcceptsEqualTimestampsAndTokenError(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_result.json"), func(obj map[string]any) {
		obj["state"] = "FAILED"
		delete(obj, "source_url_used")
		delete(obj, "copy_mode_used")
		delete(obj, "ip_version")
		obj["checksum"] = nil
		obj["started_at"] = obj["submitted_at"]
		obj["finished_at"] = obj["submitted_at"]
		obj["bytes"] = 0
		obj["avg_throughput_bps"] = 0
		obj["error"] = map[string]any{
			"scope":       "TRANSFER",
			"phase":       "PREPARATION",
			"code":        CodeTokenExpired,
			"recoverable": true,
			"message":     "TRANSFER [TOKEN_EXPIRED] token was too short",
		}
	})
	result, err := ParseTransferResult(data)
	if err != nil {
		t.Fatal(err)
	}
	if result.Error.Code != CodeTokenExpired || !result.Error.Recoverable || result.Error.HTTPStatus != 0 {
		t.Fatalf("%+v", result.Error)
	}
	encoded := mustMarshal(t, result)
	if bytes.Contains(encoded, []byte("http_status")) {
		t.Fatalf("zero http status was encoded: %s", encoded)
	}
}

func TestTransferResultIgnoresUnknownFields(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_result.json"), func(obj map[string]any) {
		obj["monit"] = true
	})
	result, err := ParseTransferResult(data)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(mustMarshal(t, result), []byte("monit")) {
		t.Fatal("unknown field leaked")
	}
}

func FuzzParseTransferResult(f *testing.F) {
	f.Add(example(f, "transfer_result.json"))
	f.Add(example(f, "transfer_result_failed.json"))
	f.Fuzz(func(t *testing.T, data []byte) {
		result, err := ParseTransferResult(data)
		if err != nil {
			return
		}
		encoded, err := Encode(result)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseTransferResult(encoded); err != nil {
			t.Fatal(err)
		}
	})
}
