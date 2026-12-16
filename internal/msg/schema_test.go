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
	"path/filepath"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

func TestSchemasValidateGoEncodedExamples(t *testing.T) {
	t.Parallel()
	cases := []struct {
		schema  string
		example string
		parse   func([]byte) (any, error)
	}{
		{"transfer_job.json", "transfer_job.json", asAny(ParseTransferJob)},
		{"transfer_result.json", "transfer_result.json", asAny(ParseTransferResult)},
		{"transfer_result.json", "transfer_result_failed.json", asAny(ParseTransferResult)},
		{"cancel.json", "cancel.json", asAny(ParseCancel)},
		{"token_request.json", "token_request.json", asAny(ParseTokenRequest)},
		{"token_reply.json", "token_reply.json", asAny(ParseTokenReply)},
		{"token_reply.json", "token_reply_error.json", asAny(ParseTokenReply)},
	}
	for _, tc := range cases {
		t.Run(tc.example, func(t *testing.T) {
			t.Parallel()
			sch := compileSchema(t, tc.schema)
			original := example(t, tc.example)
			validateInstance(t, sch, original)
			msg, err := tc.parse(original)
			if err != nil {
				t.Fatal(err)
			}
			validateInstance(t, sch, mustMarshal(t, msg))
		})
	}
}

func TestSchemaAndGoRejectJobContractBreaches(t *testing.T) {
	t.Parallel()
	sch := compileSchema(t, "transfer_job.json")
	base := example(t, "transfer_job.json")
	cases := []struct {
		name   string
		field  string
		mutate func(map[string]any)
	}{
		{
			name:  "missing transfer id",
			field: "transfer_id",
			mutate: func(obj map[string]any) {
				delete(obj, "transfer_id")
			},
		},
		{
			name:  "bad lane",
			field: "lane",
			mutate: func(obj map[string]any) {
				obj["lane"] = "urgent"
			},
		},
		{
			name:  "non https url",
			field: "sources[0].url",
			mutate: func(obj map[string]any) {
				jobSource(obj)["url"] = "http://se1.example/atlas/file"
			},
		},
		{
			name:  "dav url",
			field: "sources[0].url",
			mutate: func(obj map[string]any) {
				jobSource(obj)["url"] = "dav://se1.example/atlas/file"
			},
		},
		{
			name:  "unknown checksum mode",
			field: "options.checksum_mode",
			mutate: func(obj map[string]any) {
				jobOptions(obj)["checksum_mode"] = "sometimes"
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := mutate(t, base, tc.mutate)
			rejectInstance(t, sch, data)
			_, err := ParseTransferJob(data)
			requireValidation(t, err, tc.field)
		})
	}
}

func TestSchemaURLShapes(t *testing.T) {
	t.Parallel()
	sch := compileSchema(t, "transfer_job.json")
	base := example(t, "transfer_job.json")
	for _, rawURL := range []string{
		"https://[2001:db8::1]/path",
		"https://[2001:db8::1]:8443/path?a=1&b=2",
		"davs://localhost/file",
		"https://se1.example:65535/file",
	} {
		t.Run("accept "+rawURL, func(t *testing.T) {
			t.Parallel()
			data := mutate(t, base, func(obj map[string]any) {
				jobSource(obj)["url"] = rawURL
			})
			validateInstance(t, sch, data)
			job, err := ParseTransferJob(data)
			if err != nil {
				t.Fatal(err)
			}
			if job.Sources[0].URL != rawURL {
				t.Fatalf("url %s", job.Sources[0].URL)
			}
		})
	}
	for _, rawURL := range []string{
		"https://user:pass@se1.example/file",
		"HTTPS://se1.example/file",
		"https://se1.example:65536/file",
		"https://se1.example:0/file",
	} {
		t.Run("reject "+rawURL, func(t *testing.T) {
			t.Parallel()
			data := mutate(t, base, func(obj map[string]any) {
				jobSource(obj)["url"] = rawURL
			})
			rejectInstance(t, sch, data)
			_, err := ParseTransferJob(data)
			requireValidation(t, err, "sources[0].url")
		})
	}
}

func TestSchemaAgentIDAllowsFQDN(t *testing.T) {
	t.Parallel()
	sch := compileSchema(t, "transfer_result.json")
	base := example(t, "transfer_result.json")
	data := mutate(t, base, func(obj map[string]any) {
		obj["agent_id"] = "rta-01.cern.ch"
	})
	validateInstance(t, sch, data)
	result, err := ParseTransferResult(data)
	if err != nil {
		t.Fatal(err)
	}
	if result.AgentID != "rta-01.cern.ch" {
		t.Fatalf("agent id %q", result.AgentID)
	}
	for _, id := range []string{".rta", "rta 1", "rta*1", ""} {
		bad := mutate(t, base, func(obj map[string]any) {
			obj["agent_id"] = id
		})
		rejectInstance(t, sch, bad)
		_, err := ParseTransferResult(bad)
		requireValidation(t, err, "agent_id")
	}
}

func TestSchemaAllowsUnknownProperties(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_job.json"), func(obj map[string]any) {
		obj["optimizer"] = true
	})
	validateInstance(t, compileSchema(t, "transfer_job.json"), data)
	job, err := ParseTransferJob(data)
	if err != nil {
		t.Fatalf("decoder rejected an unknown field: %v", err)
	}
	if bytes.Contains(mustMarshal(t, job), []byte("optimizer")) {
		t.Fatal("writer emitted an unknown field")
	}
}

func jsonschemaUnmarshal(data []byte) (any, error) {
	return jsonschema.UnmarshalJSON(bytes.NewReader(data))
}

func asAny[T any](parse func([]byte) (T, error)) func([]byte) (any, error) {
	return func(b []byte) (any, error) {
		v, err := parse(b)
		return v, err
	}
}

func compileSchema(t *testing.T, name string) *jsonschema.Schema {
	t.Helper()
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	path := filepath.Join(moduleRoot(t), "schema", "v1", name)
	sch, err := compiler.Compile(path)
	if err != nil {
		t.Fatalf("compile %s: %v", name, err)
	}
	return sch
}

func validateInstance(t *testing.T, sch *jsonschema.Schema, data []byte) {
	t.Helper()
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("instance: %v", err)
	}
	if err := sch.Validate(inst); err != nil {
		t.Fatalf("schema rejected %s: %v", data, err)
	}
}

func rejectInstance(t *testing.T, sch *jsonschema.Schema, data []byte) {
	t.Helper()
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("instance: %v", err)
	}
	if err := sch.Validate(inst); err == nil {
		t.Fatalf("schema accepted %s", data)
	}
}
