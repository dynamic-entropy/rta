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
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

func TestSourceURLIsCopiedFromTheJob(t *testing.T) {
	t.Parallel()
	const original = "davs://se1.example:443/atlas/mc23/EVNT.123._000001.pool.root.1"
	result, err := ParseTransferResult(example(t, "transfer_result.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewTransferResult(result, []string{original}); err != nil {
		t.Fatal(err)
	}
	result.SourceURLUsed = "https://se1.example/atlas/mc23/EVNT.123._000001.pool.root.1"
	_, err = NewTransferResult(result, []string{original})
	requireValidation(t, err, "source_url_used")

	failed := mutate(t, example(t, "transfer_result_failed.json"), func(obj map[string]any) {
		obj["error"].(map[string]any)["scope"] = "SOURCE"
		obj["error"].(map[string]any)["code"] = "ENOENT"
		obj["error"].(map[string]any)["message"] = "SOURCE [2] No such file or directory"
		delete(obj, "dst_file")
		delete(obj, "source_url_used")
	})
	_, err = ParseTransferResult(failed)
	requireValidation(t, err, "source_url_used")
	rejectInstance(t, compileSchema(t, "transfer_result.json"), failed)
}

func TestTransferErrorConstructors(t *testing.T) {
	t.Parallel()
	got, err := NewTransferError(ScopeDestination, PhasePreparation, CodeEEXIST, 412, false, "")
	if err != nil {
		t.Fatal(err)
	}
	const want = "DESTINATION [17] Destination file exists and overwrite is not enabled"
	if got.Message != want {
		t.Fatalf("message %q", got.Message)
	}
	withDetail, err := NewTransferError(ScopeDestination, PhasePreparation, CodeEEXIST, 412, false, "size 10")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(withDetail.Message, want+" ") {
		t.Fatalf("detail %q", withDetail.Message)
	}
	expired, err := NewTransferError(ScopeTransfer, PhasePreparation, CodeTokenExpired, 0, true, "")
	if err != nil {
		t.Fatal(err)
	}
	if expired.Message != "TRANSFER [TOKEN_EXPIRED] token was too short" {
		t.Fatalf("token message %q", expired.Message)
	}

	bad := mutate(t, example(t, "transfer_result_failed.json"), func(obj map[string]any) {
		obj["error"].(map[string]any)["message"] = "DESTINATION file already there"
	})
	_, err = ParseTransferResult(bad)
	requireValidation(t, err, "error.message")
	rejectInstance(t, compileSchema(t, "transfer_result.json"), bad)
}

func TestChecksumModeAgreesWithTheMap(t *testing.T) {
	t.Parallel()
	sch := compileSchema(t, "transfer_job.json")
	none := mutate(t, example(t, "transfer_job.json"), func(obj map[string]any) {
		jobOptions(obj)["checksum_mode"] = "none"
		obj["file"].(map[string]any)["checksums"] = map[string]any{}
	})
	if _, err := ParseTransferJob(none); err != nil {
		t.Fatal(err)
	}
	validateInstance(t, sch, none)

	missing := mutate(t, example(t, "transfer_job.json"), func(obj map[string]any) {
		jobOptions(obj)["checksum_algo"] = "md5"
	})
	_, err := ParseTransferJob(missing)
	requireValidation(t, err, "file.checksums.md5")
	rejectInstance(t, sch, missing)
}

func TestCanonicalDigest(t *testing.T) {
	t.Parallel()
	got, err := CanonicalDigest("adler32", "A")
	if err != nil || got != "0000000a" {
		t.Fatalf("adler %q %v", got, err)
	}
	got, err = CanonicalDigest("md5", "ab")
	if err != nil || len(got) != 32 || !strings.HasPrefix(got, "000000000000000000000000000000") {
		t.Fatalf("md5 %q %v", got, err)
	}
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	job.File.Checksums["adler32"] = "A"
	out, err := NewTransferJob(job)
	if err != nil {
		t.Fatal(err)
	}
	if out.File.Checksums["adler32"] != "0000000a" {
		t.Fatalf("constructor digest %s", out.File.Checksums["adler32"])
	}
}

func TestCanceledIsTerminal(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "transfer_result.json"), func(obj map[string]any) {
		obj["state"] = "CANCELED"
		obj["error"] = map[string]any{
			"scope":       "TRANSFER",
			"phase":       "TRANSFER",
			"code":        "ECANCELED",
			"recoverable": false,
			"message":     "TRANSFER [125] Operation canceled",
		}
	})
	_, err := ParseTransferResult(data)
	requireValidation(t, err, "error")
	rejectInstance(t, compileSchema(t, "transfer_result.json"), data)
}

func TestTokensAreRedacted(t *testing.T) {
	t.Parallel()
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	reply, err := ParseTokenReply(example(t, "token_reply.json"))
	if err != nil {
		t.Fatal(err)
	}
	token := string(job.Sources[0].Token)
	if token == "" || token == "redacted" {
		t.Fatal("fixture token missing")
	}
	ep := job.Sources[0]
	var log bytes.Buffer
	slog.New(slog.NewTextHandler(&log, nil)).Info("job", "job", job, "ep", ep, "reply", reply)
	for _, rendered := range []string{
		fmt.Sprintf("%v", job),
		fmt.Sprintf("%+v", job),
		fmt.Sprintf("%#v", job),
		fmt.Sprintf("%v", ep),
		fmt.Sprintf("%+v", ep),
		fmt.Sprintf("%#v", ep),
		fmt.Sprintf("%v", reply),
		fmt.Sprintf("%+v", reply),
		fmt.Sprintf("%#v", reply),
		fmt.Sprintf("%v", ep.Token),
		fmt.Sprintf("%#v", ep.Token),
		log.String(),
	} {
		if strings.Contains(rendered, token) || strings.Contains(rendered, string(reply.Token)) {
			t.Fatalf("token leaked: %s", rendered)
		}
	}
	encoded := mustMarshal(t, job)
	if !bytes.Contains(encoded, []byte(token)) {
		t.Fatal("json dropped the token")
	}
}

func TestMetadataIsEchoedVerbatim(t *testing.T) {
	t.Parallel()
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	const raw = `{"q":"a&b<c>"}`
	job.Metadata = json.RawMessage(raw)
	encoded, err := job.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(raw)) {
		t.Fatalf("metadata rewritten: %s", encoded)
	}
	again, err := Marshal(job)
	if err != nil || !bytes.Equal(again, encoded) {
		t.Fatalf("Marshal %s %v", again, err)
	}
	job.Sources[0].URL = "https://se1.example/path?a=1&b=2"
	encoded, err = job.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte("a=1&b=2")) {
		t.Fatalf("url rewritten: %s", encoded)
	}
}

func TestNilMarshalIsAnError(t *testing.T) {
	t.Parallel()
	var job *TransferJob
	var result *TransferResult
	var cancel *Cancel
	var request *TokenRequest
	var reply *TokenReply
	for _, m := range []interface{ MarshalJSON() ([]byte, error) }{job, result, cancel, request, reply} {
		raw, err := m.MarshalJSON()
		if err == nil || raw != nil {
			t.Fatalf("nil marshal %s %v", raw, err)
		}
	}
}

func TestExpAndSciTagBounds(t *testing.T) {
	t.Parallel()
	_, err := NewTokenReply("opaque-token", 1_700_000_000_000)
	requireValidation(t, err, "exp")
	millis := mutate(t, example(t, "token_reply.json"), func(obj map[string]any) {
		obj["exp"] = 1_700_000_000_000
	})
	_, err = ParseTokenReply(millis)
	requireValidation(t, err, "exp")
	rejectInstance(t, compileSchema(t, "token_reply.json"), millis)

	wide := mutate(t, example(t, "transfer_job.json"), func(obj map[string]any) {
		jobOptions(obj)["scitag"] = int64(1) << 40
	})
	_, err = ParseTransferJob(wide)
	requireValidation(t, err, "options.scitag")
	rejectInstance(t, compileSchema(t, "transfer_job.json"), wide)

	tooMany := mutate(t, example(t, "transfer_job.json"), func(obj map[string]any) {
		jobOptions(obj)["streams"] = 17
	})
	_, err = ParseTransferJob(tooMany)
	requireValidation(t, err, "options.streams")
	rejectInstance(t, compileSchema(t, "transfer_job.json"), tooMany)
}

func TestSchemaAndGoAgree(t *testing.T) {
	t.Parallel()
	sch := compileSchema(t, "transfer_job.json")
	base := example(t, "transfer_job.json")
	cases := []struct {
		name   string
		mutate func(map[string]any)
		raw    string
		goOnly bool
	}{
		{name: "port with leading zero", mutate: func(obj map[string]any) {
			jobSource(obj)["url"] = "https://se1.example:080/file"
		}},
		{name: "fractional version", raw: strings.Replace(string(base), `"v": 1`, `"v": 1.0`, 1)},
		{name: "fractional priority", raw: strings.Replace(string(base), `"priority": 3`, `"priority": 3.0`, 1)},
		{name: "control char in transfer id", mutate: func(obj map[string]any) {
			obj["transfer_id"] = "abc\x01def"
		}},
		{name: "control char in url", mutate: func(obj map[string]any) {
			jobSource(obj)["url"] = "https://se1.example/a\x01b"
		}},
		{name: "expires before created", mutate: func(obj map[string]any) {
			obj["expires_at"] = "2026-11-27T08:00:00Z"
		}, goOnly: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.raw)
			if tc.mutate != nil {
				data = mutate(t, base, tc.mutate)
			}
			schemaErr := schemaError(t, sch, data)
			_, goErr := ParseTransferJob(data)
			if !tc.goOnly {
				if (schemaErr == nil) != (goErr == nil) {
					t.Fatalf("schema %v go %v", schemaErr, goErr)
				}
				return
			}
			// JSON Schema cannot order date-times across offsets. Go rejects
			// expires_at that is not after created_at; the schema accepts it.
			if schemaErr != nil || goErr == nil {
				t.Fatalf("want schema accept and go reject, schema %v go %v", schemaErr, goErr)
			}
		})
	}
}

func schemaError(t *testing.T, sch interface{ Validate(any) error }, data []byte) error {
	t.Helper()
	inst, err := jsonschemaUnmarshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return sch.Validate(inst)
}
