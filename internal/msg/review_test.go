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
	"sync"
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
	token := job.Sources[0].Token.plaintext()
	replyToken := reply.Token.plaintext()
	before := token
	wire, err := Encode(job)
	if err != nil || !bytes.Contains(wire, []byte(token)) {
		t.Fatalf("encode dropped the token: %v %s", err, wire)
	}
	again, err := ParseTransferJob(wire)
	if err != nil || again.Sources[0].Token.plaintext() != token {
		t.Fatal("encode did not round-trip")
	}
	ep := job.Sources[0]
	type pointerNest struct {
		Job *TransferJob
	}
	type valueNest struct {
		Job TransferJob
	}
	rendered := []string{
		fmt.Sprintf("%v", job),
		fmt.Sprintf("%+v", job),
		fmt.Sprintf("%#v", job),
		fmt.Sprintf("%v", *job),
		fmt.Sprintf("%#v", *job),
		fmt.Sprintf("%v", ep),
		fmt.Sprintf("%+v", ep),
		fmt.Sprintf("%#v", ep),
		fmt.Sprintf("%v", reply),
		fmt.Sprintf("%+v", reply),
		fmt.Sprintf("%#v", reply),
		fmt.Sprintf("%v", ep.Token),
		fmt.Sprintf("%#v", ep.Token),
		fmt.Sprintf("%#v", pointerNest{Job: job}),
		fmt.Sprintf("%#v", valueNest{Job: *job}),
		string(mustJSON(t, job)),
		string(mustJSON(t, *job)),
		string(mustJSON(t, ep)),
		string(mustJSON(t, ep.Token)),
		string(mustJSON(t, reply)),
		string(mustJSON(t, pointerNest{Job: job})),
		string(mustJSON(t, valueNest{Job: *job})),
		string(mustJSON(t, []Endpoint{ep})),
		string(mustJSON(t, map[string]any{"ep": ep, "job": job, "tok": ep.Token})),
	}
	var text, js bytes.Buffer
	textLog := slog.New(slog.NewTextHandler(&text, nil))
	jsonLog := slog.New(slog.NewJSONHandler(&js, nil))
	args := []any{
		"job", job,
		"value", *job,
		"ep", ep,
		"reply", reply,
		"token", ep.Token,
		"group", slog.GroupValue(slog.Any("job", job)),
		"pointer", pointerNest{Job: job},
		"byvalue", valueNest{Job: *job},
		"slice", []Endpoint{ep},
		"map", map[string]any{"ep": ep, "job": *job},
	}
	textLog.Info("redact", args...)
	jsonLog.Info("redact", args...)
	rendered = append(rendered, text.String(), js.String())
	for _, line := range rendered {
		if strings.Contains(line, token) || strings.Contains(line, replyToken) {
			t.Fatalf("token leaked: %s", line)
		}
	}
	if job.Sources[0].Token.plaintext() != before {
		t.Fatalf("logging changed the source token to %q", job.Sources[0].Token.plaintext())
	}
}

func TestEncodeAndLogRace(t *testing.T) {
	job, err := ParseTransferJob(example(t, "transfer_job.json"))
	if err != nil {
		t.Fatal(err)
	}
	token := job.Sources[0].Token.plaintext()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			out, err := Encode(job)
			if err != nil || !bytes.Contains(out, []byte(token)) {
				t.Errorf("encode %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			var buf bytes.Buffer
			slog.New(slog.NewJSONHandler(&buf, nil)).Info("j",
				"job", job,
				"nest", struct{ Job *TransferJob }{Job: job},
				"map", map[string]any{"ep": job.Sources[0]},
			)
			if strings.Contains(buf.String(), token) {
				t.Errorf("log leaked")
			}
		}()
	}
	wg.Wait()
	if job.Sources[0].Token.plaintext() != token {
		t.Fatalf("token changed to %q", job.Sources[0].Token.plaintext())
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMetadataFractionIsNotFolded(t *testing.T) {
	t.Parallel()
	raw := bytes.Replace(example(t, "transfer_job.json"), []byte(`"metadata": {}`), []byte(`"metadata": {"n":1.0,"q":"a&b"}`), 1)
	job, err := ParseTransferJob(raw)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"n":1.0,"q":"a&b"}`
	if string(job.Metadata) != want {
		t.Fatalf("metadata folded: %s", job.Metadata)
	}
	encoded, err := Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(want)) {
		t.Fatalf("metadata rewritten: %s", encoded)
	}
	if job.Version != 1 || job.Priority != 3 {
		t.Fatalf("numeric fields v=%d priority=%d", job.Version, job.Priority)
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
	encoded, err := Encode(job)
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
	encoded, err = Encode(job)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte("a=1&b=2")) {
		t.Fatalf("url rewritten: %s", encoded)
	}
}

func TestNilEncodeIsAnError(t *testing.T) {
	t.Parallel()
	var job *TransferJob
	var result *TransferResult
	var cancel *Cancel
	var request *TokenRequest
	var reply *TokenReply
	for _, m := range []any{job, result, cancel, request, reply} {
		raw, err := Encode(m)
		if err == nil || raw != nil {
			t.Fatalf("nil encode %s %v", raw, err)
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
		{name: "sha256 missing from checksums", mutate: func(obj map[string]any) {
			jobOptions(obj)["checksum_algo"] = "sha256"
		}},
		{name: "priority exponent", raw: strings.Replace(string(base), `"priority": 3`, `"priority": 3e0`, 1)},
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

func TestEverySchemaAgreesWithGo(t *testing.T) {
	t.Parallel()
	job := example(t, "transfer_job.json")
	result := example(t, "transfer_result.json")
	cancel := example(t, "cancel.json")
	request := example(t, "token_request.json")
	reply := example(t, "token_reply.json")
	replyErr := example(t, "token_reply_error.json")
	cases := []struct {
		name   string
		schema string
		data   []byte
		parse  func([]byte) error
	}{
		{"job example", "transfer_job.json", job, parseJobErr},
		{"result example", "transfer_result.json", result, parseResultErr},
		{"result bad state", "transfer_result.json", mutate(t, result, func(obj map[string]any) { obj["state"] = "NOPE" }), parseResultErr},
		{"cancel example", "cancel.json", cancel, parseCancelErr},
		{"cancel bad id", "cancel.json", mutate(t, cancel, func(obj map[string]any) { obj["transfer_id"] = "abc.def*" }), parseCancelErr},
		{"token request example", "token_request.json", request, parseRequestErr},
		{"token request audience", "token_request.json", mutate(t, request, func(obj map[string]any) { obj["audience"] = "https://se.example" }), parseRequestErr},
		{"token reply example", "token_reply.json", reply, parseReplyErr},
		{"token reply error example", "token_reply.json", replyErr, parseReplyErr},
		{"token reply note", "token_reply.json", mutate(t, reply, func(obj map[string]any) { obj["note"] = "later" }), parseReplyErr},
		{"success with null error", "token_reply.json", mutate(t, reply, func(obj map[string]any) { obj["error"] = nil }), parseReplyErr},
		{"error reply with exp", "token_reply.json", mutate(t, replyErr, func(obj map[string]any) { obj["exp"] = 10 }), parseReplyErr},
		{"error reply with empty token", "token_reply.json", mutate(t, replyErr, func(obj map[string]any) { obj["token"] = "" }), parseReplyErr},
		{"result sha1 checksum", "transfer_result.json", mutate(t, result, func(obj map[string]any) {
			obj["checksum"].(map[string]any)["algo"] = "sha1"
		}), parseResultErr},
		{"result sha1 dst file", "transfer_result.json", mutate(t, example(t, "transfer_result_failed.json"), func(obj map[string]any) {
			obj["dst_file"].(map[string]any)["checksum_type"] = "sha1"
		}), parseResultErr},
		{"result short sha256", "transfer_result.json", mutate(t, result, func(obj map[string]any) {
			sum := obj["checksum"].(map[string]any)
			sum["algo"] = "sha256"
			sum["source"] = "abcd"
			sum["destination"] = "abcd"
		}), parseResultErr},
		{"result short crc32", "transfer_result.json", mutate(t, result, func(obj map[string]any) {
			sum := obj["checksum"].(map[string]any)
			sum["algo"] = "crc32"
			sum["source"] = "abcd"
			sum["destination"] = "abcd"
		}), parseResultErr},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			schemaErr := schemaError(t, compileSchema(t, tc.schema), tc.data)
			goErr := tc.parse(tc.data)
			if (schemaErr == nil) != (goErr == nil) {
				t.Fatalf("schema %v go %v\n%s", schemaErr, goErr, tc.data)
			}
		})
	}
}

func parseJobErr(b []byte) error     { _, err := ParseTransferJob(b); return err }
func parseResultErr(b []byte) error  { _, err := ParseTransferResult(b); return err }
func parseCancelErr(b []byte) error  { _, err := ParseCancel(b); return err }
func parseRequestErr(b []byte) error { _, err := ParseTokenRequest(b); return err }
func parseReplyErr(b []byte) error   { _, err := ParseTokenReply(b); return err }

func schemaError(t *testing.T, sch interface{ Validate(any) error }, data []byte) error {
	t.Helper()
	inst, err := jsonschemaUnmarshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return sch.Validate(inst)
}
