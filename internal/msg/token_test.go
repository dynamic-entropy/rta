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
	"testing"
)

func TestTokenRequestExampleRoundTrip(t *testing.T) {
	t.Parallel()
	req, encoded := stableRoundTrip(t, example(t, "token_request.json"), ParseTokenRequest)
	if req.Role != RoleDestination || req.MinValidSeconds != 3900 {
		t.Fatalf("%+v", req)
	}
	if req.RSEID != "22222222-2222-4222-8222-222222222222" || req.Version != Version {
		t.Fatalf("%+v", req)
	}
	if !bytes.Contains(encoded, []byte(`"min_valid_s":3900`)) {
		t.Fatalf("%s", encoded)
	}
}

func TestNewTokenRequestDefaults(t *testing.T) {
	t.Parallel()
	req, err := ParseTokenRequest(example(t, "token_request.json"))
	if err != nil {
		t.Fatal(err)
	}
	req.Version = 0
	out, err := NewTokenRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	if req.Version != 0 || out.Version != Version || out.Role != RoleDestination {
		t.Fatalf("caller %d out %+v", req.Version, out)
	}
	if _, err := NewTokenRequest(nil); err == nil {
		t.Fatal("nil request was accepted")
	}
}

func TestTokenRequestRejectsInvalid(t *testing.T) {
	t.Parallel()
	base := example(t, "token_request.json")
	cases := []struct {
		name   string
		raw    string
		mutate func(map[string]any)
		field  string
	}{
		{name: "missing transfer id", mutate: func(obj map[string]any) { delete(obj, "transfer_id") }, field: "transfer_id"},
		{name: "missing rse id", mutate: func(obj map[string]any) { delete(obj, "rse_id") }, field: "rse_id"},
		{name: "role source word", mutate: func(obj map[string]any) { obj["role"] = "SOURCE" }, field: "role"},
		{name: "role short", mutate: func(obj map[string]any) { obj["role"] = "src" }, field: "role"},
		{name: "min valid zero", mutate: func(obj map[string]any) { obj["min_valid_s"] = 0 }, field: "min_valid_s"},
		{name: "min valid negative", mutate: func(obj map[string]any) { obj["min_valid_s"] = -1 }, field: "min_valid_s"},
		{name: "v two", mutate: func(obj map[string]any) { obj["v"] = 2 }, field: "v"},
		{name: "null", raw: `null`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.raw)
			if tc.mutate != nil {
				data = mutate(t, base, tc.mutate)
			}
			_, err := ParseTokenRequest(data)
			if tc.field == "" {
				requireError(t, err)
				return
			}
			requireValidation(t, err, tc.field)
		})
	}
}

func TestTokenReplyExamplesRoundTrip(t *testing.T) {
	t.Parallel()
	reply, encoded := stableRoundTrip(t, example(t, "token_reply.json"), ParseTokenReply)
	if reply.Error != nil || reply.Exp != 1795770000 || reply.Token == "" {
		t.Fatalf("%+v", reply)
	}
	if bytes.Contains(encoded, []byte("error")) {
		t.Fatalf("success reply included error: %s", encoded)
	}

	failed, encoded := stableRoundTrip(t, example(t, "token_reply_error.json"), ParseTokenReply)
	if failed.Token != "" || failed.Exp != 0 || failed.Error == nil {
		t.Fatalf("%+v", failed)
	}
	if failed.Error.Code != CodeRequestNotActive || failed.Error.Message != "request is not SUBMITTED" {
		t.Fatalf("%+v", failed.Error)
	}
	if bytes.Contains(encoded, []byte("token")) || bytes.Contains(encoded, []byte("exp")) {
		t.Fatalf("error reply included token fields: %s", encoded)
	}
}

func TestTokenReplyConstructors(t *testing.T) {
	t.Parallel()
	reply, err := NewTokenReply("opaque-token", 1795770000)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Version != Version || reply.Token != "opaque-token" {
		t.Fatalf("%+v", reply)
	}
	if _, err := NewTokenReply("", 10); err == nil {
		t.Fatal("empty token was accepted")
	}
	if _, err := NewTokenReply("opaque-token", 0); err == nil {
		t.Fatal("zero exp was accepted")
	}
	failed, err := NewTokenReplyError(CodeRequestNotActive, "request is not SUBMITTED")
	if err != nil {
		t.Fatal(err)
	}
	if failed.Error.Code != CodeRequestNotActive {
		t.Fatalf("%+v", failed)
	}
	if _, err := NewTokenReplyError("nope", "request is not SUBMITTED"); err == nil {
		t.Fatal("bad code was accepted")
	}
	both := &TokenReply{Version: Version, Token: "opaque-token", Exp: 10, Error: failed.Error} //nolint:gosec // G101: fixture token, not a secret
	if err := both.Validate(); err == nil {
		t.Fatal("mixed reply was accepted")
	}
}

func TestTokenReplyRejectsInvalid(t *testing.T) {
	t.Parallel()
	ok := example(t, "token_reply.json")
	failed := example(t, "token_reply_error.json")
	cases := []struct {
		name   string
		base   []byte
		raw    string
		mutate func(map[string]any)
		field  string
	}{
		{name: "both forms", base: ok, mutate: func(obj map[string]any) {
			obj["error"] = map[string]any{"code": "REQUEST_NOT_ACTIVE", "message": "nope"}
		}, field: "error"},
		{name: "null error with token", base: ok, mutate: func(obj map[string]any) { obj["error"] = nil }, field: "error"},
		{name: "token without exp", base: ok, mutate: func(obj map[string]any) { delete(obj, "exp") }, field: "exp"},
		{name: "exp without token", base: ok, mutate: func(obj map[string]any) { delete(obj, "token") }, field: "token"},
		{name: "neither", base: ok, mutate: func(obj map[string]any) { delete(obj, "token"); delete(obj, "exp") }, field: "token"},
		{name: "empty token", base: ok, mutate: func(obj map[string]any) { obj["token"] = "" }, field: "token"},
		{name: "exp zero", base: ok, mutate: func(obj map[string]any) { obj["exp"] = 0 }, field: "exp"},
		{name: "exp negative", base: ok, mutate: func(obj map[string]any) { obj["exp"] = -1 }, field: "exp"},
		{name: "bad code", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["code"] = "nope" }, field: "error.code"},
		{name: "empty message", base: failed, mutate: func(obj map[string]any) { obj["error"].(map[string]any)["message"] = "" }, field: "error.message"},
		{name: "v two", base: ok, mutate: func(obj map[string]any) { obj["v"] = 2 }, field: "v"},
		{name: "null", raw: `null`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.raw)
			if tc.mutate != nil {
				base := ok
				if tc.base != nil {
					base = tc.base
				}
				data = mutate(t, base, tc.mutate)
			}
			_, err := ParseTokenReply(data)
			if tc.field == "" {
				requireError(t, err)
				return
			}
			requireValidation(t, err, tc.field)
		})
	}
}

func TestTokenMessagesIgnoreUnknownFields(t *testing.T) {
	t.Parallel()
	reqData := mutate(t, example(t, "token_request.json"), func(obj map[string]any) {
		obj["trace"] = "keep-off-the-wire"
	})
	req, err := ParseTokenRequest(reqData)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(mustMarshal(t, req), []byte("trace")) {
		t.Fatal("request kept an unknown field")
	}
	forbidden := mutate(t, example(t, "token_request.json"), func(obj map[string]any) {
		obj["audience"] = "https://se.example"
		obj["scope"] = "storage.read"
	})
	_, err = ParseTokenRequest(forbidden)
	requireValidation(t, err, "audience")
	replyData := mutate(t, example(t, "token_reply.json"), func(obj map[string]any) {
		obj["note"] = "ignore"
	})
	reply, err := ParseTokenReply(replyData)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(mustMarshal(t, reply), []byte("note")) {
		t.Fatal("reply kept an unknown field")
	}
}

func FuzzParseTokenReply(f *testing.F) {
	f.Add(example(f, "token_reply.json"))
	f.Add(example(f, "token_reply_error.json"))
	f.Fuzz(func(t *testing.T, data []byte) {
		reply, err := ParseTokenReply(data)
		if err != nil {
			return
		}
		if _, err := json.Marshal(reply); err != nil {
			t.Fatal(err)
		}
	})
}
