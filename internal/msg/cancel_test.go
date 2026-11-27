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
	"time"
)

func TestCancelExampleRoundTrip(t *testing.T) {
	t.Parallel()
	cancel, _ := stableRoundTrip(t, example(t, "cancel.json"), ParseCancel)
	if cancel.TransferID != "8c1e4f2a-6b7c-4d8e-9f01-23456789abcd" || cancel.Reason != "rule deleted" {
		t.Fatalf("%+v", cancel)
	}
	issued := time.Date(2026, 11, 27, 9, 30, 0, 0, time.UTC)
	if !cancel.IssuedAt.Equal(issued) || cancel.Version != Version {
		t.Fatalf("%+v", cancel)
	}
}

func TestNewCancelDefaults(t *testing.T) {
	t.Parallel()
	cancel, err := ParseCancel(example(t, "cancel.json"))
	if err != nil {
		t.Fatal(err)
	}
	cancel.Version = 0
	out, err := NewCancel(cancel)
	if err != nil {
		t.Fatal(err)
	}
	if cancel.Version != 0 || out.Version != Version {
		t.Fatalf("caller %d out %d", cancel.Version, out.Version)
	}
	if _, err := NewCancel(nil); err == nil {
		t.Fatal("nil cancel was accepted")
	}
}

func TestCancelRejectsInvalid(t *testing.T) {
	t.Parallel()
	base := example(t, "cancel.json")
	cases := []struct {
		name   string
		raw    string
		mutate func(map[string]any)
		field  string
	}{
		{name: "missing transfer id", mutate: func(obj map[string]any) { delete(obj, "transfer_id") }, field: "transfer_id"},
		{name: "empty reason", mutate: func(obj map[string]any) { obj["reason"] = "" }, field: "reason"},
		{name: "padded reason", mutate: func(obj map[string]any) { obj["reason"] = "rule deleted " }, field: "reason"},
		{name: "missing issued at", mutate: func(obj map[string]any) { delete(obj, "issued_at") }, field: "issued_at"},
		{name: "v two", mutate: func(obj map[string]any) { obj["v"] = 2 }, field: "v"},
		{name: "bad time", mutate: func(obj map[string]any) { obj["issued_at"] = "yesterday" }},
		{name: "null", raw: `null`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.raw)
			if tc.mutate != nil {
				data = mutate(t, base, tc.mutate)
			}
			_, err := ParseCancel(data)
			if tc.field == "" {
				requireError(t, err)
				return
			}
			requireValidation(t, err, tc.field)
		})
	}
}

func TestCancelIgnoresUnknownFields(t *testing.T) {
	t.Parallel()
	data := mutate(t, example(t, "cancel.json"), func(obj map[string]any) {
		obj["by"] = "conveyor"
	})
	cancel, err := ParseCancel(data)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(mustMarshal(t, cancel), []byte("conveyor")) {
		t.Fatal("unknown field leaked")
	}
}

func FuzzParseCancel(f *testing.F) {
	f.Add(example(f, "cancel.json"))
	f.Fuzz(func(t *testing.T, data []byte) {
		cancel, err := ParseCancel(data)
		if err != nil {
			return
		}
		if _, err := json.Marshal(cancel); err != nil {
			t.Fatal(err)
		}
	})
}
