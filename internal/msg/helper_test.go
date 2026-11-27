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
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func example(t testing.TB, name string) []byte {
	t.Helper()
	path := filepath.Join(moduleRoot(t), "schema", "v1", "examples", name)
	// Fixture paths are built from the module root and a fixed example name.
	data, err := os.ReadFile(path) //nolint:gosec // G304: path is not user input
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return data
}

func moduleRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

func mutate(t *testing.T, data []byte, fn func(map[string]any)) []byte {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		t.Fatal(err)
	}
	fn(obj)
	out, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func requireValidation(t *testing.T, err error, field string) {
	t.Helper()
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("got %v, want ValidationError", err)
	}
	if ve.Field != field {
		t.Fatalf("field %q (%s), want %q", ve.Field, ve.Reason, field)
	}
}

func requireError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
}

func assertMetadataValue(t *testing.T, raw json.RawMessage, query string) {
	t.Helper()
	var meta map[string]any
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta["q"] != query || meta["issuer"] != "rucio" {
		t.Fatalf("metadata %s", raw)
	}
}

func jobOptions(obj map[string]any) map[string]any {
	return obj["options"].(map[string]any)
}

func jobSource(obj map[string]any) map[string]any {
	return obj["sources"].([]any)[0].(map[string]any)
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func stableRoundTrip[T any](t *testing.T, data []byte, parse func([]byte) (T, error)) (T, []byte) {
	t.Helper()
	first, err := parse(data)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	encoded := mustMarshal(t, first)
	second, err := parse(encoded)
	if err != nil {
		t.Fatalf("reparse: %v\njson: %s", err, encoded)
	}
	again := mustMarshal(t, second)
	if !bytes.Equal(encoded, again) {
		t.Fatalf("marshal not stable\nfirst  %s\nsecond %s", encoded, again)
	}
	return first, encoded
}
