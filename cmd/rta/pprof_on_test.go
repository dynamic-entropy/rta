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

//go:build pprof

package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"
)

func TestPprofListener(t *testing.T) {
	t.Setenv("LOAD_PPROF_ADDR", "127.0.0.1:0")
	addr, err := startPprof(t.Context(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if addr == "" {
		t.Fatal("empty listen address")
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/debug/rta", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d body %s", resp.StatusCode, body)
	}
	var view runtimeView
	if err := json.Unmarshal(body, &view); err != nil {
		t.Fatal(err)
	}
	if view.Goroutines < 1 || view.HeapSys == 0 {
		t.Fatalf("runtime view %+v", view)
	}
	idxReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/debug/pprof/", nil)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := http.DefaultClient.Do(idxReq)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = idx.Body.Close() }()
	if idx.StatusCode != http.StatusOK {
		t.Fatalf("pprof index %d", idx.StatusCode)
	}
}
