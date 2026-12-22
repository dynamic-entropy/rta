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

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

func saveProfiles(ctx context.Context, base, dir, label string) ([]string, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	type item struct {
		name string
		path string
	}
	items := []item{
		{name: "cpu", path: "/debug/pprof/profile?seconds=15"},
		{name: "heap", path: "/debug/pprof/heap"},
		{name: "goroutine", path: "/debug/pprof/goroutine"},
		{name: "mutex", path: "/debug/pprof/mutex"},
		{name: "block", path: "/debug/pprof/block"},
	}
	var saved []string
	for _, it := range items {
		dest := filepath.Join(dir, label+"-"+it.name+".pb.gz")
		pctx, cancel := context.WithTimeout(ctx, 45*time.Second)
		err := saveGET(pctx, base+it.path, dest)
		cancel()
		if err != nil {
			return saved, fmt.Errorf("%s %s: %w", label, it.name, err)
		}
		saved = append(saved, dest)
	}
	return saved, nil
}

func saveGET(ctx context.Context, url, dest string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return errStatus(resp.StatusCode)
	}
	f, err := os.Create(dest) //nolint:gosec // G304: dest is under the study output directory
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(f, io.LimitReader(resp.Body, 64<<20))
	return err
}

func fetchRuntime(ctx context.Context, base string) (runtimeView, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/debug/rta", nil)
	if err != nil {
		return runtimeView{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return runtimeView{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return runtimeView{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return runtimeView{}, errStatus(resp.StatusCode)
	}
	var view runtimeView
	if err := json.Unmarshal(body, &view); err != nil {
		return runtimeView{}, err
	}
	return view, nil
}

type runtimeView struct {
	Goroutines int    `json:"goroutines"`
	HeapAlloc  uint64 `json:"heap_alloc"`
	HeapInuse  uint64 `json:"heap_inuse"`
	HeapSys    uint64 `json:"heap_sys"`
	NumGC      uint32 `json:"num_gc"`
}
