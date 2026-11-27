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

package perfmarker_test

import (
	"bytes"
	"io/fs"
	"testing"

	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

func FuzzParse(f *testing.F) {
	matches, err := fs.Glob(golden, "testdata/*.stream")
	if err != nil {
		f.Fatal(err)
	}
	if len(matches) == 0 {
		f.Fatal("no seed streams")
	}
	for _, name := range matches {
		body, err := golden.ReadFile(name)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(body)
	}
	f.Add([]byte(nil))
	f.Add([]byte("\n"))
	f.Add([]byte("Success"))
	f.Add([]byte("Failed: x\n"))

	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = perfmarker.Parse(bytes.NewReader(data), nil)
		_, _ = perfmarker.Parse(bytes.NewReader(data), func(perfmarker.Progress) {})
	})
}
