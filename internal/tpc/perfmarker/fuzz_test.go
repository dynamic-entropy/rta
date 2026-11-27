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
	"io"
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

	f.Fuzz(func(t *testing.T, data []byte) {
		one, oneEvents, oneErr := parseFuzz(bytes.NewReader(data))
		chunk, chunkEvents, chunkErr := parseFuzz(&chunkReader{data: append([]byte(nil), data...), n: 1})
		if !sameParseErr(oneErr, chunkErr) || one != chunk || len(oneEvents) != len(chunkEvents) {
			t.Fatalf("one-shot %+v err %v (%d events), chunked %+v err %v (%d events)",
				one, oneErr, len(oneEvents), chunk, chunkErr, len(chunkEvents))
		}
		for i := range oneEvents {
			if oneEvents[i] != chunkEvents[i] {
				t.Fatalf("event %d one-shot %+v, chunked %+v", i, oneEvents[i], chunkEvents[i])
			}
			if oneEvents[i].Bytes < 0 {
				t.Fatalf("event %d bytes %d", i, oneEvents[i].Bytes)
			}
		}
		if one.Bytes < 0 {
			t.Fatalf("bytes %d", one.Bytes)
		}
	})
}

func parseFuzz(r io.Reader) (perfmarker.Outcome, []perfmarker.Progress, error) {
	var events []perfmarker.Progress
	out, err := perfmarker.Parse(r, func(p perfmarker.Progress) {
		events = append(events, p)
	})
	return out, events, err
}

func sameParseErr(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Error() == b.Error()
}
