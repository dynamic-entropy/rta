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

package tpc

import "testing"

func TestCompareChecksum(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{a: "01234567", b: "01234567", want: true},
		{a: "01234567", b: "01234568", want: false},
		{a: "ab", b: "AB", want: true},
		{a: "000000ab", b: "AB", want: true},
		{a: "000000AB", b: "ab", want: true},
		{a: "0abc", b: "ABC", want: true},
		{a: "0001", b: "1", want: true},
		{a: "0001", b: "2", want: false},
		{a: "0000", b: "0", want: true},
		{a: "0000", b: "0000", want: true},
		{a: "", b: "0", want: true},
		{a: "", b: "", want: true},
		{a: "abc", b: "abcd", want: false},
		{a: "00", b: "0x0", want: false},
		{
			a:    "d41d8cd98f00b204e9800998ecf8427e",
			b:    "D41D8CD98F00B204E9800998ECF8427E",
			want: true,
		},
		{
			a:    "0000d41d8cd98f00b204e9800998ecf8427e",
			b:    "d41d8cd98f00b204e9800998ecf8427e",
			want: true,
		},
	}
	for _, tc := range cases {
		if got := compareChecksum(tc.a, tc.b); got != tc.want {
			t.Errorf("compareChecksum(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
		if got := compareChecksum(tc.b, tc.a); got != tc.want {
			t.Errorf("compareChecksum(%q, %q) = %v, want %v", tc.b, tc.a, got, tc.want)
		}
	}
}

func TestCompareChecksumAllocs(t *testing.T) {
	allocs := testing.AllocsPerRun(200, func() {
		compareSink = compareChecksum("000000AB", "ab")
	})
	if allocs != 0 || !compareSink {
		t.Fatalf("allocs %v sink %v", allocs, compareSink)
	}
}

var compareSink bool

func BenchmarkCompareChecksum(b *testing.B) {
	samples := [...][2]string{
		{"000000AB", "ab"},
		{"01234567", "01234567"},
		{"d41d8cd98f00b204e9800998ecf8427e", "D41D8CD98F00B204E9800998ECF8427E"},
		{"01234567", "89abcdef"},
		{"00000000", "0"},
	}
	b.ReportAllocs()
	var i int
	for b.Loop() {
		s := samples[i%len(samples)]
		i++
		compareSink = compareChecksum(s[0], s[1])
	}
}
