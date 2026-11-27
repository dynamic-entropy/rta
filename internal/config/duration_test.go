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

package config

import (
	"strings"
	"testing"
	"time"
)

func TestParseDuration(t *testing.T) {
	tests := []struct {
		in      string
		want    time.Duration
		wantErr string
	}{
		{in: "300s", want: 300 * time.Second},
		{in: "300", want: 300 * time.Second},
		{in: " 2m ", want: 2 * time.Minute},
		{in: "1.5s", want: 1500 * time.Millisecond},
		{in: "7d", want: 7 * 24 * time.Hour},
		{in: "1d12h", want: 36 * time.Hour},
		{in: "0s", want: 0},
		{in: "0", want: 0},
		{in: "", wantErr: "must not be empty"},
		{in: "-1s", wantErr: "greater than or equal to 0"},
		{in: "1.5d", wantErr: "fractional days"},
		{in: "07d", wantErr: "leading zero"},
		{in: "00", wantErr: "leading zero"},
		{in: "nope", wantErr: "must be a duration"},
		{in: "d", wantErr: "must be a duration"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := parseDuration(tt.in)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %v, %v", got, err)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("got %s, %v; want %s", got, err, tt.want)
			}
		})
	}
}

func TestDurationString(t *testing.T) {
	if got := Duration(168 * time.Hour).String(); got != "168h" {
		t.Fatalf("got %s", got)
	}
	if got := Duration(2 * time.Minute).String(); got != "2m" {
		t.Fatalf("got %s", got)
	}
	if got := Duration(45 * time.Second).String(); got != "45s" {
		t.Fatalf("got %s", got)
	}
	if got := Duration(10 * time.Second).String(); got != "10s" {
		t.Fatalf("got %s", got)
	}
}
