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

package limits

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/msg"
)

// BenchmarkHoldingAcquireRelease runs concurrent acquire/release against
// a handful of links so the drain path, not just the uncontended grant,
// is on the clock. Lane mix is high/normal/low.
func BenchmarkHoldingAcquireRelease(b *testing.B) {
	k, err := New(config.Limits{PerHost: 64, PerLink: 32, HoldingQueue: 8192})
	if err != nil {
		b.Fatal(err)
	}
	lanes := []msg.Lane{msg.LaneHigh, msg.LaneNormal, msg.LaneLow}
	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			link := "src -> dst-" + strconv.FormatInt(n%4, 10)
			host := "dst-" + strconv.FormatInt(n%4, 10)
			p, err := k.Acquire(context.Background(), Target{
				Hosts: []string{host},
				Link:  link,
				Lane:  lanes[int(n)%len(lanes)],
			}, nil, nil)
			if err != nil {
				b.Fatal(err)
			}
			p.Release(context.Background())
		}
	})
}
