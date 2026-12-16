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

package agent

import "time"

// clock is the time source for heartbeats, the drain deadline, and the
// liveness file. Tests inject a clock that moves only when they say so,
// so a lease can expire without waiting out AckWait on the wall.
type clock interface {
	Now() time.Time
	NewTicker(d time.Duration) ticker
	NewTimer(d time.Duration) timer
}

type ticker interface {
	C() <-chan time.Time
	Stop()
}

type timer interface {
	C() <-chan time.Time
	Stop() bool
}

type wallClock struct{}

func (wallClock) Now() time.Time { return time.Now() }

func (wallClock) NewTicker(d time.Duration) ticker {
	return wallTicker{Ticker: time.NewTicker(d)}
}

func (wallClock) NewTimer(d time.Duration) timer {
	return wallTimer{Timer: time.NewTimer(d)}
}

type wallTicker struct{ *time.Ticker }

func (w wallTicker) C() <-chan time.Time { return w.Ticker.C }

type wallTimer struct{ *time.Timer }

func (w wallTimer) C() <-chan time.Time { return w.Timer.C }
