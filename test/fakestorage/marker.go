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

package fakestorage

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Marker is one Perf Marker block and a scenario step.
//
// The generated layout matches XRootD: LF, no indent, and the keys
// Timestamp, Stripe Index, Stripe Bytes Transferred, Total Stripe
// Count, then RemoteConnections when Remote is set. Perf Marker and
// End wrap those keys. Count 0 is written as 1. A zero Time is the
// wall clock when the block is written.
//
// Extra lines are written after RemoteConnections and before End, with
// no extra indent. StoRM's Connection line is an Extra line.
//
// Lines, when non-nil, replaces the generated keys. That is how a test
// replays the indented dCache block. Indent, Remote, Extra, and the
// numeric fields are ignored when Lines is set. CRLF uses CR LF for
// the block. Terminal helpers still end with LF.
type Marker struct {
	After  time.Duration
	Time   time.Time
	Index  int
	Bytes  int64
	Count  int
	Remote string
	Indent string
	Extra  []string
	Lines  []string
	CRLF   bool
}

func (m Marker) run(q *stepCtx) (bool, error) {
	if err := q.wait(m.After); err != nil {
		return true, err
	}
	if !q.w.wrote {
		return true, errors.New("marker before response status")
	}
	if q.w.status != http.StatusAccepted {
		return true, errors.New("marker on a non-202 response")
	}
	return false, q.write([]byte(m.text()))
}

func (m Marker) text() string {
	nl := "\n"
	if m.CRLF {
		nl = "\r\n"
	}
	var b strings.Builder
	b.WriteString("Perf Marker")
	b.WriteString(nl)
	if m.Lines != nil {
		for _, line := range m.Lines {
			b.WriteString(line)
			b.WriteString(nl)
		}
	} else {
		m.writeGenerated(&b, nl)
	}
	b.WriteString("End")
	b.WriteString(nl)
	return b.String()
}

func (m Marker) writeGenerated(b *strings.Builder, nl string) {
	ts := m.Time
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	count := m.Count
	if count == 0 {
		count = 1
	}
	write := func(key, value string) {
		b.WriteString(m.Indent)
		b.WriteString(key)
		b.WriteString(": ")
		b.WriteString(value)
		b.WriteString(nl)
	}
	write("Timestamp", strconv.FormatInt(ts.Unix(), 10))
	write("Stripe Index", strconv.Itoa(m.Index))
	write("Stripe Bytes Transferred", strconv.FormatInt(m.Bytes, 10))
	write("Total Stripe Count", strconv.Itoa(count))
	if m.Remote != "" {
		write("RemoteConnections", m.Remote)
	}
	for _, line := range m.Extra {
		b.WriteString(line)
		b.WriteString(nl)
	}
}

type markerList []Marker

func (m markerList) run(q *stepCtx) (bool, error) {
	for _, block := range m {
		if _, err := block.run(q); err != nil {
			return true, err
		}
	}
	return false, nil
}

// Markers writes each block, waiting interval before every block after
// the first. A block whose After is already set keeps that wait instead.
func Markers(interval time.Duration, blocks ...Marker) Step {
	cp := make([]Marker, len(blocks))
	copy(cp, blocks)
	for i := 1; i < len(cp); i++ {
		if cp[i].After == 0 {
			cp[i].After = interval
		}
	}
	return markerList(cp)
}
