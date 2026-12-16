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

package perfmarker

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	// MaxLineLength is the most bytes one line may contain, not counting
	// its LF or CRLF terminator. Davix reads lines into a 1024-byte
	// buffer. Multi-stream RemoteConnections lines are longer than that,
	// so the cap is 64 KiB: still bounded, and large enough for the
	// connection lists XRootD puts on one line.
	MaxLineLength = 64 * 1024

	// maxStripes matches davix, which ignores a Total Stripe Count above
	// 8192 instead of allocating it.
	maxStripes = 8192
)

var (
	// ErrTruncated is returned when the body ends before a terminal line.
	ErrTruncated = errors.New("perf-marker stream ended without a terminal line")

	// ErrLineTooLong is returned when a line is longer than MaxLineLength.
	ErrLineTooLong = errors.New("perf-marker line exceeds the length limit")
)

// Status is how the active server closed the COPY.
type Status string

const (
	// StatusSuccess is success: or the legacy DPM line Success.
	StatusSuccess Status = "success"
	// StatusFailure is failure: or the legacy DPM line Failed:.
	StatusFailure Status = "failure"
	// StatusAborted is XRootD's aborted: line.
	StatusAborted Status = "aborted"
)

// IPVersion is the address family of a RemoteConnections entry, using
// the tokens FTS stores in ipver. The empty value means the stream has
// not yet carried a classifiable address. The COPY engine reports that
// as "unknown".
type IPVersion string

const (
	// IPv4 is a dotted IPv4 address, or an IPv4-mapped IPv6 address.
	// The HTTP TPC spec says clients treat the mapped form as IPv4.
	IPv4 IPVersion = "ipv4"
	// IPv6 is a RemoteConnections address written in brackets.
	IPv6 IPVersion = "ipv6"
)

// Progress is one completed Perf Marker block.
type Progress struct {
	// Time is the block's Timestamp. It is the zero time when the block
	// omitted Timestamp.
	Time time.Time
	// Bytes is the sum of the latest Stripe Bytes Transferred of each
	// stripe. A later block replaces a stripe's value; it does not add
	// another delta.
	Bytes int64
	// IP is the latest classifiable RemoteConnections address, including
	// one from an earlier block. It is empty when none has been seen.
	IP IPVersion
}

// ProgressFunc is called for each completed Perf Marker block.
//
// Parse invokes it on the goroutine that is blocked in Read, before
// that Read returns. The function must not block. A blocked callback
// stalls the body read, so a canceled request is not observed until
// the callback returns.
type ProgressFunc func(Progress)

// Outcome is the terminal result of the stream.
type Outcome struct {
	// Status is success, failure, or aborted.
	Status Status
	// Message is the failure or abort text, kept for the error
	// classifier. Success leaves it empty.
	//
	// A colon, if present, is skipped, and one space after that colon
	// is removed. Whitespace before the colon is not part of the
	// message. When the line has no colon, the message is the text
	// after the keyword's separating whitespace: "failure disk full"
	// yields "disk full", and "failure : disk full" yields "disk full".
	Message string
	// Bytes is the summed stripe total at the end of the stream.
	Bytes int64
	// IP is the latest classifiable RemoteConnections address.
	IP IPVersion
}

type marker struct {
	ts       int64
	hasTS    bool
	index    int
	hasIndex bool
	bytes    int64
	hasBytes bool
	count    int
	hasCount bool
	ip       IPVersion
	hasIP    bool
}

type stream struct {
	stripes []int64
	sum     int64
	ip      IPVersion
	cur     marker
	inBlock bool
	done    bool
	outcome Outcome
}

// Parse reads a TPC 202 body from r. progress may be nil. It runs on
// the goroutine that calls Parse, including each ProgressFunc call, so
// the callback must not block.
//
// A terminal line returns a nil error. failure: and aborted: set
// Outcome.Status and Outcome.Message; they are not read errors. Check
// Status before treating a nil error as a successful copy. ErrTruncated
// means the body ended with no terminal line. Any other read error is
// wrapped with %w and is not ErrTruncated.
//
// Stripe bytes follow davix: each End stores the block's Stripe Bytes
// Transferred at its Stripe Index, and the reported total is the sum
// across indexes. The sum saturates at the maximum int64. The first
// RemoteConnections entry decides the IP version. A Total Stripe Count
// above 8192 is ignored, as in davix.
//
// A terminal keyword matches davix's case-insensitive prefix compare,
// except that the next byte must be the end of the line, a colon, or
// whitespace. "successful" is therefore not a terminal. The keyword may
// be followed by a colon with or without spaces around it ("success:",
// "success : Created") or by whitespace and no colon ("failure disk
// full", "success Created").
func Parse(r io.Reader, progress ProgressFunc) (Outcome, error) {
	br := bufio.NewReaderSize(r, 4096)
	var st stream
	for {
		line, err := readLine(br)
		if line != "" {
			st.handle(line, progress)
			if st.done {
				return st.outcome, nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return Outcome{}, ErrTruncated
			}
			return Outcome{}, fmt.Errorf("read perf-marker stream: %w", err)
		}
	}
}

func (st *stream) handle(line string, progress ProgressFunc) {
	line = strings.TrimLeft(line, " \t")
	line = strings.TrimRight(line, " \t")
	if status, message, ok := terminal(line); ok {
		st.done = true
		st.outcome = Outcome{Status: status, Message: message, Bytes: st.sum, IP: st.ip}
		return
	}
	if strings.EqualFold(line, "Perf Marker") {
		st.cur = marker{}
		st.inBlock = true
		return
	}
	if strings.EqualFold(line, "End") {
		if st.inBlock {
			st.finish(&st.cur, progress)
			st.inBlock = false
		}
		return
	}
	if st.inBlock {
		applyKey(line, &st.cur)
	}
}

func (st *stream) finish(b *marker, progress ProgressFunc) {
	if b.hasCount && b.count > 0 && b.count <= maxStripes {
		if len(st.stripes) != b.count {
			next := make([]int64, b.count)
			copy(next, st.stripes)
			st.stripes = next
		}
		index := b.index
		if !b.hasIndex {
			index = 0
		}
		if index >= 0 && index < len(st.stripes) && b.hasBytes {
			st.stripes[index] = b.bytes
		}
		var sum int64
		for _, n := range st.stripes {
			if n > 0 && sum > math.MaxInt64-n {
				sum = math.MaxInt64
				break
			}
			sum += n
		}
		st.sum = sum
	}
	if b.hasIP {
		st.ip = b.ip
	}
	if progress == nil {
		return
	}
	var ts time.Time
	if b.hasTS {
		ts = time.Unix(b.ts, 0).UTC()
	}
	progress(Progress{Time: ts, Bytes: st.sum, IP: st.ip})
}

func applyKey(line string, b *marker) {
	key, val, ok := strings.Cut(line, ":")
	if !ok {
		return
	}
	val = strings.TrimSpace(val)
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "timestamp":
		n, err := strconv.ParseInt(val, 10, 64)
		if err == nil {
			b.ts = n
			b.hasTS = true
		}
	case "stripe index":
		n, err := strconv.Atoi(val)
		if err == nil {
			b.index = n
			b.hasIndex = true
		}
	case "stripe bytes transferred":
		n, err := strconv.ParseInt(val, 10, 64)
		if err == nil && n >= 0 {
			b.bytes = n
			b.hasBytes = true
		}
	case "total stripe count":
		n, err := strconv.Atoi(val)
		if err == nil && n >= 0 {
			b.count = n
			b.hasCount = true
		}
	case "remoteconnections":
		if ip := classifyList(val); ip != "" {
			b.ip = ip
			b.hasIP = true
		}
	}
}

func terminal(line string) (Status, string, bool) {
	if status, _, ok := prefixed(line, "success", StatusSuccess); ok {
		return status, "", true
	}
	if status, message, ok := prefixed(line, "failure", StatusFailure); ok {
		return status, message, true
	}
	if status, message, ok := prefixed(line, "failed", StatusFailure); ok {
		return status, message, true
	}
	if status, message, ok := prefixed(line, "aborted", StatusAborted); ok {
		return status, message, true
	}
	return "", "", false
}

func prefixed(line, keyword string, status Status) (Status, string, bool) {
	if len(line) < len(keyword) || !strings.EqualFold(line[:len(keyword)], keyword) {
		return "", "", false
	}
	rest := line[len(keyword):]
	if rest == "" {
		return status, "", true
	}
	// A longer token such as "successful" is not a terminal. Davix's
	// fixed-length compare would accept it; the next byte here must be
	// a colon or whitespace.
	if rest[0] != ':' && rest[0] != ' ' && rest[0] != '\t' {
		return "", "", false
	}
	rest = strings.TrimLeft(rest, " \t")
	if strings.HasPrefix(rest, ":") {
		rest = strings.TrimPrefix(rest[1:], " ")
	}
	return status, rest, true
}

// classifyList classifies the first RemoteConnections entry. Later
// entries are ignored, matching davix getIPString. An unparseable first
// entry does not clear a version learned from an earlier block; the
// caller skips an empty result.
func classifyList(list string) IPVersion {
	entry, _, _ := strings.Cut(list, ",")
	return classifyConn(entry)
}

func classifyConn(entry string) IPVersion {
	entry = strings.TrimSpace(entry)
	scheme, addr, ok := strings.Cut(entry, ":")
	if !ok {
		return ""
	}
	switch strings.ToLower(scheme) {
	case "tcp", "udp", "udt":
		return classifyHost(addr)
	default:
		return ""
	}
}

func classifyHost(host string) IPVersion {
	if strings.HasPrefix(host, "[") {
		end := strings.IndexByte(host, ']')
		if end < 0 {
			return ""
		}
		host = host[1:end]
	} else if i := strings.IndexByte(host, ':'); i >= 0 {
		host = host[:i]
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return ""
	}
	if ip.To4() != nil {
		return IPv4
	}
	return IPv6
}

// readLine returns the next line without its terminator. A line longer
// than MaxLineLength yields ErrLineTooLong. A final line with no
// newline is returned together with io.EOF.
func readLine(r *bufio.Reader) (string, error) {
	var raw []byte
	for {
		frag, err := r.ReadSlice('\n')
		if len(frag) == 0 && errors.Is(err, bufio.ErrBufferFull) {
			return "", errors.New("read perf-marker stream: empty buffer fill")
		}
		// Two extra bytes leave room for a CRLF terminator.
		if len(raw)+len(frag) > MaxLineLength+2 {
			return "", ErrLineTooLong
		}
		raw = append(raw, frag...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if len(raw) > 0 && raw[len(raw)-1] == '\n' {
			raw = raw[:len(raw)-1]
		}
		if len(raw) > 0 && raw[len(raw)-1] == '\r' {
			raw = raw[:len(raw)-1]
		}
		if len(raw) > MaxLineLength {
			return "", ErrLineTooLong
		}
		if err != nil {
			return string(raw), err
		}
		return string(raw), nil
	}
}
