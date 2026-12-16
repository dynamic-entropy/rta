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

package webdav

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// ErrDigest is a Digest header value that is not valid for its algorithm.
var ErrDigest = errors.New("invalid digest")

// ParseDigest parses one RFC 3230 Digest header value.
//
// adler32 is hexadecimal and is returned as 8 lowercase digits, with
// leading zeros added when the server omitted them. md5 is the RFC 1864
// base64 encoding and is returned as 32 lowercase hex digits. A 32-digit
// hex md5 is accepted as well. Algorithms other than adler32 and md5 are
// ignored. When an algorithm is repeated, the first value is kept and a
// later value is still checked.
func ParseDigest(header string) (map[string]string, error) {
	parts, err := splitDigest(header)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, p := range parts {
		decoded, ok, err := decodeDigest(p.algo, p.value)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if _, exists := out[p.algo]; exists {
			continue
		}
		out[p.algo] = decoded
	}
	return out, nil
}

type digestPart struct {
	algo  string
	value string
}

func decodeDigest(algo, value string) (string, bool, error) {
	switch algo {
	case "adler32":
		v, err := padHex(value, 8)
		if err != nil {
			return "", false, fmt.Errorf("digest adler32: %w", err)
		}
		return v, true, nil
	case "md5":
		v, err := decodeMD5(value)
		if err != nil {
			return "", false, fmt.Errorf("digest md5: %w", err)
		}
		return v, true, nil
	default:
		return "", false, nil
	}
}

func padHex(value string, width int) (string, error) {
	v := strings.ToLower(strings.TrimSpace(value))
	if v == "" || !isHex(v) {
		return "", fmt.Errorf("%w: %q", ErrDigest, value)
	}
	if len(v) > width {
		return "", fmt.Errorf("%w: %q is longer than %d digits", ErrDigest, v, width)
	}
	if len(v) < width {
		v = strings.Repeat("0", width-len(v)) + v
	}
	return v, nil
}

func decodeMD5(value string) (string, error) {
	compact := compactWS(strings.TrimSpace(value))
	if len(compact) == 32 && isHex(compact) {
		return strings.ToLower(compact), nil
	}
	raw, err := base64.StdEncoding.DecodeString(compact)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(strings.TrimRight(compact, "="))
	}
	if err != nil || len(raw) != 16 {
		return "", fmt.Errorf("%w: %q", ErrDigest, value)
	}
	return hex.EncodeToString(raw), nil
}

func compactWS(s string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\n', '\r':
			return -1
		default:
			return r
		}
	}, s)
}

func isHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f', c >= 'A' && c <= 'F':
		default:
			return false
		}
	}
	return true
}

func splitDigest(s string) ([]digestPart, error) {
	var out []digestPart
	i := 0
	for i < len(s) {
		i = skipWS(s, i)
		if i >= len(s) {
			break
		}
		start := i
		for i < len(s) && isTChar(s[i]) {
			i++
		}
		if i == start {
			return nil, fmt.Errorf("%w: algorithm", ErrDigest)
		}
		algo := strings.ToLower(s[start:i])
		i = skipWS(s, i)
		if i >= len(s) || s[i] != '=' {
			return nil, fmt.Errorf("%w: missing separator", ErrDigest)
		}
		i++
		i = skipWS(s, i)
		var value string
		if i < len(s) && s[i] == '"' {
			var err error
			value, i, err = readQuoted(s, i)
			if err != nil {
				return nil, err
			}
		} else {
			start = i
			for i < len(s) && s[i] != ',' {
				i++
			}
			value = strings.TrimSpace(s[start:i])
		}
		out = append(out, digestPart{algo: algo, value: value})
		i = skipWS(s, i)
		if i >= len(s) {
			break
		}
		if s[i] != ',' {
			return nil, fmt.Errorf("%w: trailing data", ErrDigest)
		}
		i++
	}
	return out, nil
}

func readQuoted(s string, i int) (string, int, error) {
	i++ // opening quote
	var b strings.Builder
	for i < len(s) {
		c := s[i]
		i++
		switch c {
		case '\\':
			if i >= len(s) {
				return "", i, fmt.Errorf("%w: truncated escape", ErrDigest)
			}
			b.WriteByte(s[i])
			i++
		case '"':
			return b.String(), i, nil
		case '\r', '\n':
			return "", i, fmt.Errorf("%w: newline in quoted digest", ErrDigest)
		default:
			b.WriteByte(c)
		}
	}
	return "", i, fmt.Errorf("%w: unterminated quote", ErrDigest)
}

func skipWS(s string, i int) int {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	return i
}

func isTChar(c byte) bool {
	switch c {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}
