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

package msg

import (
	"encoding/json"
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

func validateID(field, v string) error {
	if v == "" {
		return fieldErr(field, "required")
	}
	if strings.ContainsFunc(v, unicode.IsSpace) || strings.IndexFunc(v, isControl) >= 0 {
		return fieldErr(field, "must not contain whitespace or control characters")
	}
	return nil
}

// validateAgentID matches the config rule for agent.id. The value is stored
// on a result, not copied into a NATS subject, so a dot is allowed and a
// hostname such as rta-01.cern.ch is valid. The first character is a letter
// or digit. The rest may also be '.', '_', or '-'. The limit is 128 bytes.
func validateAgentID(field, v string) error {
	if v == "" {
		return fieldErr(field, "required")
	}
	if len(v) > 128 {
		return fieldErr(field, "must be at most 128 bytes")
	}
	for i, r := range v {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case i > 0 && (r == '.' || r == '_' || r == '-'):
		default:
			return fieldErr(field, "must start with a letter or digit and contain only letters, digits, '.', '_', and '-'")
		}
	}
	return nil
}

// validateNATSToken is for values copied into a NATS subject token or used
// beside one: vo, RSE names, and transfer_id. Dots, stars, and greater-than
// signs are subject separators or wildcards, so they are rejected.
func validateNATSToken(field, v string) error {
	if v == "" {
		return fieldErr(field, "required")
	}
	for _, r := range v {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
		default:
			return fieldErr(field, "must contain only letters, digits, hyphen, and underscore")
		}
	}
	return nil
}

// validateHexID is for request_id and rse_id: hex or a UUID, never a subject token.
func validateHexID(field, v string) error {
	if v == "" {
		return fieldErr(field, "required")
	}
	for _, r := range v {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f', r >= 'A' && r <= 'F', r == '-':
		default:
			return fieldErr(field, "must be hexadecimal or a UUID")
		}
	}
	return nil
}

func validatePhrase(field, v string) error {
	if v == "" {
		return fieldErr(field, "required")
	}
	if strings.TrimSpace(v) != v {
		return fieldErr(field, "must not have leading or trailing whitespace")
	}
	if strings.IndexFunc(v, isControl) >= 0 {
		return fieldErr(field, "must not contain control characters")
	}
	return nil
}

func isControl(r rune) bool {
	return r < 0x20 || r == 0x7f
}

func validateMetadata(field string, raw json.RawMessage) error {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return fieldErr(field, "required")
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil || v == nil {
		return fieldErr(field, "must be a json object")
	}
	if _, ok := v.(map[string]any); !ok {
		return fieldErr(field, "must be a json object")
	}
	return nil
}

func validateURL(field, raw string) error {
	if raw == "" {
		return fieldErr(field, "required")
	}
	if strings.ContainsFunc(raw, unicode.IsSpace) || strings.IndexFunc(raw, isControl) >= 0 {
		return fieldErr(field, "must not contain whitespace or control characters")
	}
	rawScheme, rest, ok := strings.Cut(raw, "://")
	if !ok || rest == "" || (rawScheme != "https" && rawScheme != "davs") {
		return fieldErr(field, "scheme must be https or davs")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || !u.IsAbs() {
		return fieldErr(field, "must be an absolute https or davs url")
	}
	if u.User != nil {
		return fieldErr(field, "must not include userinfo")
	}
	if reason := portReason(u.Host); reason != "" {
		return fieldErr(field, reason)
	}
	return nil
}

func portReason(hostport string) string {
	if hostport == "" {
		return "invalid host"
	}
	if !strings.Contains(hostport, ":") {
		return ""
	}
	// An IPv6 host with no port is "[::1]". SplitHostPort requires a port.
	if strings.HasPrefix(hostport, "[") && strings.HasSuffix(hostport, "]") {
		return ""
	}
	_, port, err := net.SplitHostPort(hostport)
	if err != nil {
		return "invalid host"
	}
	n, convErr := strconv.Atoi(port)
	if convErr != nil || n < 1 || n > 65535 {
		return "port must be between 1 and 65535"
	}
	// ":080" is port 80 with a leading zero. The schema only allows the
	// canonical decimal spelling, and a later marshal would not round-trip.
	if strconv.Itoa(n) != port {
		return "port must not have leading zeros"
	}
	return ""
}

func isLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f':
		default:
			return false
		}
	}
	return true
}

// digestWidth is the canonical lowercase hex length for algorithms whose
// Rucio column is fixed width. adler32 is String(8) and md5 is String(32).
func allowedChecksumAlgo(s string) bool {
	switch s {
	case "adler32", "md5", "sha256", "crc32":
		return true
	default:
		return false
	}
}

func digestWidth(algo string) (int, bool) {
	switch algo {
	case "adler32", "crc32":
		return 8, true
	case "md5":
		return 32, true
	case "sha256":
		return 64, true
	default:
		return 0, false
	}
}

func digestReason(algo, value string) string {
	if !isLowerHex(value) {
		return "must be lowercase hexadecimal"
	}
	if width, fixed := digestWidth(algo); fixed && len(value) != width {
		return "must be " + strconv.Itoa(width) + " lowercase hex characters"
	}
	return ""
}

// CanonicalDigest lowercases value and zero-pads adler32 to 8 digits and md5
// to 32. The wire form is the result; Parse rejects anything else. Call this
// on a digest read from storage before building a message.
func CanonicalDigest(algo, value string) (string, error) {
	if !allowedChecksumAlgo(algo) {
		return "", fieldErr("checksum", "must be adler32, md5, sha256, or crc32")
	}
	v := strings.ToLower(strings.TrimSpace(value))
	if !isLowerHex(v) {
		return "", fieldErr("checksum", "must be hexadecimal")
	}
	if width, fixed := digestWidth(algo); fixed {
		if len(v) > width {
			return "", fieldErr("checksum", "is longer than the canonical width")
		}
		if len(v) < width {
			v = strings.Repeat("0", width-len(v)) + v
		}
	}
	return v, nil
}

func isCode(s string) bool {
	if s == "" || s[0] < 'A' || s[0] > 'Z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_':
		default:
			return false
		}
	}
	return true
}

func versionOK(v int) error {
	if v != Version {
		return fieldErr("v", "must be 1")
	}
	return nil
}
