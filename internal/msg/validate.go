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
	if strings.ContainsFunc(raw, unicode.IsSpace) {
		return fieldErr(field, "must not contain whitespace")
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
	return ""
}

func isAlgo(s string) bool {
	if s == "" || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func isHex(s string) bool {
	if s == "" {
		return false
	}
	return isHexOrEmpty(s)
}

func isHexOrEmpty(s string) bool {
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
