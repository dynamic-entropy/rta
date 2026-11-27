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
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Duration is a time.Duration loaded from YAML or the environment.
//
// A string uses Go's units plus d for 24 hours: 300s, 10m, 1.5s, 7d,
// 1d12h. A bare integer, in YAML or in the environment, is a number of
// seconds. Convert to time.Duration with time.Duration(d).
type Duration time.Duration

// String renders a compact duration such as 30s, 2m, or 168h.
func (d Duration) String() string {
	return prettyDuration(time.Duration(d))
}

func prettyDuration(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	if s == "" {
		return "0s"
	}
	return s
}

// UnmarshalYAML accepts a duration string or an integer number of seconds.
// The node walk parses durations first and reports every bad field, so
// Decode only calls this for a scalar that has already parsed.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	if d == nil {
		return errors.New("duration is nil")
	}
	parsed, err := durationFromNode(value)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}

func durationFromNode(value *yaml.Node) (time.Duration, error) {
	if value == nil || value.Kind == yaml.AliasNode {
		return 0, errors.New("aliases are not allowed")
	}
	if value.Kind != yaml.ScalarNode {
		return 0, errors.New("must be a duration string or a number of seconds")
	}
	switch shortTag(value.Tag) {
	case "!!null":
		return 0, errors.New("must not be null")
	case "!!int":
		if !decimalInt(value.Value) {
			return 0, errors.New("must be a decimal number of seconds without a leading zero")
		}
		sec, err := strconv.ParseInt(strings.TrimPrefix(value.Value, "+"), 10, 64)
		if err != nil {
			return 0, errors.New("number of seconds is out of range")
		}
		return seconds(sec)
	case "!!str", "":
		return parseDuration(value.Value)
	case "!!float":
		return 0, errors.New("must not be a floating-point number")
	default:
		return 0, errors.New("must be a duration string or a number of seconds")
	}
}

func shortTag(tag string) string {
	const prefix = "tag:yaml.org,2002:"
	if rest, ok := strings.CutPrefix(tag, prefix); ok {
		return "!!" + rest
	}
	return tag
}

func parseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("must not be empty")
	}
	if strings.HasPrefix(s, "-") {
		return 0, errors.New("must be greater than or equal to 0")
	}
	if strings.Contains(s, "d") && strings.Contains(s, ".") {
		return 0, errors.New("fractional days are not supported")
	}
	if isDigits(s) {
		if len(s) > 1 && s[0] == '0' {
			return 0, errors.New("must not have a leading zero")
		}
		s += "s"
	}
	expanded, err := expandDays(s)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(expanded)
	if err != nil || d < 0 {
		return 0, errors.New("must be a duration such as 300s, 10m, or 7d")
	}
	return d, nil
}

func expandDays(s string) (string, error) {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] >= '0' && s[i] <= '9' {
			j := i + 1
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			if j < len(s) && s[j] == 'd' {
				digits := s[i:j]
				if len(digits) > 1 && digits[0] == '0' {
					return "", errors.New("must not have a leading zero")
				}
				n, err := strconv.ParseInt(digits, 10, 64)
				if err != nil {
					return "", errors.New("day count is out of range")
				}
				if n > math.MaxInt64/24 {
					return "", errors.New("overflows")
				}
				b.WriteString(strconv.FormatInt(n*24, 10))
				b.WriteByte('h')
				i = j + 1
				continue
			}
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String(), nil
}

func seconds(sec int64) (time.Duration, error) {
	if sec < 0 {
		return 0, errors.New("must be greater than or equal to 0")
	}
	if sec > int64(maxTTL/time.Second) {
		return 0, errors.New("overflows")
	}
	return time.Duration(sec * int64(time.Second)), nil
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func decimalInt(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '+' || s[0] == '-' {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	if len(s) > 1 && s[0] == '0' {
		return false
	}
	return isDigits(s)
}
