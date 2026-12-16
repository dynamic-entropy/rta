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

package token

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"strings"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// Remaining reports exp-now for tok.
//
// The signature is not checked. known is false for an opaque token and
// for a JWT whose exp is missing or is not a unix-second NumericDate in
// [1, msg.MaxTokenExp]. A millisecond timestamp is unknown, so it is not
// treated as a lifetime of centuries. When known is false, remaining is
// zero and the caller skips the lifetime check.
//
// now is the caller's clock. This function does not apply token.margin
// and does not refresh.
func Remaining(tok msg.Secret, now time.Time) (remaining time.Duration, known bool) {
	exp, ok := unverifiedExp(string(tok))
	if !ok {
		return 0, false
	}
	return exp.Sub(now), true
}

func unverifiedExp(tok string) (time.Time, bool) {
	// A header value ("Bearer ...") is not the token. JWT segments have
	// no whitespace, so anything with a space is opaque to this check.
	if tok == "" || strings.ContainsFunc(tok, badHeaderRune) {
		return time.Time{}, false
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, ok := decodeSegment(parts[1])
	if !ok {
		return time.Time{}, false
	}
	var body struct {
		Exp json.RawMessage `json:"exp"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return time.Time{}, false
	}
	if len(body.Exp) == 0 || string(body.Exp) == "null" {
		return time.Time{}, false
	}
	var exp float64
	if err := json.Unmarshal(body.Exp, &exp); err != nil {
		return time.Time{}, false
	}
	return numericDate(exp)
}

func decodeSegment(seg string) ([]byte, bool) {
	if seg == "" {
		return nil, false
	}
	if raw, err := base64.RawURLEncoding.DecodeString(seg); err == nil {
		return raw, true
	}
	raw, err := base64.URLEncoding.DecodeString(seg)
	if err != nil {
		return nil, false
	}
	return raw, true
}

func numericDate(exp float64) (time.Time, bool) {
	if math.IsNaN(exp) || math.IsInf(exp, 0) || exp < 1 || exp > float64(msg.MaxTokenExp) {
		return time.Time{}, false
	}
	sec, frac := math.Modf(exp)
	nsec := int64(math.Round(frac * float64(time.Second)))
	if nsec >= int64(time.Second) {
		sec++
		nsec -= int64(time.Second)
	}
	return time.Unix(int64(sec), nsec), true
}
