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
	"fmt"
	"log/slog"
	"strconv"
)

// secret is a bearer token. JSON keeps the raw value. Formatting and slog
// always print redacted, including %#v, so a job logged by the queue does
// not leak the token.
type secret string

func (s secret) String() string { return "redacted" }

func (s secret) GoString() string { return "redacted" }

func (s secret) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, "redacted")
}

func (s secret) LogValue() slog.Value { return slog.StringValue("redacted") }

func (s secret) MarshalJSON() ([]byte, error) {
	return []byte(strconv.Quote(string(s))), nil
}

func (s *secret) UnmarshalJSON(data []byte) error {
	if s == nil {
		return fieldErr("token", "required")
	}
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*s = secret(raw)
	return nil
}

// String redacts the bearer token.
func (e Endpoint) String() string {
	return e.redacted()
}

// GoString redacts the bearer token.
func (e Endpoint) GoString() string {
	return e.redacted()
}

// Format redacts the bearer token for every verb.
func (e Endpoint) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, e.redacted())
}

// LogValue redacts the bearer token.
func (e Endpoint) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("url", e.URL),
		slog.String("rse", e.RSE),
		slog.String("rse_id", e.RSEID),
		slog.String("token", "redacted"),
	)
}

func (e Endpoint) redacted() string {
	return "{url:" + e.URL + " rse:" + e.RSE + " rse_id:" + e.RSEID + " token:redacted}"
}

// String redacts the bearer token.
func (r TokenReply) String() string { return r.redacted() }

// GoString redacts the bearer token.
func (r TokenReply) GoString() string { return r.redacted() }

// Format redacts the bearer token for every verb.
func (r TokenReply) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, r.redacted())
}

// LogValue redacts the bearer token.
func (r TokenReply) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Int("v", r.Version),
		slog.Int64("exp", r.Exp),
		slog.String("token", "redacted"),
		slog.Any("error", r.Error),
	)
}

func (r TokenReply) redacted() string {
	if r.Error != nil {
		return "{v:" + strconvItoa(r.Version) + " error:" + r.Error.Code + " token:redacted}"
	}
	return "{v:" + strconvItoa(r.Version) + " exp:" + strconvItoa64(r.Exp) + " token:redacted}"
}

func strconvItoa(n int) string {
	return strconv.Itoa(n)
}

func strconvItoa64(n int64) string {
	return strconv.FormatInt(n, 10)
}
