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

// Redacted is the only token text that formatting, slog, and
// encoding/json emit. Encode is the path that writes the raw token.
// internal/token uses the same placeholder when it scrubs a raw string.
const Redacted = "[redacted]"

// Secret is a bearer token. Every default encoding and log path prints
// [redacted]. Encode copies the raw value into a private wire struct.
type Secret string

// String returns [redacted].
func (s Secret) String() string { return Redacted }

// GoString returns [redacted].
func (s Secret) GoString() string { return Redacted }

// Format returns [redacted] for every verb.
func (s Secret) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, Redacted)
}

// LogValue returns [redacted].
func (s Secret) LogValue() slog.Value { return slog.StringValue(Redacted) }

// MarshalJSON returns the JSON string "[redacted]". It never emits the token.
func (s Secret) MarshalJSON() ([]byte, error) {
	return []byte(`"` + Redacted + `"`), nil
}

// UnmarshalJSON loads a wire token. Parse is the supported decoder.
func (s *Secret) UnmarshalJSON(data []byte) error {
	if s == nil {
		return fieldErr("token", "required")
	}
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*s = Secret(raw)
	return nil
}

func (s Secret) plaintext() string { return string(s) }

// String redacts the bearer token.
func (e Endpoint) String() string { return e.redacted() }

// GoString redacts the bearer token.
func (e Endpoint) GoString() string { return e.redacted() }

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
		slog.String("token", Redacted),
	)
}

func (e Endpoint) redacted() string {
	return "{url:" + e.URL + " rse:" + e.RSE + " rse_id:" + e.RSEID + " token:" + Redacted + "}"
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
	attrs := []slog.Attr{
		slog.Int("v", r.Version),
		slog.Int64("exp", r.Exp),
		slog.String("token", Redacted),
	}
	if r.Error != nil {
		attrs = append(attrs, slog.String("error_code", r.Error.Code))
	}
	return slog.GroupValue(attrs...)
}

func (r TokenReply) redacted() string {
	if r.Error != nil {
		return "{v:" + itoa(r.Version) + " error:" + r.Error.Code + " token:" + Redacted + "}"
	}
	return "{v:" + itoa(r.Version) + " exp:" + i64toa(r.Exp) + " token:" + Redacted + "}"
}

func itoa(n int) string { return i64toa(int64(n)) }

func i64toa(n int64) string { return strconv.FormatInt(n, 10) }
