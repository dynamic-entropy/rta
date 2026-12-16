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
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// bearerPattern matches an HTTP bearer credential, scheme included.
// The scheme is case-insensitive. The token stops at whitespace, a
// quote, or a backslash, so a Bearer value inside JSON does not
// consume the rest of the object. A JWT and an opaque token have
// none of those characters.
var bearerPattern = regexp.MustCompile(`(?i)\bbearer\s+[^\s"\\]+`)

// jsonTokenPattern matches a JSON string field named token.
// The value may contain escaped characters. The key and spacing are kept.
var jsonTokenPattern = regexp.MustCompile(`(?i)("token"\s*:\s*")(?:\\.|[^"\\])*(")`)

// Redact wraps next so records do not contain bearer tokens or token fields.
//
// msg.Secret, Endpoint, TransferJob, and TokenReply already redact on the
// slog path, and encoding/json.Marshal of those values does too. Encode
// is the exception: it writes the raw token. Redact is the backstop for
// that payload, for a raw "token" attribute, and for a Bearer credential
// in a message or a string. The replacement text is msg.Redacted, the
// same placeholder those types emit. A nil next discards the record.
func Redact(next slog.Handler) slog.Handler {
	if next == nil {
		next = slog.DiscardHandler
	}
	return &redactHandler{next: next}
}

type redactHandler struct {
	next slog.Handler
}

func (h *redactHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *redactHandler) Handle(ctx context.Context, r slog.Record) error {
	out := slog.NewRecord(r.Time, r.Level, redactText(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		out.AddAttrs(redactAttr(a))
		return true
	})
	return h.next.Handle(ctx, out)
}

func (h *redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	safe := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		safe[i] = redactAttr(a)
	}
	return &redactHandler{next: h.next.WithAttrs(safe)}
}

func (h *redactHandler) WithGroup(name string) slog.Handler {
	return &redactHandler{next: h.next.WithGroup(name)}
}

func redactAttr(a slog.Attr) slog.Attr {
	if strings.EqualFold(a.Key, "token") {
		a.Value = slog.StringValue(msg.Redacted)
		return a
	}
	a.Value = redactValue(a.Value)
	return a
}

func redactValue(v slog.Value) slog.Value {
	v = v.Resolve()
	switch v.Kind() {
	case slog.KindString:
		return slog.StringValue(redactText(v.String()))
	case slog.KindGroup:
		attrs := v.Group()
		out := make([]slog.Attr, len(attrs))
		for i, a := range attrs {
			out[i] = redactAttr(a)
		}
		return slog.GroupValue(out...)
	case slog.KindAny:
		return redactAny(v.Any())
	default:
		return v
	}
}

func redactAny(v any) slog.Value {
	if v == nil {
		return slog.AnyValue(nil)
	}
	encoded, err := json.Marshal(v)
	if err != nil {
		return slog.AnyValue(v)
	}
	scrubbed := redactText(string(encoded))
	if scrubbed == string(encoded) {
		return slog.AnyValue(v)
	}
	switch v.(type) {
	case json.RawMessage, []byte:
		return slog.AnyValue(json.RawMessage(scrubbed))
	}
	if scrubbed != "" && (scrubbed[0] == '{' || scrubbed[0] == '[') {
		return slog.AnyValue(json.RawMessage(scrubbed))
	}
	return slog.StringValue(scrubbed)
}

func redactText(s string) string {
	// Token fields first, so a JSON string whose value is a bearer
	// credential is replaced whole. Bearer matching then cleans the
	// remaining free-form credentials.
	s = jsonTokenPattern.ReplaceAllString(s, `${1}`+msg.Redacted+`${2}`)
	return bearerPattern.ReplaceAllString(s, "Bearer "+msg.Redacted)
}
