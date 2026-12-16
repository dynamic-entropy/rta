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
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"unicode"

	"github.com/dynamic-entropy/rta/internal/msg"
)

const (
	// HeaderAuthorization is the active endpoint's bearer header.
	HeaderAuthorization = "Authorization"

	// HeaderTransferAuthorization is the passive endpoint's bearer header.
	// The active server strips the TransferHeader prefix and sends the
	// rest on its own GET or PUT.
	HeaderTransferAuthorization = "TransferHeaderAuthorization"

	bearerPrefix = "Bearer "
)

// ErrMode is returned when the copy mode is not pull or push.
var ErrMode = errors.New("copy mode must be pull or push")

// ErrToken is returned when a bearer token is empty or cannot be placed
// in one header field.
var ErrToken = errors.New("bearer token is empty or not a single header field")

// CopyHeaders is the bearer pair on a COPY request.
// Authorization is the active endpoint. TransferHeaderAuthorization is
// the passive endpoint.
type CopyHeaders struct {
	Authorization               string
	TransferHeaderAuthorization string
}

// Headers builds the COPY bearer headers for mode.
// Pull makes the destination active. Push makes the source active.
// An opaque token is copied through unchanged. The JWT exp is not read.
func Headers(mode msg.CopyMode, source, destination msg.Secret) (CopyHeaders, error) {
	if mode != msg.CopyPull && mode != msg.CopyPush {
		return CopyHeaders{}, ErrMode
	}
	if err := usable(source); err != nil {
		return CopyHeaders{}, fmt.Errorf("source: %w", err)
	}
	if err := usable(destination); err != nil {
		return CopyHeaders{}, fmt.Errorf("destination: %w", err)
	}
	active, passive := string(destination), string(source)
	if mode == msg.CopyPush {
		active, passive = string(source), string(destination)
	}
	return CopyHeaders{
		Authorization:               bearerPrefix + active,
		TransferHeaderAuthorization: bearerPrefix + passive,
	}, nil
}

// String redacts both bearer tokens.
func (h CopyHeaders) String() string { return h.redacted() }

// GoString redacts both bearer tokens.
func (h CopyHeaders) GoString() string { return h.redacted() }

// Format redacts both bearer tokens for every verb.
func (h CopyHeaders) Format(f fmt.State, _ rune) {
	_, _ = fmt.Fprint(f, h.redacted())
}

// LogValue redacts both bearer tokens. The raw values stay on the
// struct for Set; this is the same split msg uses for Secret.
func (h CopyHeaders) LogValue() slog.Value {
	redacted := bearerPrefix + msg.Redacted
	return slog.GroupValue(
		slog.String("authorization", redacted),
		slog.String("transfer_header_authorization", redacted),
	)
}

// MarshalJSON redacts both bearer tokens. Set is what writes them
// onto a request.
func (h CopyHeaders) MarshalJSON() ([]byte, error) {
	redacted := bearerPrefix + msg.Redacted
	return json.Marshal(struct {
		Authorization               string `json:"Authorization"`
		TransferHeaderAuthorization string `json:"TransferHeaderAuthorization"`
	}{redacted, redacted})
}

func (h CopyHeaders) redacted() string {
	redacted := bearerPrefix + msg.Redacted
	return "{Authorization:" + redacted + " TransferHeaderAuthorization:" + redacted + "}"
}

// Set writes the bearer headers onto dst using the WLCG header names.
// Header.Set is not used: it would rewrite TransferHeaderAuthorization
// to Transferheaderauthorization, and some storage elements compare
// that name with the spec spelling.
func (h CopyHeaders) Set(dst http.Header) {
	if dst == nil {
		return
	}
	// Header.Del looks up Go's canonical key. For this header that is
	// Transferheaderauthorization, which is not the WLCG spelling, so
	// the spec name is removed separately and then written as-is.
	dst.Del(HeaderAuthorization)
	dst.Del("Transferheaderauthorization")
	delete(dst, HeaderTransferAuthorization)
	dst[HeaderAuthorization] = []string{h.Authorization}
	dst[HeaderTransferAuthorization] = []string{h.TransferHeaderAuthorization}
}

func usable(tok msg.Secret) error {
	s := string(tok)
	if s == "" {
		return ErrToken
	}
	if strings.ContainsFunc(s, badHeaderRune) {
		return ErrToken
	}
	return nil
}

func badHeaderRune(r rune) bool {
	return unicode.IsSpace(r) || unicode.IsControl(r)
}
