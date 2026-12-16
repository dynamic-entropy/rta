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
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"strings"
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestHeadersPullAndPush(t *testing.T) {
	t.Parallel()
	src := msg.Secret("source-token")
	dst := msg.Secret("destination-token")

	pull, err := Headers(msg.CopyPull, src, dst)
	if err != nil {
		t.Fatal(err)
	}
	if pull.Authorization != "Bearer destination-token" {
		t.Fatalf("pull Authorization = %q", pull.Authorization)
	}
	if pull.TransferHeaderAuthorization != "Bearer source-token" {
		t.Fatalf("pull TransferHeaderAuthorization = %q", pull.TransferHeaderAuthorization)
	}

	push, err := Headers(msg.CopyPush, src, dst)
	if err != nil {
		t.Fatal(err)
	}
	if push.Authorization != "Bearer source-token" {
		t.Fatalf("push Authorization = %q", push.Authorization)
	}
	if push.TransferHeaderAuthorization != "Bearer destination-token" {
		t.Fatalf("push TransferHeaderAuthorization = %q", push.TransferHeaderAuthorization)
	}
}

func TestHeadersOpaqueTokenPassesThrough(t *testing.T) {
	t.Parallel()
	opaque := msg.Secret("macaroon-not-a-jwt")
	jwt := msg.Secret("eyJhbGciOiJub25lIn0.eyJzdWIiOiJzcmMifQ.sig")

	got, err := Headers(msg.CopyPush, opaque, jwt)
	if err != nil {
		t.Fatal(err)
	}
	if got.Authorization != "Bearer macaroon-not-a-jwt" {
		t.Fatalf("Authorization = %q", got.Authorization)
	}
	if got.TransferHeaderAuthorization != "Bearer "+string(jwt) {
		t.Fatalf("TransferHeaderAuthorization = %q", got.TransferHeaderAuthorization)
	}
}

func TestHeadersRejectsUnusable(t *testing.T) {
	t.Parallel()
	ok := msg.Secret("opaque-token")
	cases := []struct {
		name string
		mode msg.CopyMode
		src  msg.Secret
		dst  msg.Secret
	}{
		{name: "empty mode", src: ok, dst: ok},
		{name: "stream", mode: "stream", src: ok, dst: ok},
		{name: "empty source", mode: msg.CopyPull, dst: ok},
		{name: "empty destination", mode: msg.CopyPull, src: ok},
		{name: "source newline", mode: msg.CopyPull, src: "bad\ntoken", dst: ok},
		{name: "destination space", mode: msg.CopyPush, src: ok, dst: "bad token"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := Headers(tc.mode, tc.src, tc.dst); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestCopyHeadersFormattingRedacts(t *testing.T) {
	t.Parallel()
	got, err := Headers(msg.CopyPull, "source-token", "destination-token")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("copy", "headers", got)
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	rendered := []string{
		buf.String(),
		string(encoded),
		fmt.Sprintf("%v", got),
		fmt.Sprintf("%+v", got),
		fmt.Sprintf("%#v", got),
	}
	for _, line := range rendered {
		if strings.Contains(line, "source-token") || strings.Contains(line, "destination-token") {
			t.Fatalf("token leaked: %s", line)
		}
	}
	if got.Authorization != "Bearer destination-token" {
		t.Fatalf("formatting changed the header to %q", got.Authorization)
	}
}

func TestHeadersOnRequestUseSpecNames(t *testing.T) {
	t.Parallel()
	got, err := Headers(msg.CopyPull, "source-token", "destination-token")
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "COPY", "https://se.example/dst", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Header.Set stores Go's canonical name, not the WLCG spelling.
	req.Header["Transferheaderauthorization"] = []string{"Bearer stale"}
	req.Header.Set(HeaderAuthorization, "Bearer stale")
	got.Set(req.Header)
	dump, err := httputil.DumpRequestOut(req, false)
	if err != nil {
		t.Fatal(err)
	}
	text := string(dump)
	for _, want := range []string{
		"Authorization: Bearer destination-token",
		"TransferHeaderAuthorization: Bearer source-token",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("dump missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "Transferheaderauthorization") || strings.Contains(text, "stale") {
		t.Fatalf("header was canonicalized or left stale:\n%s", text)
	}
}
