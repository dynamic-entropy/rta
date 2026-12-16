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

package tpc

import (
	"net/http"
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestPushFallbackExclusions(t *testing.T) {
	pull := msg.PhaseTransfer
	cases := []struct {
		name    string
		enabled bool
		mode    msg.CopyMode
		phase   msg.Phase
		code    string
		want    bool
	}{
		{name: "5xx", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeEIO, want: true},
		{name: "timeout", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeETIMEDOUT, want: true},
		{name: "reset", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeECONNRESET, want: true},
		{name: "unsupported", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeEPROTONOSUPPORT, want: true},
		{name: "unknown", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeUnknown, want: true},
		{name: "eacces", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeEACCES, want: false},
		{name: "eperm", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeEPERM, want: false},
		{name: "enoent", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeENOENT, want: false},
		{name: "ecanceled", enabled: true, mode: msg.CopyPull, phase: pull, code: msg.CodeECANCELED, want: false},
		{name: "disabled", enabled: false, mode: msg.CopyPull, phase: pull, code: msg.CodeEIO, want: false},
		{name: "already push", enabled: true, mode: msg.CopyPush, phase: pull, code: msg.CodeEIO, want: false},
		{name: "preparation", enabled: true, mode: msg.CopyPull, phase: msg.PhasePreparation, code: msg.CodeEIO, want: false},
		{name: "finalization", enabled: true, mode: msg.CopyPull, phase: msg.PhaseFinalization, code: msg.CodeEIO, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := &msg.TransferError{Scope: msg.ScopeTransfer, Phase: tc.phase, Code: tc.code, Recoverable: true}
			if pushFallback(tc.enabled, tc.mode, err) != tc.want {
				t.Fatalf("push fallback %v", tc.want)
			}
			if pushFallback(tc.enabled, tc.mode, nil) {
				t.Fatal("nil error fell back")
			}
		})
	}
}

func TestNextSourcePolicy(t *testing.T) {
	copyPhase := msg.PhaseTransfer
	cases := []struct {
		name string
		mode msg.CopyMode
		err  *msg.TransferError
		want bool
	}{
		{
			name: "source 5xx",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeSource, Phase: msg.PhasePreparation, Code: msg.CodeEIO, HTTPStatus: http.StatusInternalServerError, Recoverable: true},
			want: true,
		},
		{
			name: "source enoent",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeSource, Phase: msg.PhasePreparation, Code: msg.CodeENOENT, HTTPStatus: http.StatusNotFound},
			want: true,
		},
		{
			name: "copy 5xx blamed on the source",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeEIO, HTTPStatus: http.StatusBadGateway, Recoverable: true},
			want: true,
		},
		{
			name: "copy 404 blamed on the source",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeENOENT, HTTPStatus: http.StatusNotFound},
			want: true,
		},
		{
			name: "source eacces",
			mode: msg.CopyPush,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeEACCES, HTTPStatus: http.StatusForbidden},
			want: false,
		},
		{
			name: "destination eacces",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeEACCES, HTTPStatus: http.StatusUnauthorized},
			want: false,
		},
		{
			name: "destination eexist",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeDestination, Phase: msg.PhasePreparation, Code: msg.CodeEEXIST, HTTPStatus: http.StatusPreconditionFailed},
			want: false,
		},
		{
			name: "destination parent",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeENOENT, HTTPStatus: http.StatusConflict},
			want: false,
		},
		{
			name: "marker failure stays a transfer error",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeEIO, Recoverable: true},
			want: false,
		},
		{
			name: "timeout does not change source",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeETIMEDOUT, Recoverable: true},
			want: false,
		},
		{
			name: "canceled",
			mode: msg.CopyPull,
			err:  &msg.TransferError{Scope: msg.ScopeTransfer, Phase: copyPhase, Code: msg.CodeECANCELED},
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if nextSource(tc.mode, tc.err) != tc.want {
				t.Fatalf("next source %v", tc.want)
			}
		})
	}
	if nextSource(msg.CopyPull, nil) {
		t.Fatal("nil error tried another source")
	}
}

func TestDispatchOrder(t *testing.T) {
	eio := &msg.TransferError{Scope: msg.ScopeTransfer, Phase: msg.PhaseTransfer, Code: msg.CodeEIO, HTTPStatus: http.StatusInternalServerError, Recoverable: true}
	missing := &msg.TransferError{Scope: msg.ScopeTransfer, Phase: msg.PhaseTransfer, Code: msg.CodeENOENT, HTTPStatus: http.StatusNotFound}
	denied := &msg.TransferError{Scope: msg.ScopeDestination, Phase: msg.PhasePreparation, Code: msg.CodeEACCES, HTTPStatus: http.StatusForbidden}
	canceled := &msg.TransferError{Scope: msg.ScopeTransfer, Phase: msg.PhaseTransfer, Code: msg.CodeECANCELED}
	cases := []struct {
		name string
		mode msg.CopyMode
		push bool
		more bool
		err  *msg.TransferError
		want fallbackStep
	}{
		{name: "5xx push before the next source", mode: msg.CopyPull, push: true, more: true, err: eio, want: stepPush},
		{name: "5xx next source when push is off", mode: msg.CopyPull, push: false, more: true, err: eio, want: stepSource},
		{name: "5xx push when no source remains", mode: msg.CopyPull, push: true, more: false, err: eio, want: stepPush},
		{name: "enoent skips push and tries the next source", mode: msg.CopyPull, push: true, more: true, err: missing, want: stepSource},
		{name: "enoent stops when it is the last source", mode: msg.CopyPull, push: true, more: false, err: missing, want: stepStop},
		{name: "destination eacces stops", mode: msg.CopyPull, push: true, more: true, err: denied, want: stepStop},
		{name: "canceled stops", mode: msg.CopyPull, push: true, more: true, err: canceled, want: stepStop},
		{name: "push failure can still change source", mode: msg.CopyPush, push: true, more: true, err: eio, want: stepSource},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dispatch(tc.mode, tc.push, tc.more, tc.err); got != tc.want {
				t.Fatalf("step %d want %d", got, tc.want)
			}
		})
	}
}
