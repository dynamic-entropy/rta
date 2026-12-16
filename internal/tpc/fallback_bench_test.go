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

// sink keeps the compiler from deleting the dispatch call.
var sink fallbackStep

func BenchmarkFallbackDispatch(b *testing.B) {
	errs := [...]*msg.TransferError{
		{Scope: msg.ScopeTransfer, Phase: msg.PhaseTransfer, Code: msg.CodeEIO, HTTPStatus: http.StatusInternalServerError, Recoverable: true},
		{Scope: msg.ScopeTransfer, Phase: msg.PhaseTransfer, Code: msg.CodeENOENT, HTTPStatus: http.StatusNotFound},
		{Scope: msg.ScopeDestination, Phase: msg.PhasePreparation, Code: msg.CodeEACCES, HTTPStatus: http.StatusForbidden},
		{Scope: msg.ScopeTransfer, Phase: msg.PhaseTransfer, Code: msg.CodeECANCELED},
	}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		sink = dispatch(msg.CopyPull, true, true, errs[i&3])
	}
}

func BenchmarkFallbackNextSource(b *testing.B) {
	err := &msg.TransferError{
		Scope:       msg.ScopeSource,
		Phase:       msg.PhasePreparation,
		Code:        msg.CodeENOENT,
		HTTPStatus:  http.StatusNotFound,
		Recoverable: false,
	}
	b.ReportAllocs()
	for b.Loop() {
		if nextSource(msg.CopyPull, err) {
			sink = stepSource
		} else {
			sink = stepStop
		}
	}
}
