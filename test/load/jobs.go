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

package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

const (
	srcRSE = "LOAD_SRC"
	dstRSE = "LOAD_DST"
	srcID  = "11111111-1111-4111-8111-111111111111"
	dstID  = "22222222-2222-4222-8222-222222222222"
	voName = "atlas"
)

func newIDs(n int) ([]string, error) {
	var prefix [8]byte
	if _, err := rand.Read(prefix[:]); err != nil {
		return nil, err
	}
	p := hex.EncodeToString(prefix[:])
	out := make([]string, n)
	var seq [8]byte
	for i := range out {
		binary.BigEndian.PutUint64(seq[:], uint64(i))
		out[i] = p + hex.EncodeToString(seq[:])
	}
	return out, nil
}

func opaqueToken() string { return "opaque-load-token" }

func jwtExp(exp int64) string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`))
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"exp":` + strconv.FormatInt(exp, 10) + `}`))
	return header + "." + payload + ".x"
}

type jobSpec struct {
	id     string
	src    string
	dst    string
	token  string
	srcRSE string
	dstRSE string
	srcID  string
	dstID  string
	when   time.Time
}

func buildJob(spec jobSpec) (*msg.TransferJob, error) {
	if spec.srcRSE == "" {
		spec.srcRSE = srcRSE
	}
	if spec.dstRSE == "" {
		spec.dstRSE = dstRSE
	}
	if spec.srcID == "" {
		spec.srcID = srcID
	}
	if spec.dstID == "" {
		spec.dstID = dstID
	}
	if spec.when.IsZero() {
		spec.when = time.Now().UTC()
	}
	return msg.NewTransferJob(&msg.TransferJob{
		TransferID: spec.id,
		RequestID:  spec.id,
		Attempt:    1,
		VO:         voName,
		Activity:   "Load",
		Priority:   3,
		Lane:       msg.LaneNormal,
		CreatedAt:  spec.when.UTC(),
		ExpiresAt:  spec.when.UTC().Add(12 * time.Hour),
		Sources: []msg.Endpoint{{
			URL:   spec.src,
			RSE:   spec.srcRSE,
			RSEID: spec.srcID,
			Token: msg.Secret(spec.token),
		}},
		Destination: msg.Endpoint{
			URL:   spec.dst,
			RSE:   spec.dstRSE,
			RSEID: spec.dstID,
			Token: msg.Secret(spec.token),
		},
		// The wire form requires the checksums object even when the mode is none.
		File: msg.File{Scope: "load", Name: spec.id, Size: 1 << 20, Checksums: map[string]string{}},
		Options: msg.Options{
			ChecksumMode: msg.ChecksumNone,
			ChecksumAlgo: "adler32",
			StrictCopy:   true,
			CopyMode:     msg.CopyPull,
			Streams:      1,
			IPPreference: msg.PreferAny,
			// The size-based default is about 602s for a 1 MiB file.
			// A 1h soak holds the COPY longer than that, so the job
			// sets its own deadline.
			TimeoutSeconds: 7200,
		},
		Metadata: json.RawMessage(`{}`),
	})
}

func rseID(n int) string {
	return fmt.Sprintf("%08x-0000-4000-8000-%012x", n, n)
}
