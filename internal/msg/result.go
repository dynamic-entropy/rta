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
	"time"
)

// Status is the terminal outcome of a transfer.
// CANCELED is spelled with one L, matching the wire value.
type Status string

const (
	// StatusDone means the copy finished and the post-checks passed.
	StatusDone Status = "DONE"
	// StatusFailed means the copy or a check failed.
	StatusFailed Status = "FAILED"
	// StatusCanceled means the job was cancelled before a result was committed.
	StatusCanceled Status = "CANCELED"
)

func (s Status) validate() error {
	switch s {
	case StatusDone, StatusFailed, StatusCanceled:
		return nil
	default:
		return fieldErr("state", "must be DONE, FAILED, or CANCELED")
	}
}

// IPVersion is the address family observed in a COPY performance marker.
type IPVersion string

const (
	// ObservedV4 means RemoteConnections showed IPv4.
	ObservedV4 IPVersion = "ipv4"
	// ObservedV6 means RemoteConnections showed IPv6.
	ObservedV6 IPVersion = "ipv6"
)

func (v IPVersion) validate(field string) error {
	switch v {
	case ObservedV4, ObservedV6:
		return nil
	default:
		return fieldErr(field, "must be ipv4 or ipv6")
	}
}

// Scope is the side of the transfer an error is attributed to.
type Scope string

const (
	// ScopeSource attributes the error to the source storage.
	ScopeSource Scope = "SOURCE"
	// ScopeDestination attributes the error to the destination storage.
	ScopeDestination Scope = "DESTINATION"
	// ScopeTransfer attributes the error to the transfer as a whole.
	ScopeTransfer Scope = "TRANSFER"
)

func (s Scope) validate() error {
	switch s {
	case ScopeSource, ScopeDestination, ScopeTransfer:
		return nil
	default:
		return fieldErr("error.scope", "must be SOURCE, DESTINATION, or TRANSFER")
	}
}

// Phase is the step inside the transfer where an error was raised.
type Phase string

const (
	// PhasePreparation is the pre-copy checks.
	PhasePreparation Phase = "PREPARATION"
	// PhaseTransfer is the COPY itself.
	PhaseTransfer Phase = "TRANSFER"
	// PhaseFinalization is the post-copy checks and cleanup.
	PhaseFinalization Phase = "FINALIZATION"
)

func (p Phase) validate() error {
	switch p {
	case PhasePreparation, PhaseTransfer, PhaseFinalization:
		return nil
	default:
		return fieldErr("error.phase", "must be PREPARATION, TRANSFER, or FINALIZATION")
	}
}

const (
	// CodeEACCES is the code for HTTP 401 and 403.
	CodeEACCES = "EACCES"
	// CodeEPERM is the code for an operation the server refuses as not permitted.
	CodeEPERM = "EPERM"
	// CodeENOENT is the code for HTTP 404 and for a missing parent (409).
	CodeENOENT = "ENOENT"
	// CodeEEXIST is the code for HTTP 412 when overwrite is off.
	CodeEEXIST = "EEXIST"
	// CodeENOSPC is the code for HTTP 507.
	CodeENOSPC = "ENOSPC"
	// CodeECANCELED is the code for a cancelled copy.
	CodeECANCELED = "ECANCELED"
	// CodeTokenExpired means a token was too short and refresh did not fix it.
	CodeTokenExpired = "TOKEN_EXPIRED"
)

// Checksum is the digest pair reported on a result.
type Checksum struct {
	Algo        string `json:"algo"`
	Source      string `json:"source,omitempty"`
	Destination string `json:"destination,omitempty"`
}

func (c *Checksum) validate() error {
	if c == nil {
		return nil
	}
	if !isAlgo(c.Algo) {
		return fieldErr("checksum.algo", "algorithm must match [a-z][a-z0-9]*")
	}
	if !isHexOrEmpty(c.Source) {
		return fieldErr("checksum.source", "must be hexadecimal")
	}
	if !isHexOrEmpty(c.Destination) {
		return fieldErr("checksum.destination", "must be hexadecimal")
	}
	return nil
}

// TransferError is the structured failure carried on a result.
// Message keeps the FTS shape "<SCOPE> [<errno>] <text>" so Rucio's
// suspicious-replica patterns still match. Code is an open set.
type TransferError struct {
	Scope       Scope  `json:"scope"`
	Phase       Phase  `json:"phase"`
	Code        string `json:"code"`
	HTTPStatus  int    `json:"http_status,omitempty"`
	Recoverable bool   `json:"recoverable"`
	Message     string `json:"message"`
}

func (e *TransferError) validate() error {
	if e == nil {
		return fieldErr("error", "required")
	}
	if err := e.Scope.validate(); err != nil {
		return err
	}
	if err := e.Phase.validate(); err != nil {
		return err
	}
	if !isCode(e.Code) {
		return fieldErr("error.code", "must match [A-Z][A-Z0-9_]*")
	}
	if e.HTTPStatus != 0 && (e.HTTPStatus < 100 || e.HTTPStatus > 599) {
		return fieldErr("error.http_status", "must be between 100 and 599")
	}
	return validatePhrase("error.message", e.Message)
}

// DstFile describes the file already stored at the destination.
// It is required when the error code is EEXIST.
type DstFile struct {
	Size          int64  `json:"size"`
	ChecksumType  string `json:"checksum_type"`
	ChecksumValue string `json:"checksum_value"`
}

func (d *DstFile) validate() error {
	if d == nil {
		return nil
	}
	if d.Size < 0 {
		return fieldErr("dst_file.size", "must not be negative")
	}
	if !isAlgo(d.ChecksumType) {
		return fieldErr("dst_file.checksum_type", "algorithm must match [a-z][a-z0-9]*")
	}
	if !isHex(d.ChecksumValue) {
		return fieldErr("dst_file.checksum_value", "must be hexadecimal")
	}
	return nil
}

// TransferResult is the terminal report for one job.
//
// A zero version passed to NewTransferResult becomes 1. SourceURLUsed,
// CopyModeUsed, and IPVersion are omitted from JSON when empty. Error,
// Checksum, and DstFile encode as null when nil.
type TransferResult struct {
	Version          int             `json:"v"`
	TransferID       string          `json:"transfer_id"`
	RequestID        string          `json:"request_id"`
	Attempt          int64           `json:"attempt"`
	AgentID          string          `json:"agent_id"`
	Delivery         int64           `json:"delivery"`
	State            Status          `json:"state"`
	SourceURLUsed    string          `json:"source_url_used,omitempty"`
	CopyModeUsed     CopyMode        `json:"copy_mode_used,omitempty"`
	IPVersion        IPVersion       `json:"ip_version,omitempty"`
	SubmittedAt      time.Time       `json:"submitted_at"`
	StartedAt        time.Time       `json:"started_at"`
	FinishedAt       time.Time       `json:"finished_at"`
	Bytes            int64           `json:"bytes"`
	AvgThroughputBps int64           `json:"avg_throughput_bps"`
	Checksum         *Checksum       `json:"checksum"`
	Error            *TransferError  `json:"error"`
	DstFile          *DstFile        `json:"dst_file"`
	Metadata         json.RawMessage `json:"metadata"`
}

// resultWire is TransferResult without the JSON methods, so encoding does not recurse.
type resultWire TransferResult

var resultKeys = []string{
	"v", "transfer_id", "request_id", "attempt", "agent_id", "delivery", "state",
	"submitted_at", "started_at", "finished_at", "bytes", "avg_throughput_bps",
	"metadata",
}

// ParseTransferResult decodes a TransferResult. Unknown fields are ignored.
func ParseTransferResult(data []byte) (*TransferResult, error) {
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	if err := requireKeys(obj, "", resultKeys...); err != nil {
		return nil, err
	}
	if err := requirePresentObject(obj, "error", "scope", "phase", "code", "recoverable", "message"); err != nil {
		return nil, err
	}
	if err := requirePresentObject(obj, "dst_file", "size", "checksum_type", "checksum_value"); err != nil {
		return nil, err
	}
	if err := requirePresentObject(obj, "checksum", "algo"); err != nil {
		return nil, err
	}
	var wire resultWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, wrapDecode(err)
	}
	result := TransferResult(wire)
	if err := rejectExplicitOptional(&result, obj); err != nil {
		return nil, err
	}
	if err := result.Validate(); err != nil {
		return nil, err
	}
	return &result, nil
}

func requirePresentObject(obj map[string]json.RawMessage, key string, fields ...string) error {
	raw, ok := obj[key]
	if !ok || isNull(raw) {
		return nil
	}
	child, err := childObject(obj, key, key)
	if err != nil {
		return err
	}
	return requireKeys(child, key, fields...)
}

func rejectExplicitOptional(r *TransferResult, obj map[string]json.RawMessage) error {
	if hasKey(obj, "source_url_used") {
		if err := validateURL("source_url_used", r.SourceURLUsed); err != nil {
			return err
		}
	}
	if hasKey(obj, "copy_mode_used") {
		if err := r.CopyModeUsed.validate("copy_mode_used"); err != nil {
			return err
		}
	}
	if hasKey(obj, "ip_version") {
		if err := r.IPVersion.validate("ip_version"); err != nil {
			return err
		}
	}
	if raw, ok := obj["error"]; ok && !isNull(raw) && r.Error != nil {
		var errObj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &errObj); err != nil {
			return wrapDecodeField("error", err)
		}
		if _, present := errObj["http_status"]; present && (r.Error.HTTPStatus < 100 || r.Error.HTTPStatus > 599) {
			return fieldErr("error.http_status", "must be between 100 and 599")
		}
	}
	return nil
}

// NewTransferResult returns a validated copy of r.
// A zero version becomes 1. The caller's result is not modified.
func NewTransferResult(r *TransferResult) (*TransferResult, error) {
	if r == nil {
		return nil, fieldErr("transfer_result", "required")
	}
	cp := cloneTransferResult(r)
	if cp.Version == 0 {
		cp.Version = Version
	}
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	return cp, nil
}

func cloneTransferResult(in *TransferResult) *TransferResult {
	cp := *in
	if in.Metadata != nil {
		cp.Metadata = append(json.RawMessage(nil), in.Metadata...)
	}
	if in.Checksum != nil {
		c := *in.Checksum
		cp.Checksum = &c
	}
	if in.Error != nil {
		e := *in.Error
		cp.Error = &e
	}
	if in.DstFile != nil {
		d := *in.DstFile
		cp.DstFile = &d
	}
	return &cp
}

// Validate checks the semantic rules for a result.
func (r *TransferResult) Validate() error {
	if r == nil {
		return fieldErr("transfer_result", "required")
	}
	if err := versionOK(r.Version); err != nil {
		return err
	}
	if err := validateID("transfer_id", r.TransferID); err != nil {
		return err
	}
	if err := validateID("request_id", r.RequestID); err != nil {
		return err
	}
	if r.Attempt < 0 {
		return fieldErr("attempt", "must not be negative")
	}
	if err := validateID("agent_id", r.AgentID); err != nil {
		return err
	}
	if r.Delivery < 0 {
		return fieldErr("delivery", "must not be negative")
	}
	if err := r.State.validate(); err != nil {
		return err
	}
	if r.State == StatusDone || r.SourceURLUsed != "" {
		if err := validateURL("source_url_used", r.SourceURLUsed); err != nil {
			return err
		}
	}
	if r.State == StatusDone || r.CopyModeUsed != "" {
		if err := r.CopyModeUsed.validate("copy_mode_used"); err != nil {
			return err
		}
	}
	if r.IPVersion != "" {
		if err := r.IPVersion.validate("ip_version"); err != nil {
			return err
		}
	}
	if r.SubmittedAt.IsZero() {
		return fieldErr("submitted_at", "required")
	}
	if r.StartedAt.IsZero() {
		return fieldErr("started_at", "required")
	}
	if r.FinishedAt.IsZero() {
		return fieldErr("finished_at", "required")
	}
	if r.StartedAt.Before(r.SubmittedAt) {
		return fieldErr("started_at", "must not be before submitted_at")
	}
	if r.FinishedAt.Before(r.StartedAt) {
		return fieldErr("finished_at", "must not be before started_at")
	}
	if r.Bytes < 0 {
		return fieldErr("bytes", "must not be negative")
	}
	if r.AvgThroughputBps < 0 {
		return fieldErr("avg_throughput_bps", "must not be negative")
	}
	if err := r.Checksum.validate(); err != nil {
		return err
	}
	switch r.State {
	case StatusDone:
		if r.Error != nil {
			return fieldErr("error", "must be null when state is DONE")
		}
	case StatusFailed:
		if r.Error == nil {
			return fieldErr("error", "required")
		}
	}
	if r.Error != nil {
		if err := r.Error.validate(); err != nil {
			return err
		}
		if r.Error.Code == CodeEEXIST && r.DstFile == nil {
			return fieldErr("dst_file", "required")
		}
	}
	if err := r.DstFile.validate(); err != nil {
		return err
	}
	return validateMetadata("metadata", r.Metadata)
}

// UnmarshalJSON decodes and validates a TransferResult.
func (r *TransferResult) UnmarshalJSON(data []byte) error {
	if r == nil {
		return fieldErr("transfer_result", "required")
	}
	parsed, err := ParseTransferResult(data)
	if err != nil {
		return err
	}
	*r = *parsed
	return nil
}

// MarshalJSON validates r and encodes it.
func (r *TransferResult) MarshalJSON() ([]byte, error) {
	if r == nil {
		return []byte("null"), nil
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(resultWire(*r))
}
