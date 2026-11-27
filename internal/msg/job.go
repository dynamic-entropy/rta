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
	"log/slog"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Lane is the priority lane Rucio selected when it submitted a job.
type Lane string

const (
	// LaneHigh is the high-priority lane.
	LaneHigh Lane = "high"
	// LaneNormal is the default lane.
	LaneNormal Lane = "normal"
	// LaneLow is the low-priority lane.
	LaneLow Lane = "low"
)

func (l Lane) validate() error {
	switch l {
	case LaneHigh, LaneNormal, LaneLow:
		return nil
	default:
		return fieldErr("lane", "must be high, normal, or low")
	}
}

// ChecksumMode selects which sides are checked against the file digests.
type ChecksumMode string

const (
	// ChecksumNone skips checksum verification.
	ChecksumNone ChecksumMode = "none"
	// ChecksumSource checks the source before the copy.
	ChecksumSource ChecksumMode = "source"
	// ChecksumTarget checks the destination after the copy.
	ChecksumTarget ChecksumMode = "target"
	// ChecksumBoth checks the source and the destination.
	ChecksumBoth ChecksumMode = "both"
)

// MaxSciTag is the inclusive upper bound of a SciTag flow label.
// The label is exp_id << 6 | activity_id and fits in 16 bits.
const MaxSciTag int64 = 65535

// MaxStreams is the largest X-Number-Of-Streams hint accepted on a job.
const MaxStreams int64 = 16

func (m ChecksumMode) validate() error {
	switch m {
	case ChecksumNone, ChecksumSource, ChecksumTarget, ChecksumBoth:
		return nil
	default:
		return fieldErr("options.checksum_mode", "must be none, source, target, or both")
	}
}

// CopyMode selects which storage endpoint drives the third-party copy.
type CopyMode string

const (
	// CopyPull sends COPY to the destination, which pulls from the source.
	CopyPull CopyMode = "pull"
	// CopyPush sends COPY to the source, which pushes to the destination.
	CopyPush CopyMode = "push"
)

func (m CopyMode) validate(field string) error {
	switch m {
	case CopyPull, CopyPush:
		return nil
	default:
		return fieldErr(field, "must be pull or push")
	}
}

// IPPreference selects the address family rta uses for its own dials.
type IPPreference string

const (
	// PreferAny leaves the choice to the dialer.
	PreferAny IPPreference = "any"
	// PreferV4 forces IPv4.
	PreferV4 IPPreference = "v4"
	// PreferV6 forces IPv6.
	PreferV6 IPPreference = "v6"
)

func (p IPPreference) validate() error {
	switch p {
	case PreferAny, PreferV4, PreferV6:
		return nil
	default:
		return fieldErr("options.ip_preference", "must be any, v4, or v6")
	}
}

// Endpoint is one storage URL plus the Rucio name, id, and bearer token.
// Formatting and slog redact Token.
type Endpoint struct {
	URL   string `json:"url"`
	RSE   string `json:"rse"`
	RSEID string `json:"rse_id"`
	Token secret `json:"token"`
}

func (e Endpoint) validate(prefix string) error {
	if err := validateURL(prefix+".url", e.URL); err != nil {
		return err
	}
	if err := validateNATSToken(prefix+".rse", e.RSE); err != nil {
		return err
	}
	if err := validateHexID(prefix+".rse_id", e.RSEID); err != nil {
		return err
	}
	return validateID(prefix+".token", string(e.Token))
}

// File is the replica named on a job.
type File struct {
	Scope     string            `json:"scope"`
	Name      string            `json:"name"`
	Size      int64             `json:"size"`
	Checksums map[string]string `json:"checksums"`
}

func (f File) validate(mode ChecksumMode, algo string) error {
	if err := validatePhrase("file.scope", f.Scope); err != nil {
		return err
	}
	if err := validatePhrase("file.name", f.Name); err != nil {
		return err
	}
	if f.Size < 0 {
		return fieldErr("file.size", "must not be negative")
	}
	if mode != ChecksumNone && len(f.Checksums) == 0 {
		return fieldErr("file.checksums", "required")
	}
	for _, name := range slices.Sorted(maps.Keys(f.Checksums)) {
		path := "file.checksums." + name
		if !allowedChecksumAlgo(name) {
			return fieldErr(path, "must be adler32, md5, sha256, or crc32")
		}
		if reason := digestReason(name, f.Checksums[name]); reason != "" {
			return fieldErr(path, reason)
		}
	}
	if mode != ChecksumNone {
		if _, ok := f.Checksums[algo]; !ok {
			return fieldErr("file.checksums."+algo, "required")
		}
	}
	return nil
}

// Options are the per-job copy controls.
type Options struct {
	ChecksumMode     ChecksumMode `json:"checksum_mode"`
	ChecksumAlgo     string       `json:"checksum_algo"`
	Overwrite        bool         `json:"overwrite"`
	StrictCopy       bool         `json:"strict_copy"`
	CreateParent     bool         `json:"create_parent"`
	CleanupOnFailure bool         `json:"cleanup_on_failure"`
	CopyMode         CopyMode     `json:"copy_mode"`
	FallbackPush     bool         `json:"fallback_push"`
	Streams          int64        `json:"streams"`
	TimeoutSeconds   int64        `json:"timeout_s"`
	SciTag           int64        `json:"scitag"`
	IPPreference     IPPreference `json:"ip_preference"`
}

func (o Options) validate() error {
	if err := o.ChecksumMode.validate(); err != nil {
		return err
	}
	if !allowedChecksumAlgo(o.ChecksumAlgo) {
		return fieldErr("options.checksum_algo", "must be adler32, md5, sha256, or crc32")
	}
	if err := o.CopyMode.validate("options.copy_mode"); err != nil {
		return err
	}
	if o.Streams < 1 || o.Streams > MaxStreams {
		return fieldErr("options.streams", "must be between 1 and 16")
	}
	if o.TimeoutSeconds < 0 {
		return fieldErr("options.timeout_s", "must not be negative")
	}
	if o.SciTag < 0 || o.SciTag > MaxSciTag {
		return fieldErr("options.scitag", "must be between 0 and 65535")
	}
	return o.IPPreference.validate()
}

// TransferJob is one HTTPS or WebDAV third-party copy.
//
// Decode wire JSON with ParseTransferJob or json.Unmarshal. Both ignore
// unknown fields and validate. json.Marshal validates again. NewTransferJob
// is the constructor for a value built in Go: a zero version becomes 1, a
// zero copy mode becomes pull, zero streams becomes 1, and a zero IP
// preference becomes any.
type TransferJob struct {
	Version     int             `json:"v"`
	TransferID  string          `json:"transfer_id"`
	RequestID   string          `json:"request_id"`
	Attempt     int64           `json:"attempt"`
	VO          string          `json:"vo"`
	Activity    string          `json:"activity"`
	Priority    int64           `json:"priority"`
	Lane        Lane            `json:"lane"`
	CreatedAt   time.Time       `json:"created_at"`
	ExpiresAt   time.Time       `json:"expires_at"`
	Sources     []Endpoint      `json:"sources"`
	Destination Endpoint        `json:"destination"`
	File        File            `json:"file"`
	Options     Options         `json:"options"`
	Metadata    json.RawMessage `json:"metadata"`
}

// jobWire is TransferJob without the JSON methods, so encoding does not recurse.
type jobWire TransferJob

var jobKeys = []string{
	"v", "transfer_id", "request_id", "attempt", "vo", "activity", "priority",
	"lane", "created_at", "expires_at", "sources", "destination", "file",
	"options", "metadata",
}

var endpointKeys = []string{"url", "rse", "rse_id", "token"}

var optionKeys = []string{
	"checksum_mode", "checksum_algo", "overwrite", "strict_copy", "create_parent",
	"cleanup_on_failure", "copy_mode", "fallback_push", "streams", "timeout_s",
	"scitag", "ip_preference",
}

// ParseTransferJob decodes a TransferJob. Unknown fields are ignored.
func ParseTransferJob(data []byte) (*TransferJob, error) {
	data = prepareWire(data)
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	if err := requireKeys(obj, "", jobKeys...); err != nil {
		return nil, err
	}
	sources, err := childArray(obj, "sources", "sources")
	if err != nil {
		return nil, err
	}
	for i, src := range sources {
		if err := requireKeys(src, "sources["+strconv.Itoa(i)+"]", endpointKeys...); err != nil {
			return nil, err
		}
	}
	dest, err := childObject(obj, "destination", "destination")
	if err != nil {
		return nil, err
	}
	if err := requireKeys(dest, "destination", endpointKeys...); err != nil {
		return nil, err
	}
	file, err := childObject(obj, "file", "file")
	if err != nil {
		return nil, err
	}
	if err := requireKeys(file, "file", "scope", "name", "size", "checksums"); err != nil {
		return nil, err
	}
	opts, err := childObject(obj, "options", "options")
	if err != nil {
		return nil, err
	}
	if err := requireKeys(opts, "options", optionKeys...); err != nil {
		return nil, err
	}
	var wire jobWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, wrapDecode(err)
	}
	job := TransferJob(wire)
	if err := job.Validate(); err != nil {
		return nil, err
	}
	return &job, nil
}

// NewTransferJob returns a validated copy of job with zero-value defaults applied.
// The caller's job is not modified. Slices, maps, and metadata are copied.
func NewTransferJob(job *TransferJob) (*TransferJob, error) {
	if job == nil {
		return nil, fieldErr("transfer_job", "required")
	}
	cp := cloneTransferJob(job)
	cp.applyDefaults()
	cp.canonicalizeDigests()
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	return cp, nil
}

func (j *TransferJob) canonicalizeDigests() {
	if j.File.Checksums == nil {
		return
	}
	for algo, sum := range j.File.Checksums {
		canonical, err := CanonicalDigest(algo, sum)
		if err != nil {
			continue
		}
		j.File.Checksums[algo] = canonical
	}
}

func (j *TransferJob) applyDefaults() {
	if j.Version == 0 {
		j.Version = Version
	}
	if j.Options.CopyMode == "" {
		j.Options.CopyMode = CopyPull
	}
	if j.Options.Streams == 0 {
		j.Options.Streams = 1
	}
	if j.Options.IPPreference == "" {
		j.Options.IPPreference = PreferAny
	}
}

func cloneTransferJob(in *TransferJob) *TransferJob {
	cp := *in
	if in.Sources != nil {
		cp.Sources = make([]Endpoint, len(in.Sources))
		copy(cp.Sources, in.Sources)
	}
	cp.File.Checksums = maps.Clone(in.File.Checksums)
	if in.Metadata != nil {
		cp.Metadata = append(json.RawMessage(nil), in.Metadata...)
	}
	return &cp
}

// Validate checks the semantic rules that sit on top of the JSON shape.
func (j *TransferJob) Validate() error {
	if j == nil {
		return fieldErr("transfer_job", "required")
	}
	if err := versionOK(j.Version); err != nil {
		return err
	}
	if err := validateNATSToken("transfer_id", j.TransferID); err != nil {
		return err
	}
	if err := validateHexID("request_id", j.RequestID); err != nil {
		return err
	}
	if j.Attempt < 0 {
		return fieldErr("attempt", "must not be negative")
	}
	if err := validateNATSToken("vo", j.VO); err != nil {
		return err
	}
	if err := validatePhrase("activity", j.Activity); err != nil {
		return err
	}
	if j.Priority < 0 {
		return fieldErr("priority", "must not be negative")
	}
	if err := j.Lane.validate(); err != nil {
		return err
	}
	if j.CreatedAt.IsZero() {
		return fieldErr("created_at", "required")
	}
	if j.ExpiresAt.IsZero() {
		return fieldErr("expires_at", "required")
	}
	if !j.ExpiresAt.After(j.CreatedAt) {
		return fieldErr("expires_at", "must be after created_at")
	}
	if len(j.Sources) == 0 {
		return fieldErr("sources", "must not be empty")
	}
	for i := range j.Sources {
		if err := j.Sources[i].validate("sources[" + strconv.Itoa(i) + "]"); err != nil {
			return err
		}
	}
	if err := j.Destination.validate("destination"); err != nil {
		return err
	}
	if err := j.File.validate(j.Options.ChecksumMode, j.Options.ChecksumAlgo); err != nil {
		return err
	}
	if err := j.Options.validate(); err != nil {
		return err
	}
	return validateMetadata("metadata", j.Metadata)
}

// UnmarshalJSON decodes and validates a TransferJob.
func (j *TransferJob) UnmarshalJSON(data []byte) error {
	if j == nil {
		return fieldErr("transfer_job", "required")
	}
	parsed, err := ParseTransferJob(data)
	if err != nil {
		return err
	}
	*j = *parsed
	return nil
}

// LogValue is the slog form. It redacts every bearer token and does not
// call MarshalJSON, which is the on-wire encoding and still contains them.
// The JSON handler prefers LogValue over MarshalJSON.
func (j TransferJob) LogValue() slog.Value {
	src := make([]slog.Attr, len(j.Sources))
	for i := range j.Sources {
		src[i] = slog.Attr{Key: strconv.Itoa(i), Value: j.Sources[i].LogValue()}
	}
	return slog.GroupValue(
		slog.Int("v", j.Version),
		slog.String("transfer_id", j.TransferID),
		slog.String("request_id", j.RequestID),
		slog.Int64("attempt", j.Attempt),
		slog.String("vo", j.VO),
		slog.String("activity", j.Activity),
		slog.Int64("priority", j.Priority),
		slog.String("lane", string(j.Lane)),
		slog.Time("created_at", j.CreatedAt),
		slog.Time("expires_at", j.ExpiresAt),
		slog.Attr{Key: "sources", Value: slog.GroupValue(src...)},
		slog.Attr{Key: "destination", Value: j.Destination.LogValue()},
		slog.String("file_scope", j.File.Scope),
		slog.String("file_name", j.File.Name),
		slog.Int64("file_size", j.File.Size),
		slog.Any("metadata", j.Metadata),
	)
}

// MarshalJSON validates j and encodes it.
func (j *TransferJob) MarshalJSON() ([]byte, error) {
	if j == nil {
		return nil, fieldErr("transfer_job", "required")
	}
	if err := j.Validate(); err != nil {
		return nil, err
	}
	wire := jobWire(*j)
	// slog's JSON handler encodes a surrounding struct with encoding/json,
	// which calls MarshalJSON and would otherwise publish the bearer tokens.
	// A direct marshal, including msg.Marshal, is not on that stack and keeps them.
	if loggingFromSlog() {
		for i := range wire.Sources {
			wire.Sources[i].Token = "redacted"
		}
		wire.Destination.Token = "redacted"
	}
	return marshalValue(wire)
}

func loggingFromSlog() bool {
	var pcs [24]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	for {
		frame, more := frames.Next()
		if strings.HasPrefix(frame.Function, "log/slog.") {
			return true
		}
		if !more {
			return false
		}
	}
}
