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
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"syscall"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc/classify"
	"github.com/dynamic-entropy/rta/internal/webdav"
)

// Job is one third-party copy plus the pre- and post-transfer steps.
//
// StrictCopy runs only Copy. Otherwise Transfer follows the FTS order:
// source checksum, destination existence, parent MKCOL, Copy, destination
// size, destination checksum, and cleanup. ChecksumAlgo empty means
// adler32. Comparison ignores case and leading zeros.
type Job struct {
	// Copy is the COPY itself. Size is the expected object size when
	// the source was not read. ChecksumMode selects which sides are
	// checked.
	Copy Request
	// ChecksumAlgo is the digest algorithm. Empty means adler32.
	ChecksumAlgo string
	// ExpectedChecksum is Rucio's digest for ChecksumAlgo.
	ExpectedChecksum string
	// CreateParent creates missing parent collections when the
	// destination file is not already there. An overwrite deletes
	// the file and does not create parents: they already exist.
	CreateParent bool
	// StrictCopy skips checksums, the existence check, MKCOL, the
	// size check, and cleanup.
	StrictCopy bool
	// CleanupOnFailure deletes the destination after a failed Copy
	// or a failed finalization check. EEXIST does not delete. A 404
	// from that DELETE is success.
	CleanupOnFailure bool
	// Sources, when non-empty, are tried in order. Each endpoint
	// contributes its URL and bearer. An empty Sources uses Copy.Source
	// and Copy.SourceToken as the only source. RSE and RSEID are not
	// sent on the wire; source_url_used is the endpoint URL unchanged.
	Sources []msg.Endpoint
	// FallbackPush retries a failed pull as push. It stays off unless
	// set. EACCES, EPERM, ENOENT, and ECANCELED do not retry, and
	// streaming is not a fallback. Push is tried before the next source.
	FallbackPush bool
	// Tokens, when set, refreshes the destination bearer before the
	// final size and checksum read and again before cleanup.
	Tokens *token.Client
	// Destination names the refresh for the destination RSE.
	// It is used only when Tokens is set.
	Destination token.Subject
	// Log receives skip and cleanup warnings. Bearer tokens are
	// redacted. Nil discards the log.
	Log *slog.Logger
	// NoteCopyStart runs immediately before the COPY request is sent.
	// Nil skips the call. A multi-source attempt calls it once per COPY.
	NoteCopyStart func()
	// NoteCopySuccess runs after COPY has succeeded and before
	// finalization. A true result means an external cancel already
	// fired: the copy is still success, finalization is skipped, and
	// the destination is not deleted. Nil returns false.
	NoteCopySuccess func() bool
}

// Report is the outcome of Transfer.
//
// A nil Error means every step that ran succeeded. Error is set, and
// Transfer returns a nil Go error, when a step failed in a way the
// supervisor should publish. Cancelling the context returns ctx.Err()
// and a nil Report.
//
// Outcome is the COPY result when COPY ran. DstFile is set for EEXIST
// when the existing file's size and checksum were read. Checksum carries
// digests that were read; a skipped side is empty.
type Report struct {
	Outcome  *Outcome
	Error    *msg.TransferError
	DstFile  *msg.DstFile
	Checksum *msg.Checksum
	// SourceURLUsed is the source URL of the attempt that succeeded,
	// or of the last attempt on failure. It is copied from the job
	// and is not rewritten when davs or dav is sent as https or http.
	SourceURLUsed string
	// CopyModeUsed is pull or push: the mode that succeeded, or the
	// last mode tried when the transfer failed.
	CopyModeUsed msg.CopyMode
}

// Transfer runs the pre- and post-transfer steps around Copy.
//
// A checksum the server does not support (ENOSYS, ENOTSUP, a missing
// Digest header, or an algorithm it did not return) is skipped with a
// warning. The destination bearer is refreshed before finalization when
// Tokens is set. Cleanup runs after a failed Copy or a failed size or
// checksum check, except for EEXIST and except when cleanup is disabled.
// Several sources are tried in order. fallback_push retries a failed
// pull as push. Both stay on this engine's HTTP client.
func (e *Engine) Transfer(ctx context.Context, job Job) (*Report, error) {
	if e == nil || e.web == nil {
		return nil, errors.New("nil copy engine")
	}
	if ctx == nil {
		return nil, errors.New("nil context")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateTransfer(job); err != nil {
		return nil, err
	}
	// One source and no push fallback keeps the straight path. The
	// shared client is the only HTTP stack either path uses.
	if useFast(job) {
		job = applyOnlySource(job)
		var rep *Report
		var err error
		if job.StrictCopy {
			rep, err = e.strictCopy(ctx, job)
		} else {
			rep, err = e.checkedCopy(ctx, job)
		}
		stampReport(rep, job.Copy.Source, job.Copy.Mode)
		return rep, err
	}
	return e.transferSources(ctx, job, sourceList(job))
}

func (e *Engine) strictCopy(ctx context.Context, job Job) (*Report, error) {
	out, _, err := e.copyNoted(ctx, job)
	if err != nil {
		return nil, err
	}
	return &Report{Outcome: out, Error: out.Error}, nil
}

// copyNoted sends one COPY and tells the caller when success has won
// against a cancel that arrived as the response completed. won is true
// only after a successful COPY whose NoteCopySuccess says the cancel
// lost. Finalization must not run in that case: the context is already
// cancelled, and deleting the destination would throw away a finished file.
func (e *Engine) copyNoted(ctx context.Context, job Job) (out *Outcome, won bool, err error) {
	if job.NoteCopyStart != nil {
		job.NoteCopyStart()
	}
	out, err = e.Copy(ctx, job.Copy)
	if err != nil || out == nil || out.Error != nil {
		return out, false, err
	}
	if job.NoteCopySuccess != nil && job.NoteCopySuccess() {
		return out, true, nil
	}
	return out, false, nil
}

// DeleteDestination removes a partial file after a cancelled COPY.
// ctx must not be the cancelled transfer context. A 404 is success.
// The destination bearer is refreshed when Tokens is set and the
// current token will not cover the delete.
func (e *Engine) DeleteDestination(ctx context.Context, job Job) {
	if e == nil || e.web == nil || ctx == nil {
		return
	}
	e.cleanup(ctx, job, job.Copy.DestinationToken, jobLogger(job.Log))
}

func (e *Engine) checkedCopy(ctx context.Context, job Job) (*Report, error) {
	log := jobLogger(job.Log)
	algo := checksumAlgo(job.ChecksumAlgo)
	mode := job.Copy.ChecksumMode
	if mode == "" {
		mode = msg.ChecksumNone
	}

	var sourceSum string
	sourceSize := int64(-1)
	if checksSource(mode) {
		probe, terr, err := e.readChecksum(ctx, job.Copy.Source, string(job.Copy.SourceToken), algo, msg.ScopeSource, msg.PhasePreparation, "source", log)
		if err != nil {
			return nil, err
		}
		if terr != nil {
			return &Report{Error: terr}, nil
		}
		if probe.size >= 0 {
			sourceSize = probe.size
		}
		if !probe.skip {
			sourceSum = probe.sum
			terr, err = matchExpected(msg.ScopeSource, msg.PhasePreparation, "source", algo, sourceSum, job.ExpectedChecksum, log)
			if err != nil {
				return nil, err
			}
			if terr != nil {
				return &Report{Error: terr}, nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if rep, err := e.prepareDest(ctx, job, algo); err != nil || rep != nil {
		return rep, err
	}

	out, won, err := e.copyNoted(ctx, job)
	if err != nil {
		return nil, err
	}
	if won {
		return &Report{Outcome: out}, nil
	}
	if out.Error != nil {
		return e.copyFailed(ctx, job, algo, out, log)
	}

	destToken, terr, err := refreshDest(ctx, job, job.Copy.DestinationToken)
	if err != nil {
		return nil, err
	}
	if terr != nil {
		// The copy is on disk, but finalization could not be authorized.
		// FTS leaves the file when the refresh inside the size stat fails.
		return &Report{Outcome: out, Error: terr}, nil
	}
	return e.finalize(ctx, job, mode, algo, sourceSum, sourceSize, destToken, out, log)
}

type sumProbe struct {
	sum  string
	size int64
	skip bool
}

func (e *Engine) readChecksum(ctx context.Context, rawURL, bearer, algo string, scope msg.Scope, phase msg.Phase, side string, log *slog.Logger) (sumProbe, *msg.TransferError, error) {
	meta, err := e.web.Head(ctx, rawURL, bearer, algo)
	if err != nil {
		if unsupported(err) {
			logSkip(log, side, algo, "ENOTSUP")
			return sumProbe{size: -1, skip: true}, nil, nil
		}
		terr, cerr := webErr(scope, phase, err)
		return sumProbe{size: -1}, terr, cerr
	}
	if meta == nil || !meta.Exists {
		terr, cerr := classified(scope, phase, classify.ENOENT, "")
		return sumProbe{size: -1}, terr, cerr
	}
	sum, ok := digestValue(algo, meta)
	if !ok {
		logSkip(log, side, algo, skipReason(meta))
		return sumProbe{size: meta.Size, skip: true}, nil, nil
	}
	return sumProbe{sum: sum, size: meta.Size}, nil, nil
}

func (e *Engine) prepareDest(ctx context.Context, job Job, algo string) (*Report, error) {
	bearer := string(job.Copy.DestinationToken)
	dest := job.Copy.Destination
	// Ask for the digest on this HEAD when a miss has to become EEXIST.
	// Overwrite deletes the file, so the digest would be thrown away.
	var want []string
	if !job.Copy.Overwrite {
		want = []string{algo}
	}
	meta, err := e.web.Stat(ctx, dest, bearer, want...)
	if err != nil {
		terr, cerr := webErr(msg.ScopeDestination, msg.PhasePreparation, err)
		if cerr != nil || terr == nil {
			return nil, cerr
		}
		return &Report{Error: terr}, nil
	}
	if meta != nil && meta.Exists {
		if !job.Copy.Overwrite {
			return existReport(algo, meta)
		}
		if err := e.web.Delete(ctx, dest, bearer); err != nil && !webdav.IsNotExist(err) {
			terr, cerr := webErr(msg.ScopeDestination, msg.PhasePreparation, err)
			if cerr != nil || terr == nil {
				return nil, cerr
			}
			return &Report{Error: terr}, nil
		}
		// The file was here, so its parents exist. Skip MKCOL.
		return nil, nil
	}
	if job.CreateParent {
		if err := e.web.MkcolParents(ctx, dest, bearer); err != nil {
			terr, cerr := webErr(msg.ScopeDestination, msg.PhasePreparation, err)
			if cerr != nil || terr == nil {
				return nil, cerr
			}
			return &Report{Error: terr}, nil
		}
	}
	return nil, nil
}

func existReport(algo string, meta *webdav.Meta) (*Report, error) {
	dst, ok := dstFrom(algo, meta)
	if !ok {
		terr, err := classified(msg.ScopeDestination, msg.PhasePreparation, classify.EIO, "Destination file exists and its checksum could not be read")
		if err != nil {
			return nil, err
		}
		return &Report{Error: terr}, nil
	}
	terr, err := classified(msg.ScopeDestination, msg.PhasePreparation, classify.EEXIST, "")
	if err != nil {
		return nil, err
	}
	return &Report{Error: terr, DstFile: dst}, nil
}

func (e *Engine) copyFailed(ctx context.Context, job Job, algo string, out *Outcome, log *slog.Logger) (*Report, error) {
	rep := &Report{Outcome: out, Error: out.Error}
	if out.Error != nil && out.Error.Code == msg.CodeEEXIST {
		rep.DstFile = e.existingDst(ctx, job, algo)
		return rep, nil
	}
	e.cleanup(ctx, job, job.Copy.DestinationToken, log)
	return rep, nil
}

// existingDst reads the destination after EEXIST. A stat failure leaves
// the report without dst_file, matching a destination that did not
// return a size and a checksum.
func (e *Engine) existingDst(ctx context.Context, job Job, algo string) *msg.DstFile {
	meta, err := e.web.Stat(ctx, job.Copy.Destination, string(job.Copy.DestinationToken), algo)
	if err != nil {
		return nil
	}
	dst, ok := dstFrom(algo, meta)
	if !ok {
		return nil
	}
	return dst
}

func (e *Engine) finalize(ctx context.Context, job Job, mode msg.ChecksumMode, algo, sourceSum string, sourceSize int64, destToken msg.Secret, out *Outcome, log *slog.Logger) (*Report, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var want []string
	if checksTarget(mode) {
		want = []string{algo}
	}
	meta, err := e.web.Head(ctx, job.Copy.Destination, string(destToken), want...)
	if err != nil || meta == nil || !meta.Exists {
		terr, cerr := absent(msg.ScopeDestination, msg.PhaseFinalization, err)
		if cerr != nil {
			return nil, cerr
		}
		e.cleanup(ctx, job, destToken, log)
		return &Report{Outcome: out, Error: terr}, nil
	}
	expect := job.Copy.Size
	if sourceSize >= 0 {
		expect = sourceSize
	}
	if meta.Size < 0 || meta.Size != expect {
		terr, cerr := classified(msg.ScopeDestination, msg.PhaseFinalization, classify.EIO, "Source and destination file size mismatch")
		if cerr != nil {
			return nil, cerr
		}
		e.cleanup(ctx, job, destToken, log)
		return &Report{Outcome: out, Error: terr}, nil
	}
	if out != nil && meta.Size > out.Bytes {
		out.Bytes = meta.Size
	}
	destSum := ""
	if checksTarget(mode) {
		sum, ok := digestValue(algo, meta)
		if !ok {
			logSkip(log, "destination", algo, skipReason(meta))
		} else {
			destSum = sum
			terr, cerr := matchExpected(msg.ScopeDestination, msg.PhaseFinalization, "destination", algo, destSum, job.ExpectedChecksum, log)
			if cerr != nil {
				return nil, cerr
			}
			if terr != nil {
				e.cleanup(ctx, job, destToken, log)
				return &Report{Outcome: out, Error: terr}, nil
			}
			if sourceSum != "" && mode == msg.ChecksumBoth && !compareChecksum(sourceSum, destSum) {
				detail := "Source and destination " + algo + " checksum do not match (" + sourceSum + " != " + destSum + ")"
				terr, cerr = classified(msg.ScopeDestination, msg.PhaseFinalization, classify.EIO, detail)
				if cerr != nil {
					return nil, cerr
				}
				e.cleanup(ctx, job, destToken, log)
				return &Report{Outcome: out, Error: terr}, nil
			}
		}
	}
	rep := &Report{Outcome: out}
	if sourceSum != "" || destSum != "" {
		rep.Checksum = &msg.Checksum{Algo: algo, Source: sourceSum, Destination: destSum}
	}
	return rep, nil
}

func (e *Engine) cleanup(ctx context.Context, job Job, tok msg.Secret, log *slog.Logger) {
	if !job.CleanupOnFailure {
		return
	}
	if job.Tokens != nil {
		if got, terr, err := refreshDest(ctx, job, tok); err == nil && terr == nil {
			tok = got
		} else {
			log.Warn("token refresh before cleanup failed")
		}
	}
	err := e.web.Delete(ctx, job.Copy.Destination, string(tok))
	if err == nil || webdav.IsNotExist(err) {
		return
	}
	log.Warn("cleanup delete failed", "err", err.Error())
}

func refreshDest(ctx context.Context, job Job, tok msg.Secret) (msg.Secret, *msg.TransferError, error) {
	if job.Tokens == nil {
		return tok, nil, nil
	}
	got, err := job.Tokens.EnsureFinal(ctx, job.Destination, tok)
	if err == nil {
		return got, nil, nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return "", nil, err
	}
	if expired, ok := errors.AsType[*token.ExpiredError](err); ok {
		return "", expired.Classification().Error, nil
	}
	return "", nil, err
}

func matchExpected(scope msg.Scope, phase msg.Phase, side, algo, got, expected string, log *slog.Logger) (*msg.TransferError, error) {
	if expected == "" {
		log.Warn("skipping checksum comparison because no expected value was provided",
			"side", side,
			"algo", algo,
		)
		return nil, nil
	}
	if compareChecksum(got, expected) {
		return nil, nil
	}
	return classified(scope, phase, classify.EIO, mismatchDetail(side, algo, got, expected))
}

func mismatchDetail(side, algo, got, expected string) string {
	if side == "source" {
		return "Source and user-defined " + algo + " checksum do not match (" + got + " != " + expected + ")"
	}
	return "User-defined and destination " + algo + " checksum do not match (" + got + " != " + expected + ")"
}

func absent(scope msg.Scope, phase msg.Phase, err error) (*msg.TransferError, error) {
	if err != nil {
		return webErr(scope, phase, err)
	}
	return classified(scope, phase, classify.ENOENT, "")
}

func webErr(scope msg.Scope, phase msg.Phase, err error) (*msg.TransferError, error) {
	// Cancellation is not a storage failure. Classifying it would
	// publish FAILED while the supervisor still has to ack CANCELED
	// or release the lease on shutdown.
	if errors.Is(err, context.Canceled) {
		return nil, err
	}
	if werr, ok := errors.AsType[*webdav.Error](err); ok {
		if werr.StatusCode >= http.StatusBadRequest && werr.StatusCode <= 599 {
			c, cerr := classify.FromHTTP(scope, phase, werr.StatusCode, clip(werr.Error()))
			if cerr != nil {
				return nil, cerr
			}
			return c.Error, nil
		}
		if werr.StatusCode > 0 {
			return classified(scope, phase, classify.EIO, clip(werr.Error()))
		}
	}
	c, cerr := classify.FromError(scope, phase, err, clip(err.Error()))
	if cerr != nil {
		return nil, cerr
	}
	return c.Error, nil
}

func classified(scope msg.Scope, phase msg.Phase, errno int, text string) (*msg.TransferError, error) {
	c, err := classify.Classify(scope, phase, errno, text)
	if err != nil {
		return nil, err
	}
	return c.Error, nil
}

func unsupported(err error) bool {
	if err == nil {
		return false
	}
	if werr, ok := errors.AsType[*webdav.Error](err); ok {
		if werr.Code == webdav.CodeENOTSUP {
			return true
		}
		switch werr.StatusCode {
		case http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return true
		}
	}
	return errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EOPNOTSUPP)
}

func dstFrom(algo string, meta *webdav.Meta) (*msg.DstFile, bool) {
	if meta == nil || !meta.Exists || meta.Size < 0 {
		return nil, false
	}
	sum, ok := digestValue(algo, meta)
	if !ok {
		return nil, false
	}
	return &msg.DstFile{Size: meta.Size, ChecksumType: algo, ChecksumValue: sum}, true
}

func digestValue(algo string, meta *webdav.Meta) (string, bool) {
	if meta == nil || len(meta.Digests) == 0 {
		return "", false
	}
	raw, ok := meta.Digests[algo]
	if !ok || raw == "" {
		return "", false
	}
	if canonicalHex(algo, raw) {
		return raw, true
	}
	sum, err := msg.CanonicalDigest(algo, raw)
	if err != nil {
		return "", false
	}
	return sum, true
}

func canonicalHex(algo, raw string) bool {
	width, ok := digestWidth(algo)
	if !ok || len(raw) != width {
		return false
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func digestWidth(algo string) (int, bool) {
	switch algo {
	case "adler32", "crc32":
		return 8, true
	case "md5":
		return 32, true
	case "sha256":
		return 64, true
	default:
		return 0, false
	}
}

func skipReason(meta *webdav.Meta) string {
	if meta != nil && len(meta.Digests) > 0 {
		return "unsupported algorithm"
	}
	return "missing digest"
}

func logSkip(log *slog.Logger, side, algo, reason string) {
	log.Warn("skipping checksum because the server does not support it",
		"side", side,
		"algo", algo,
		"reason", reason,
	)
}

func checksSource(mode msg.ChecksumMode) bool {
	return mode == msg.ChecksumSource || mode == msg.ChecksumBoth
}

func checksTarget(mode msg.ChecksumMode) bool {
	return mode == msg.ChecksumTarget || mode == msg.ChecksumBoth
}

func checksumAlgo(algo string) string {
	algo = strings.TrimSpace(algo)
	if algo == "" {
		return "adler32"
	}
	for i := 0; i < len(algo); i++ {
		if algo[i] >= 'A' && algo[i] <= 'Z' {
			return strings.ToLower(algo)
		}
	}
	return algo
}

func validateTransfer(job Job) error {
	switch job.Copy.ChecksumMode {
	case "", msg.ChecksumNone, msg.ChecksumSource, msg.ChecksumTarget, msg.ChecksumBoth:
		return nil
	default:
		return errors.New("checksum mode must be none, source, target, or both")
	}
}

var discardLog = slog.New(token.Redact(nil))

func jobLogger(log *slog.Logger) *slog.Logger {
	if log == nil {
		return discardLog
	}
	return slog.New(token.Redact(log.Handler()))
}
