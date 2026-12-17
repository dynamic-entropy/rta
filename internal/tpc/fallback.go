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
	"log/slog"
	"net/http"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/tpc/classify"
)

// fallbackStep is the next action after one failed attempt.
// The decision reads a handful of fields and allocates nothing.
type fallbackStep uint8

const (
	stepStop fallbackStep = iota
	stepPush
	stepSource
)

// replica is one source URL and its bearer. The URL is reported
// unchanged as source_url_used.
type replica struct {
	url   string
	token msg.Secret
}

// dispatch chooses push, the next source, or stop.
// Push is considered first, matching gfal's mode loop, and only for a
// COPY failure. A later call after the push attempt sees mode push and
// does not ask for push again. Cancellation is the caller's check:
// a cancelled context never reaches this function.
func dispatch(mode msg.CopyMode, fallback bool, moreSources bool, err *msg.TransferError) fallbackStep {
	if pushFallback(fallback, mode, err) {
		return stepPush
	}
	if moreSources && nextSource(mode, err) {
		return stepSource
	}
	return stepStop
}

// pushFallback reports whether a failed pull should be retried as push.
// It matches gfal_http_copy_should_fallback: any COPY failure except
// EACCES, EPERM, ENOENT, and ECANCELED. Preparation and finalization
// are not copy-mode fallbacks. The function does not allocate.
func pushFallback(enabled bool, mode msg.CopyMode, err *msg.TransferError) bool {
	if !enabled || mode != msg.CopyPull || err == nil || err.Phase != msg.PhaseTransfer {
		return false
	}
	switch err.Code {
	case msg.CodeEACCES, msg.CodeEPERM, msg.CodeENOENT, msg.CodeECANCELED:
		return false
	default:
		return true
	}
}

// nextSource reports whether another replica should be tried.
// A recoverable SOURCE failure qualifies, and so does SOURCE ENOENT,
// which FTS will not retry on the same replica but will follow with
// the next one. Destination failures, cancellation, and a transfer
// error that is not blamed on the source do not qualify.
// The function does not allocate.
func nextSource(mode msg.CopyMode, err *msg.TransferError) bool {
	if err == nil || err.Code == msg.CodeECANCELED {
		return false
	}
	scope := blamedScope(mode, err)
	if scope != msg.ScopeSource {
		return false
	}
	if err.Code == msg.CodeENOENT {
		return true
	}
	return err.Recoverable
}

// blamedScope is the side a failure is charged to for fallback.
// Preparation and finalization already carry their side. A COPY
// response is charged to the endpoint that produced it: the active
// server for authorization failures, the source for a missing replica
// or a 5xx, and the destination for a conflict, an existing file, or
// a full disk. The function does not allocate.
func blamedScope(mode msg.CopyMode, err *msg.TransferError) msg.Scope {
	if err == nil {
		return ""
	}
	if err.Phase != msg.PhaseTransfer {
		return err.Scope
	}
	switch err.Code {
	case msg.CodeECANCELED:
		return err.Scope
	case msg.CodeEACCES, msg.CodeEPERM:
		if mode == msg.CopyPush {
			return msg.ScopeSource
		}
		return msg.ScopeDestination
	case msg.CodeENOENT:
		if err.HTTPStatus == http.StatusConflict {
			return msg.ScopeDestination
		}
		return msg.ScopeSource
	case msg.CodeEEXIST, msg.CodeENOSPC:
		return msg.ScopeDestination
	case msg.CodeEIO:
		if err.HTTPStatus >= http.StatusInternalServerError {
			return msg.ScopeSource
		}
		return err.Scope
	default:
		return err.Scope
	}
}

func useFast(job Job) bool {
	if len(job.Sources) > 1 {
		return false
	}
	if job.FallbackPush && modeOf(job.Copy.Mode) != msg.CopyPush {
		return false
	}
	return true
}

func modeOf(mode msg.CopyMode) msg.CopyMode {
	if mode == msg.CopyPush {
		return msg.CopyPush
	}
	return msg.CopyPull
}

func applyOnlySource(job Job) Job {
	if len(job.Sources) == 1 {
		job.Copy.Source = job.Sources[0].URL
		job.Copy.SourceToken = job.Sources[0].Token
	}
	return job
}

func sourceList(job Job) []replica {
	if len(job.Sources) == 0 {
		return []replica{{url: job.Copy.Source, token: job.Copy.SourceToken}}
	}
	out := make([]replica, len(job.Sources))
	for i := range job.Sources {
		out[i].url = job.Sources[i].URL
		out[i].token = job.Sources[i].Token
	}
	return out
}

func stampReport(rep *Report, url string, mode msg.CopyMode) {
	if rep == nil {
		return
	}
	if rep.SourceURLUsed == "" {
		rep.SourceURLUsed = url
	}
	if rep.CopyModeUsed == "" {
		rep.CopyModeUsed = mode
	}
}

// transferSources tries each replica in order on the engine's client.
// Destination preparation runs once. A partial file is deleted before
// the next source when cleanup is enabled. The context is checked
// before every attempt, so cancellation is not followed by another source
// or by push.
func (e *Engine) transferSources(ctx context.Context, job Job, sources []replica) (*Report, error) {
	log := jobLogger(job.Log)
	prepared := false
	var last *Report
	for i := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rep, prep, err := e.oneSource(ctx, job, sources[i], prepared, log)
		if err != nil {
			return nil, err
		}
		if prep {
			prepared = true
		}
		last = rep
		if rep.Error == nil {
			return rep, nil
		}
		// Push already ran inside the source attempt. This call only
		// decides whether another replica is still worth trying.
		if dispatch(rep.CopyModeUsed, false, i+1 < len(sources), rep.Error) != stepSource {
			return rep, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		log.Info("source failed; trying the next source", "source", sources[i+1].url)
	}
	return last, nil
}

func (e *Engine) oneSource(ctx context.Context, job Job, src replica, prepared bool, log *slog.Logger) (*Report, bool, error) {
	job.Copy.Source = src.url
	job.Copy.SourceToken = src.token
	if job.Copy.Mode == "" {
		job.Copy.Mode = msg.CopyPull
	}
	algo := checksumAlgo(job.ChecksumAlgo)
	sumMode := job.Copy.ChecksumMode
	if sumMode == "" {
		sumMode = msg.ChecksumNone
	}

	sourceSum := ""
	sourceSize := int64(-1)
	if !job.StrictCopy && checksSource(sumMode) {
		probe, terr, err := e.readChecksum(ctx, job.Copy.Source, string(job.Copy.SourceToken), algo, msg.ScopeSource, msg.PhasePreparation, "source", log)
		if err != nil {
			return nil, prepared, err
		}
		if terr != nil {
			return attemptReport(src.url, job.Copy.Mode, nil, terr), prepared, nil
		}
		if probe.size >= 0 {
			sourceSize = probe.size
		}
		if !probe.skip {
			sourceSum = probe.sum
			terr, err = matchExpected(msg.ScopeSource, msg.PhasePreparation, "source", algo, sourceSum, job.ExpectedChecksum, log)
			if err != nil {
				return nil, prepared, err
			}
			if terr != nil {
				return attemptReport(src.url, job.Copy.Mode, nil, terr), prepared, nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, prepared, err
	}

	if !job.StrictCopy && !prepared {
		rep, err := e.prepareDest(ctx, job, algo)
		if err != nil || rep != nil {
			if rep != nil {
				stampReport(rep, src.url, job.Copy.Mode)
			}
			return rep, false, err
		}
		prepared = true
	}
	rep, err := e.copyWithFallback(ctx, job, algo, sumMode, sourceSum, sourceSize, log)
	return rep, prepared, err
}

func (e *Engine) copyWithFallback(ctx context.Context, job Job, algo string, sumMode msg.ChecksumMode, sourceSum string, sourceSize int64, log *slog.Logger) (*Report, error) {
	out, won, err := e.copyNoted(ctx, job)
	if err != nil {
		return nil, err
	}
	if won {
		return attemptReport(job.Copy.Source, job.Copy.Mode, out, nil), nil
	}
	if out.Error == nil {
		return e.finishAttempt(ctx, job, algo, sumMode, sourceSum, sourceSize, out, log)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	blamed := retarget(job.Copy.Mode, out.Error)
	if !pushFallback(job.FallbackPush, job.Copy.Mode, blamed) {
		e.cleanupPartial(ctx, job, blamed, log)
		return e.copyFailure(ctx, job, algo, out, blamed), nil
	}
	log.Info("pull failed; trying push")
	e.cleanupPartial(ctx, job, blamed, log)
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	pushed := job
	pushed.Copy.Mode = msg.CopyPush
	out, won, err = e.copyNoted(ctx, pushed)
	if err != nil {
		return nil, err
	}
	if won {
		return attemptReport(pushed.Copy.Source, pushed.Copy.Mode, out, nil), nil
	}
	if out.Error == nil {
		return e.finishAttempt(ctx, pushed, algo, sumMode, sourceSum, sourceSize, out, log)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	blamed = retarget(msg.CopyPush, out.Error)
	e.cleanupPartial(ctx, pushed, blamed, log)
	return e.copyFailure(ctx, pushed, algo, out, blamed), nil
}

func (e *Engine) finishAttempt(ctx context.Context, job Job, algo string, sumMode msg.ChecksumMode, sourceSum string, sourceSize int64, out *Outcome, log *slog.Logger) (*Report, error) {
	if job.StrictCopy {
		return attemptReport(job.Copy.Source, job.Copy.Mode, out, out.Error), nil
	}
	destToken, terr, err := refreshDest(ctx, job, job.Copy.DestinationToken)
	if err != nil {
		return nil, err
	}
	if terr != nil {
		// The copy is on disk, but finalization could not be authorized.
		// FTS leaves the file when the refresh inside the size stat fails.
		rep := &Report{Outcome: out, Error: terr}
		stampReport(rep, job.Copy.Source, job.Copy.Mode)
		return rep, nil
	}
	rep, err := e.finalize(ctx, job, sumMode, algo, sourceSum, sourceSize, destToken, out, log)
	if rep != nil {
		stampReport(rep, job.Copy.Source, job.Copy.Mode)
	}
	return rep, err
}

func (e *Engine) copyFailure(ctx context.Context, job Job, algo string, out *Outcome, blamed *msg.TransferError) *Report {
	rep := attemptReport(job.Copy.Source, job.Copy.Mode, out, blamed)
	if blamed != nil && blamed.Code == msg.CodeEEXIST {
		rep.DstFile = e.existingDst(ctx, job, algo)
	}
	return rep
}

func (e *Engine) cleanupPartial(ctx context.Context, job Job, err *msg.TransferError, log *slog.Logger) {
	if job.StrictCopy || err == nil || err.Code == msg.CodeEEXIST {
		return
	}
	e.cleanup(ctx, job, job.Copy.DestinationToken, log)
}

func attemptReport(url string, mode msg.CopyMode, out *Outcome, err *msg.TransferError) *Report {
	return &Report{
		Outcome:       out,
		Error:         err,
		SourceURLUsed: url,
		CopyModeUsed:  mode,
	}
}

// retarget rewrites a COPY failure onto the side blamedScope charges,
// so the published error matches the fallback decision. The original
// error is kept when the side does not change.
func retarget(mode msg.CopyMode, err *msg.TransferError) *msg.TransferError {
	if err == nil {
		return nil
	}
	scope := blamedScope(mode, err)
	if scope == "" || scope == err.Scope {
		return err
	}
	if err.HTTPStatus < http.StatusBadRequest || err.HTTPStatus > 599 {
		return err
	}
	c, cerr := classify.FromHTTP(scope, err.Phase, err.HTTPStatus, "")
	if cerr != nil || c.Error == nil {
		return err
	}
	return c.Error
}
