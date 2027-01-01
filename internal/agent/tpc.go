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

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/metrics"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc"
	"github.com/dynamic-entropy/rta/internal/tpc/classify"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
)

const mebibyte = 1024 * 1024

// TPC is the production Executor. One Engine, one token client, and
// the process HTTP pools are shared by every worker goroutine.
//
// Sources are tried in order. The next source runs only after a
// recoverable SOURCE error or a missing replica. fallback_push retries
// the same source in push after a pull COPY fails, and it does not retry
// EACCES, EPERM, ENOENT, or ECANCELED. A cancelled context returns
// ctx.Err and no result, so the supervisor publishes nothing.
type TPC struct {
	engine    copyEngine
	tokens    *token.Client
	log       *slog.Logger
	clock     func() time.Time
	base      time.Duration
	secPerMiB int
	met       *metrics.Set
}

// copyEngine is the copy path one TPC shares. *tpc.Engine implements it.
type copyEngine interface {
	Transfer(context.Context, tpc.Job) (*tpc.Report, error)
	DeleteDestination(context.Context, tpc.Job)
}

// TPCOption configures a TPC executor.
type TPCOption func(*TPC)

// WithTPCMetrics feeds performance-marker deltas and the completed
// transfer byte total into set. Nil leaves the byte and throughput
// series unchanged.
func WithTPCMetrics(m *metrics.Set) TPCOption {
	return func(t *TPC) {
		if m != nil {
			t.met = m
		}
	}
}

// NewTPC builds the executor the supervisor runs. engine and tokens are
// shared for the process lifetime. A nil logger discards logs.
func NewTPC(engine *tpc.Engine, tokens *token.Client, cfg config.Config, log *slog.Logger, opts ...TPCOption) (*TPC, error) {
	if engine == nil {
		return nil, errors.New("agent: copy engine is nil")
	}
	return openTPC(engine, tokens, cfg, log, opts...)
}

func openTPC(engine copyEngine, tokens *token.Client, cfg config.Config, log *slog.Logger, opts ...TPCOption) (*TPC, error) {
	if engine == nil {
		return nil, errors.New("agent: copy engine is nil")
	}
	if tokens == nil {
		return nil, errors.New("agent: token client is nil")
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	out := &TPC{
		engine:    engine,
		tokens:    tokens,
		log:       slog.New(token.Redact(log.Handler())),
		clock:     time.Now,
		base:      time.Duration(cfg.Timeouts.Base),
		secPerMiB: cfg.Timeouts.SecPerMiB,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(out)
		}
	}
	return out, nil
}

// Execute runs job and returns the terminal result.
func (t *TPC) Execute(ctx context.Context, a Assignment) (*msg.TransferResult, error) {
	if a.Job == nil {
		return nil, errors.New("agent: job is nil")
	}
	if len(a.Job.Sources) == 0 {
		return nil, errors.New("agent: job has no source")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	started := t.now().UTC()
	if started.Before(a.Job.CreatedAt) {
		started = a.Job.CreatedAt
	}
	if !started.Before(a.Job.ExpiresAt) {
		return t.expiredResult(a, started)
	}
	if t.met != nil {
		defer t.met.EndMarker(a.Job.TransferID)
	}
	need := t.estimate(a.Job)
	destTok, err := t.ensure(ctx, a.Job, a.Job.Destination, msg.RoleDestination, a.Job.Destination.Token, need)
	if err != nil {
		return t.tokenResult(a, started, a.Job.Sources[0].URL, a.Job.Options.CopyMode, err)
	}

	modes := attemptModes(a.Job.Options)
	var last attempt
	h := cancelHandleFrom(ctx)
	for i := range a.Job.Sources {
		src := a.Job.Sources[i]
		if i > 0 {
			// The cursor is keyed only by transfer id. Drop it before
			// the next source so the new COPY starts at a zero
			// watermark and binds that source's RSE.
			t.endMarker(a.Job.TransferID)
		}
		t.noteSource(a, src.RSE)
		srcTok, err := t.ensure(ctx, a.Job, src, msg.RoleSource, src.Token, need)
		if err != nil {
			res, rerr := t.tokenResult(a, started, src.URL, modes[0], err)
			if rerr != nil || res == nil || res.Error == nil || !advanceSource(res.Error) || i+1 == len(a.Job.Sources) {
				return res, rerr
			}
			t.log.Info("next source", "transfer_id", a.Job.TransferID, "source", src.URL)
			continue
		}
		for m := range modes {
			mode := modes[m]
			if m > 0 {
				t.log.Info("push fallback", "transfer_id", a.Job.TransferID, "source", src.URL)
				// Push retries the same RSE on a new COPY. The pull
				// watermark would swallow the push's leading bytes.
				t.endMarker(a.Job.TransferID)
			}
			active := t.transferJob(a.Job, src, srcTok, destTok, mode)
			if h != nil {
				active.NoteCopyStart = h.markCopying
				active.NoteCopySuccess = h.commitSuccess
			}
			rep, err := t.engine.Transfer(ctx, active)
			if err != nil {
				if h != nil && h.shouldDelete(active.CleanupOnFailure) {
					t.deletePartial(ctx, active)
				}
				return nil, err
			}
			if rep == nil {
				return nil, errors.New("agent: empty transfer report")
			}
			last = attempt{url: src.URL, rse: src.RSE, mode: mode, rep: rep}
			if rep.Error == nil {
				return t.result(a, started, last)
			}
			if m+1 < len(modes) && pushFallback(rep.Error) {
				continue
			}
			break
		}
		if last.rep != nil && last.rep.Error != nil && advanceSource(last.rep.Error) && i+1 < len(a.Job.Sources) {
			t.log.Info("next source", "transfer_id", a.Job.TransferID, "source", src.URL)
			continue
		}
		break
	}
	if last.rep == nil {
		return nil, errors.New("agent: transfer did not run")
	}
	return t.result(a, started, last)
}

type attempt struct {
	url  string
	rse  string
	mode msg.CopyMode
	rep  *tpc.Report
}

func attemptModes(opt msg.Options) []msg.CopyMode {
	if opt.CopyMode == msg.CopyPull && opt.FallbackPush {
		return []msg.CopyMode{msg.CopyPull, msg.CopyPush}
	}
	mode := opt.CopyMode
	if mode == "" {
		mode = msg.CopyPull
	}
	return []msg.CopyMode{mode}
}

// advanceSource is the multi-source rule: a recoverable error
// attributed to the source moves the attempt, and so does a missing
// replica. ENOENT is not worth a retry on the same replica, but the
// next one may have the file. COPY failures are TRANSFER, so they stay
// on this source.
func advanceSource(err *msg.TransferError) bool {
	if err == nil || err.Scope != msg.ScopeSource {
		return false
	}
	return err.Recoverable || err.Code == msg.CodeENOENT
}

// pushFallback matches gfal_http_copy_should_fallback. Preparation
// errors are not a failed COPY, and those four codes never change mode.
func pushFallback(err *msg.TransferError) bool {
	if err == nil || err.Phase != msg.PhaseTransfer {
		return false
	}
	switch err.Code {
	case msg.CodeEACCES, msg.CodeEPERM, msg.CodeENOENT, msg.CodeECANCELED:
		return false
	default:
		return true
	}
}

func (t *TPC) transferJob(job *msg.TransferJob, src msg.Endpoint, srcTok, destTok msg.Secret, mode msg.CopyMode) tpc.Job {
	timeout := time.Duration(0)
	if job.Options.TimeoutSeconds > 0 {
		timeout = time.Duration(job.Options.TimeoutSeconds) * time.Second
	}
	return tpc.Job{
		Copy: tpc.Request{
			Mode:             mode,
			Source:           src.URL,
			Destination:      job.Destination.URL,
			SourceToken:      srcTok,
			DestinationToken: destTok,
			Overwrite:        job.Options.Overwrite,
			Streams:          job.Options.Streams,
			ChecksumMode:     job.Options.ChecksumMode,
			SciTag:           job.Options.SciTag,
			Size:             job.File.Size,
			Timeout:          timeout,
			IPPreference:     job.Options.IPPreference,
			OnProgress:       t.progress(job, src.RSE),
		},
		ChecksumAlgo:     job.Options.ChecksumAlgo,
		ExpectedChecksum: job.File.Checksums[job.Options.ChecksumAlgo],
		CreateParent:     job.Options.CreateParent,
		StrictCopy:       job.Options.StrictCopy,
		CleanupOnFailure: job.Options.CleanupOnFailure,
		Tokens:           t.tokens,
		Destination: token.Subject{
			VO:         job.VO,
			TransferID: job.TransferID,
			RequestID:  job.RequestID,
			RSEID:      job.Destination.RSEID,
			Role:       msg.RoleDestination,
		},
		Log: t.log,
	}
}

func (t *TPC) noteSource(a Assignment, rse string) {
	if a.OnSource != nil {
		a.OnSource(rse)
	}
}

func (t *TPC) endMarker(id string) {
	if t.met != nil {
		t.met.EndMarker(id)
	}
}

// creditFinal records bytes that a completed COPY transferred when
// performance markers omitted them or stopped short of the file size.
// Bytes already counted from markers are left unchanged. The cursor
// still holds the marker watermark until Execute returns and EndMarker
// runs.
func (t *TPC) creditFinal(job *msg.TransferJob, src string, bytes int64) {
	if t == nil || t.met == nil || job == nil || bytes <= 0 {
		return
	}
	t.met.FinishBytes(job.TransferID, src, job.Destination.RSE, string(job.Lane), bytes)
}

func (t *TPC) progress(job *msg.TransferJob, src string) func(perfmarker.Progress) {
	if t == nil || t.met == nil || job == nil {
		return nil
	}
	sample := t.met.Marker(job.TransferID, src, job.Destination.RSE, string(job.Lane))
	return func(p perfmarker.Progress) {
		at := p.Time
		if at.IsZero() {
			at = t.now()
		}
		sample(p.Bytes, at)
	}
}

func (t *TPC) ensure(ctx context.Context, job *msg.TransferJob, ep msg.Endpoint, role msg.Role, tok msg.Secret, need time.Duration) (msg.Secret, error) {
	return t.tokens.EnsurePickup(ctx, token.Subject{
		VO:         job.VO,
		TransferID: job.TransferID,
		RequestID:  job.RequestID,
		RSEID:      ep.RSEID,
		Role:       role,
	}, tok, need)
}

// expiredResult fails a job whose expires_at passed while it waited.
// Nothing was sent to storage. The failure is recoverable, so Rucio can
// submit the transfer again.
func (t *TPC) expiredResult(a Assignment, started time.Time) (*msg.TransferResult, error) {
	class, err := classify.Classify(msg.ScopeTransfer, msg.PhasePreparation, classify.ETIMEDOUT,
		"job expired at "+a.Job.ExpiresAt.UTC().Format(time.RFC3339)+" before it started")
	if err != nil {
		return nil, err
	}
	return t.result(a, started, attempt{
		url:  a.Job.Sources[0].URL,
		mode: attemptModes(a.Job.Options)[0],
		rep:  &tpc.Report{Error: class.Error},
	})
}

func (t *TPC) tokenResult(a Assignment, started time.Time, source string, mode msg.CopyMode, err error) (*msg.TransferResult, error) {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	expired, ok := errors.AsType[*token.ExpiredError](err)
	if !ok {
		return nil, err
	}
	class := expired.Classification()
	if class.Error == nil {
		return nil, err
	}
	return t.result(a, started, attempt{
		url:  source,
		mode: mode,
		rep:  &tpc.Report{Error: class.Error},
	})
}

func (t *TPC) estimate(job *msg.TransferJob) time.Duration {
	if job.Options.TimeoutSeconds > 0 {
		return time.Duration(job.Options.TimeoutSeconds) * time.Second
	}
	size := max(job.File.Size, 0)
	whole := size / mebibyte
	return t.base + time.Duration(t.secPerMiB)*time.Second*time.Duration(whole)
}

func (t *TPC) now() time.Time {
	if t.clock != nil {
		return t.clock()
	}
	return time.Now()
}

func (t *TPC) result(a Assignment, started time.Time, last attempt) (*msg.TransferResult, error) {
	finished := t.now().UTC()
	if finished.Before(started) {
		finished = started
	}
	rep := last.rep
	if rep == nil {
		rep = &tpc.Report{}
	}
	state := msg.StatusDone
	if rep.Error != nil {
		state = msg.StatusFailed
	}
	var bytes, bps int64
	var ip msg.IPVersion
	if rep.Outcome != nil {
		bytes = rep.Outcome.Bytes
		bps = rep.Outcome.ThroughputBps
		ip = rep.Outcome.IP
	}
	if state == msg.StatusDone && a.Job.File.Size > bytes {
		if bps > 0 && bytes > 0 {
			bps = scaleThroughput(bps, bytes, a.Job.File.Size)
		}
		bytes = a.Job.File.Size
	}
	if bps == 0 {
		bps = throughput(bytes, finished.Sub(started))
	}
	if state == msg.StatusDone {
		t.creditFinal(a.Job, last.rse, bytes)
	}
	meta := append(json.RawMessage(nil), a.Job.Metadata...)
	if len(meta) == 0 {
		meta = json.RawMessage(`{}`)
	}
	var delivery int64
	if a.Delivery <= uint64(math.MaxInt64) {
		delivery = int64(a.Delivery)
	}
	out := &msg.TransferResult{
		TransferID:       a.Job.TransferID,
		RequestID:        a.Job.RequestID,
		Attempt:          a.Job.Attempt,
		AgentID:          a.AgentID,
		Delivery:         delivery,
		State:            state,
		SourceURLUsed:    last.url,
		CopyModeUsed:     last.mode,
		IPVersion:        ip,
		SubmittedAt:      a.Job.CreatedAt,
		StartedAt:        started,
		FinishedAt:       finished,
		Bytes:            bytes,
		AvgThroughputBps: bps,
		Checksum:         rep.Checksum,
		Error:            rep.Error,
		DstFile:          rep.DstFile,
		Metadata:         meta,
	}
	return msg.NewTransferResult(out, sourceURLs(a.Job))
}

const cleanupTimeout = 30 * time.Second

// deletePartial removes a destination a cancelled COPY may have created.
// The timeout is detached from the transfer context, which is already
// cancelled and would fail the DELETE and any token refresh.
func (t *TPC) deletePartial(parent context.Context, job tpc.Job) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), cleanupTimeout)
	defer cancel()
	t.engine.DeleteDestination(ctx, job)
}

func throughput(bytes int64, elapsed time.Duration) int64 {
	if bytes <= 0 || elapsed <= 0 {
		return 0
	}
	sec := int64(time.Second)
	ns := int64(elapsed)
	if bytes > math.MaxInt64/sec {
		return (bytes / ns) * sec
	}
	return bytes * sec / ns
}

func scaleThroughput(bps, from, to int64) int64 {
	if bps <= 0 || from <= 0 || to <= 0 {
		return bps
	}
	if bps > math.MaxInt64/to {
		return (bps / from) * to
	}
	return bps * to / from
}
