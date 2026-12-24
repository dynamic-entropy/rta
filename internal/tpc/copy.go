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
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/httpclient"
	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/token"
	"github.com/dynamic-entropy/rta/internal/tpc/classify"
	"github.com/dynamic-entropy/rta/internal/tpc/perfmarker"
	"github.com/dynamic-entropy/rta/internal/webdav"
)

// errDeadline is the cancel cause for the size-based COPY deadline.
// It is not context.DeadlineExceeded, so a caller deadline and this
// timer stay distinguishable until both are classified as ETIMEDOUT.
var errDeadline = errors.New("transfer deadline exceeded")

// Request is one third-party COPY.
//
// Source and Destination accept http, https, dav, and davs. Tokens are
// the bearer secrets for those endpoints. Timeout, when positive,
// replaces the size-based deadline. SendStreams forces
// X-Number-Of-Streams onto the request even when Streams is 1; a count
// above 1 is sent either way.
type Request struct {
	// Mode is pull or push. Pull sends COPY to the destination.
	Mode msg.CopyMode
	// Source is the file to read. davs and dav are rewritten.
	Source string
	// Destination is the file to write. davs and dav are rewritten.
	Destination string
	// SourceToken is the bearer for the source.
	SourceToken msg.Secret
	// DestinationToken is the bearer for the destination.
	DestinationToken msg.Secret
	// Overwrite is sent as Overwrite: T or F. The header is always set.
	Overwrite bool
	// Streams is the X-Number-Of-Streams hint. Zero is treated as 1
	// when the header is sent. Values above 16 are rejected.
	Streams int64
	// SendStreams writes X-Number-Of-Streams even when Streams is 1.
	// A count above 1 is written without this flag.
	SendStreams bool
	// ChecksumMode selects RequireChecksumVerification. Empty means none.
	ChecksumMode msg.ChecksumMode
	// SciTag is the flow label. Zero omits the header.
	SciTag int64
	// Size is the object size in bytes. It feeds the size-based deadline
	// and is not reported as the transferred byte count.
	Size int64
	// Timeout replaces the size-based deadline when it is positive.
	Timeout time.Duration
	// IPPreference overrides the dial preference for this COPY.
	// Empty leaves the HTTP client's configured preference.
	IPPreference msg.IPPreference
	// OnProgress receives each performance-marker block on the goroutine
	// that reads the body. It must not block. Nil skips the callback.
	OnProgress func(perfmarker.Progress)
}

// Outcome is how one COPY finished.
//
// A nil Error means the active server reported success. Error is set,
// and Copy returns a nil Go error, when the transfer failed in a way
// the supervisor should publish. Copy returns a Go error with a nil
// Outcome when the caller cancels or the request cannot be built.
//
// Bytes is the summed stripe total. A synchronous 200, 201, or 204
// has no marker stream, so Bytes is zero. ThroughputBps is Bytes
// divided by the wall time of the COPY. IP is empty when no
// RemoteConnections address was seen; that is the unknown family.
type Outcome struct {
	Bytes         int64
	ThroughputBps int64
	IP            msg.IPVersion
	Error         *msg.TransferError
}

// Engine sends one COPY at a time per call. Concurrent Copy calls share
// the underlying client and do not share stall state.
type Engine struct {
	web             *webdav.Client
	base            time.Duration
	secPerMiB       int
	markerIdle      time.Duration
	noProgress      time.Duration
	metadataTimeout time.Duration
	checksumTimeout time.Duration
	now             func() time.Time
	onStall         func(kind string)
}

// Option configures an Engine.
type Option func(*Engine)

// WithStall reports each stall detection. kind is marker_idle or
// no_progress. Nil skips the report. The callback must not block.
func WithStall(fn func(kind string)) Option {
	return func(e *Engine) {
		if fn != nil {
			e.onStall = fn
		}
	}
}

// WithMetadataTimeout bounds HEAD, PROPFIND, MKCOL, and DELETE.
// Zero leaves those requests on the transfer context. COPY keeps
// the transfer deadline and the HTTP client's header timeout.
// A HEAD that asks for Want-Digest uses [WithChecksumTimeout].
func WithMetadataTimeout(d time.Duration) Option {
	return func(e *Engine) {
		e.metadataTimeout = d
	}
}

// WithChecksumTimeout bounds a HEAD that asks for Want-Digest,
// including the post-COPY checksum read. Zero leaves that request
// on the transfer context.
func WithChecksumTimeout(d time.Duration) Option {
	return func(e *Engine) {
		e.checksumTimeout = d
	}
}

// New returns an engine that sends COPY through doer.
//
// doer must not follow redirects. *httpclient.Client does not, and
// webdav follows them itself. timeouts supplies the deadline formula
// and the two stall windows. MarkerIdle and NoProgress must be
// positive. Base and SecPerMiB must not be negative.
func New(doer webdav.Doer, timeouts config.Timeouts, opts ...Option) (*Engine, error) {
	idle := time.Duration(timeouts.MarkerIdle)
	progress := time.Duration(timeouts.NoProgress)
	if idle <= 0 || progress <= 0 {
		return nil, errors.New("stall timeouts must be positive")
	}
	if timeouts.Base < 0 || timeouts.SecPerMiB < 0 {
		return nil, errors.New("transfer timeout must not be negative")
	}
	e := &Engine{
		base:       time.Duration(timeouts.Base),
		secPerMiB:  timeouts.SecPerMiB,
		markerIdle: idle,
		noProgress: progress,
		now:        time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	var webOpts []webdav.Option
	if e.metadataTimeout > 0 {
		webOpts = append(webOpts, webdav.WithMetadataTimeout(e.metadataTimeout))
	}
	if e.checksumTimeout > 0 {
		webOpts = append(webOpts, webdav.WithChecksumTimeout(e.checksumTimeout))
	}
	client, err := webdav.New(doer, webOpts...)
	if err != nil {
		return nil, err
	}
	e.web = client
	return e, nil
}

type observation struct {
	started time.Time
	bytes   int64
	ip      msg.IPVersion
}

// Copy runs one COPY on ctx.
//
// The deadline is Timeout when that is positive, otherwise Base plus
// SecPerMiB for every complete mebibyte of Size. Cancelling ctx closes
// the COPY connection: the request is pinned to HTTP/1.1, so the
// transport tears down TCP instead of resetting an HTTP/2 stream.
// A caller cancel before the server reports success returns ctx.Err()
// and no outcome. A cancel that lands after a successful 200, 201,
// 204, or a terminal success line keeps that success: the copy is
// already done. A deadline, a stall, an HTTP error, a transport error,
// or a marker failure returns an outcome whose Error is classified.
func (e *Engine) Copy(ctx context.Context, req Request) (out *Outcome, err error) {
	if e == nil || e.web == nil {
		return nil, errors.New("nil copy engine")
	}
	if ctx == nil {
		return nil, errors.New("nil context")
	}
	obs := observation{started: e.now()}
	if err := ctx.Err(); err != nil {
		return e.doneContext(ctx, obs)
	}
	deadline, err := e.deadline(req.Size, req.Timeout)
	if err != nil {
		return nil, err
	}
	work, cancel := context.WithCancelCause(ctx)
	defer cancel(context.Canceled)
	timer := time.AfterFunc(deadline, func() { cancel(errDeadline) })
	defer timer.Stop()

	httpReq, err := e.build(work, req)
	if err != nil {
		return nil, err
	}
	resp, err := e.web.Do(httpReq)
	if err != nil {
		if o, ok, cerr := e.contextResult(ctx, work, obs); ok {
			return o, cerr
		}
		return e.transport(err, obs)
	}
	// A close error replaces a synchronous success. A classified
	// failure, including a marker result, already explains the COPY.
	// A cancelled COPY is closed without reading the rest of the
	// body. Draining it can return the TCP connection to the pool,
	// and the TPC cancel rule is that the connection dies.
	defer func() {
		if resp == nil || resp.Body == nil {
			return
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			// Close without draining so the connection is not reused.
			// A result that is already success stays success. Replacing
			// it would drop a finished COPY and delete the file.
			_ = resp.Body.Close()
			if err == nil && out != nil && out.Error == nil {
				return
			}
			if err == nil && out == nil {
				out, err = nil, ctx.Err()
			}
			return
		}
		derr := drain(resp)
		if derr == nil || err != nil || (out != nil && out.Error != nil) {
			return
		}
		if o, ok, cerr := e.contextResult(ctx, work, obs); ok {
			out, err = o, cerr
			return
		}
		out, err = e.transport(derr, obs)
	}()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return e.succeeded(obs), nil
	case http.StatusAccepted:
		return e.readStream(ctx, work, cancel, resp, req.OnProgress, obs)
	default:
		body := readSnippet(resp.Body)
		return e.httpStatus(resp.StatusCode, body, obs)
	}
}

func (e *Engine) deadline(size int64, override time.Duration) (time.Duration, error) {
	if override < 0 {
		return 0, errors.New("timeout must not be negative")
	}
	if override > 0 {
		return override, nil
	}
	cfg := config.Config{Timeouts: config.Timeouts{
		Base:      config.Duration(e.base),
		SecPerMiB: e.secPerMiB,
	}}
	d, err := cfg.TransferTimeout(size)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, errors.New("transfer timeout must be positive")
	}
	return d, nil
}

func (e *Engine) build(ctx context.Context, req Request) (*http.Request, error) {
	switch req.IPPreference {
	case "", msg.PreferAny, msg.PreferV4, msg.PreferV6:
	default:
		return nil, errors.New("ip preference must be any, v4, or v6")
	}
	source, err := canonicalURL(req.Source)
	if err != nil {
		return nil, err
	}
	dest, err := canonicalURL(req.Destination)
	if err != nil {
		return nil, err
	}
	bearer, err := token.Headers(req.Mode, req.SourceToken, req.DestinationToken)
	if err != nil {
		return nil, err
	}
	checksum, err := checksumHeader(req.Mode, req.ChecksumMode)
	if err != nil {
		return nil, err
	}
	streams, err := streamHeader(req.Streams, req.SendStreams)
	if err != nil {
		return nil, err
	}
	scitag, err := sciTagHeader(req.SciTag)
	if err != nil {
		return nil, err
	}
	active := dest
	passive := source.String()
	if req.Mode == msg.CopyPush {
		active = source
		passive = dest.String()
	}
	// HTTP/1.1 is required so cancel closes the TCP connection.
	// An HTTP/2 stream reset leaves the storage COPY running.
	reqCtx := httpclient.WithForceHTTP1(ctx)
	if req.IPPreference != "" {
		reqCtx = httpclient.WithIPPreference(reqCtx, string(req.IPPreference))
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, methodCopy, active.String(), nil)
	if err != nil {
		return nil, err
	}
	applyHeaders(httpReq.Header, req.Mode, passive, streams, checksum, scitag, req.Overwrite, bearer)
	return httpReq, nil
}

func (e *Engine) readStream(parent, work context.Context, cancel context.CancelCauseFunc, resp *http.Response, onProgress func(perfmarker.Progress), obs observation) (*Outcome, error) {
	// The watcher stops on its own context. Cancelling that does not
	// cancel the COPY, so a finished stream is not turned into a
	// transport error while the body is closed. A stall still cancels
	// the COPY context, which is what aborts the read.
	watch := newStallWatch(e.now, e.markerIdle, e.noProgress)
	watchCtx, watchCancel := context.WithCancel(work)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watch.run(watchCtx, cancel)
	}()
	defer func() {
		watchCancel()
		<-done
	}()

	parsed, err := perfmarker.Parse(resp.Body, func(p perfmarker.Progress) {
		watch.note(p)
		if onProgress != nil {
			onProgress(p)
		}
	})
	bytes, ip := watch.snapshot()
	obs.bytes = bytes
	obs.ip = ipOf(ip)
	if err == nil {
		return e.fromMarker(parsed, obs)
	}
	if out, ok, cerr := e.contextResult(parent, work, obs); ok {
		return out, cerr
	}
	return e.classifiedErrno(classify.EIO, err.Error(), obs)
}

func (e *Engine) fromMarker(parsed perfmarker.Outcome, obs observation) (*Outcome, error) {
	obs.bytes = parsed.Bytes
	if parsed.IP != "" {
		obs.ip = ipOf(parsed.IP)
	}
	switch parsed.Status {
	case perfmarker.StatusSuccess:
		return e.succeeded(obs), nil
	case perfmarker.StatusFailure:
		return e.classifiedErrno(classify.EIO, parsed.Message, obs)
	case perfmarker.StatusAborted:
		// davix maps aborted: to ECANCELED. The server text is kept
		// so a retry needle in it can still match.
		return e.classifiedErrno(classify.ECANCELED, parsed.Message, obs)
	default:
		return e.classifiedErrno(classify.EIO, "performance marker stream ended without a status", obs)
	}
}

func (e *Engine) contextResult(parent, work context.Context, obs observation) (*Outcome, bool, error) {
	if parent != nil && errors.Is(parent.Err(), context.Canceled) {
		return nil, true, parent.Err()
	}
	if parent != nil && errors.Is(parent.Err(), context.DeadlineExceeded) {
		out, err := e.timeoutOutcome(obs)
		return out, true, err
	}
	cause := context.Cause(work)
	if stall, ok := errors.AsType[stallErr](cause); ok {
		out, err := e.stallOutcome(stall.kind, obs)
		return out, true, err
	}
	if errors.Is(cause, errDeadline) {
		out, err := e.timeoutOutcome(obs)
		return out, true, err
	}
	return nil, false, nil
}

func (e *Engine) doneContext(ctx context.Context, obs observation) (*Outcome, error) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err()
	}
	return e.timeoutOutcome(obs)
}

func (e *Engine) timeoutOutcome(obs observation) (*Outcome, error) {
	return e.classifiedCause(context.DeadlineExceeded, obs)
}

func (e *Engine) stallOutcome(kind string, obs observation) (*Outcome, error) {
	if e.onStall != nil {
		e.onStall(kind)
	}
	c, err := classify.Stalled(msg.PhaseTransfer, kind)
	if err != nil {
		return nil, err
	}
	return e.withClass(c, obs), nil
}

func (e *Engine) transport(cause error, obs observation) (*Outcome, error) {
	return e.classifiedCause(cause, obs)
}

func (e *Engine) classifiedCause(cause error, obs observation) (*Outcome, error) {
	c, err := classify.FromError(msg.ScopeTransfer, msg.PhaseTransfer, cause, "")
	if err != nil {
		return nil, err
	}
	return e.withClass(c, obs), nil
}

func (e *Engine) classifiedErrno(errno int, text string, obs observation) (*Outcome, error) {
	c, err := classify.Classify(msg.ScopeTransfer, msg.PhaseTransfer, errno, clip(text))
	if err != nil {
		return nil, err
	}
	return e.withClass(c, obs), nil
}

func (e *Engine) httpStatus(status int, body string, obs observation) (*Outcome, error) {
	if status >= http.StatusBadRequest && status <= 599 {
		c, err := classify.FromHTTP(msg.ScopeTransfer, msg.PhaseTransfer, status, clip(body))
		if err != nil {
			return nil, err
		}
		return e.withClass(c, obs), nil
	}
	return e.classifiedErrno(classify.EIO, "HTTP "+strconv.Itoa(status), obs)
}

func (e *Engine) succeeded(obs observation) *Outcome {
	return &Outcome{
		Bytes:         obs.bytes,
		ThroughputBps: bytesPerSecond(obs.bytes, e.now().Sub(obs.started)),
		IP:            obs.ip,
	}
}

func (e *Engine) withClass(c classify.Classification, obs observation) *Outcome {
	out := e.succeeded(obs)
	out.Error = c.Error
	return out
}

func ipOf(v perfmarker.IPVersion) msg.IPVersion {
	switch v {
	case perfmarker.IPv4:
		return msg.ObservedV4
	case perfmarker.IPv6:
		return msg.ObservedV6
	default:
		return ""
	}
}

func bytesPerSecond(bytes int64, elapsed time.Duration) int64 {
	if bytes <= 0 || elapsed <= 0 {
		return 0
	}
	ns := int64(elapsed)
	sec := int64(time.Second)
	if bytes > math.MaxInt64/sec {
		return (bytes / ns) * sec
	}
	return bytes * sec / ns
}

func readSnippet(r io.Reader) string {
	if r == nil {
		return ""
	}
	buf := make([]byte, 4096)
	n, err := r.Read(buf)
	if n == 0 && err != nil {
		return ""
	}
	return string(buf[:n])
}

func drain(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	_, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return errors.Join(err, resp.Body.Close())
}
