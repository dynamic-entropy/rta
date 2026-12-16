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

package fakestorage

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Step is one action in a scenario. Constructors in this package return
// steps. A step either writes part of the response or updates the file
// store. The request continues through later steps until one of them
// finishes the response.
type Step interface {
	run(*stepCtx) (done bool, err error)
}

// Scenario selects requests and the steps that answer them.
//
// Method is the HTTP verb. An empty method matches every verb. Path is
// an exact path after path.Clean. An empty path matches every path that
// a non-empty path did not claim. A longer path wins over a shorter
// one, and the first registered route wins a tie.
//
// Each matching request runs steps from the current cursor until a step
// finishes the response. The next request resumes at the following
// step. A 307 chain is several Redirect steps and then the final
// response. Loop starts again at the first step once the cursor is
// exhausted. One scenario runs one request at a time.
type Scenario struct {
	Method string
	Path   string
	Loop   bool
	Steps  []Step
}

type scenario struct {
	method string
	path   string
	loop   bool
	steps  []Step
	i      int
	flight sync.Mutex
}

func newScenario(sc Scenario) *scenario {
	path := ""
	if sc.Path != "" {
		path = cleanPath(sc.Path)
	}
	return &scenario{
		method: strings.ToUpper(sc.Method),
		path:   path,
		loop:   sc.Loop,
		steps:  append([]Step(nil), sc.Steps...),
	}
}

func (sc *scenario) pop() (Step, bool) {
	if sc.i >= len(sc.steps) {
		if !sc.loop || len(sc.steps) == 0 {
			return nil, false
		}
		sc.i = 0
	}
	step := sc.steps[sc.i]
	sc.i++
	return step, true
}

// Option configures a Server. Pass options to New.
type Option func(*settings)

type settings struct {
	tls    bool
	files  []seedFile
	dirs   []string
	routes []Scenario
}

// TLS serves HTTPS with the httptest certificate. Server.Client trusts
// that certificate. HTTP/2 stays disabled either way.
func TLS() Option {
	return func(cfg *settings) { cfg.tls = true }
}

// Route registers a scenario.
func Route(sc Scenario) Option {
	return func(cfg *settings) {
		cfg.routes = append(cfg.routes, sc)
	}
}

// Copy registers a COPY scenario. An empty path matches every COPY a
// more specific path did not claim.
func Copy(path string, steps ...Step) Option {
	return Route(Scenario{Method: MethodCopy, Path: path, Steps: steps})
}

// WithFile seeds a file and creates missing parent collections.
// adler32 and md5 digests are computed from body.
func WithFile(path string, body []byte) Option {
	if body == nil {
		body = []byte{}
	}
	return WithObject(path, Object{Body: body})
}

// WithObject seeds a file. See Object for sparse objects and digest
// overrides. Missing parent collections are created.
func WithObject(path string, info Object) Option {
	return func(cfg *settings) {
		cp := info
		if info.Body != nil {
			cp.Body = append([]byte{}, info.Body...)
		}
		cp.Digests = cloneDigests(info.Digests)
		cfg.files = append(cfg.files, seedFile{path: path, info: cp})
	}
}

// WithDir seeds a collection and any missing parents.
func WithDir(path string) Option {
	return func(cfg *settings) {
		cfg.dirs = append(cfg.dirs, path)
	}
}

var (
	errClientClosed = errors.New("client closed the request")
	errServerClosed = errors.New("server closed")
)

type stepCtx struct {
	srv *Server
	w   *capture
	r   *http.Request
}

func (q *stepCtx) wait(d time.Duration) error {
	if err := q.closed(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-q.r.Context().Done():
		return errClientClosed
	case <-q.srv.ctx.Done():
		return errServerClosed
	case <-timer.C:
		return nil
	}
}

func (q *stepCtx) stall() error {
	select {
	case <-q.r.Context().Done():
		return errClientClosed
	case <-q.srv.ctx.Done():
		return errServerClosed
	}
}

func (q *stepCtx) closed() error {
	if q.r.Context().Err() != nil {
		return errClientClosed
	}
	if q.srv.ctx.Err() != nil {
		return errServerClosed
	}
	return nil
}

func (q *stepCtx) classify(err error) error {
	if err == nil {
		return nil
	}
	if err := q.closed(); err != nil {
		return err
	}
	var op *net.OpError
	if errors.As(err, &op) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed) {
		return errClientClosed
	}
	return err
}

func (q *stepCtx) write(p []byte) error {
	if _, err := q.w.Write(p); err != nil {
		return q.classify(err)
	}
	return q.flush()
}

func (q *stepCtx) flush() error {
	return q.classify(http.NewResponseController(q.w.ResponseWriter).Flush())
}

func (q *stepCtx) accepted() error {
	if q.w.wrote {
		return errors.New("status already written")
	}
	q.w.WriteHeader(http.StatusAccepted)
	return q.flush()
}

type statusStep struct {
	code int
	body string
}

func (s statusStep) run(q *stepCtx) (bool, error) {
	if q.w.wrote {
		return true, errors.New("status already written")
	}
	if s.body == "" || s.code == http.StatusNoContent || s.code == http.StatusNotModified {
		q.w.WriteHeader(s.code)
		return true, nil
	}
	q.w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	q.w.Header().Set("Content-Length", strconv.Itoa(len(s.body)))
	q.w.WriteHeader(s.code)
	_, err := q.w.Write([]byte(s.body))
	return true, q.classify(err)
}

// Status finishes the response with code and an optional body.
// Use it for 409, 412, and other replies that are not a marker stream.
func Status(code int, body string) Step { return statusStep{code: code, body: body} }

// Created finishes the response with 201 and an empty body.
func Created() Step { return Status(http.StatusCreated, "") }

// NoContent finishes the response with 204 and an empty body.
func NoContent() Step { return Status(http.StatusNoContent, "") }

type headerStep struct {
	key   string
	value string
}

func (s headerStep) run(q *stepCtx) (bool, error) {
	if q.w.wrote {
		return true, errors.New("header after response status")
	}
	q.w.Header().Set(s.key, s.value)
	return false, nil
}

// Header sets a response header. It must run before the status line.
func Header(key, value string) Step { return headerStep{key: key, value: value} }

type delayStep struct{ d time.Duration }

func (s delayStep) run(q *stepCtx) (bool, error) {
	return false, q.wait(s.d)
}

// Delay waits before the next step. A delay before Accepted is a slow
// 202: the client is still waiting for the status line.
func Delay(d time.Duration) Step { return delayStep{d: d} }

type stallStep struct{}

func (stallStep) run(q *stepCtx) (bool, error) {
	return true, q.stall()
}

// Stall waits until the client closes the request or the server stops.
// Before Accepted, the client is waiting for a status line. After
// Accepted, the 202 is already on the wire and no further marker is
// written. The step is consumed, so the next request resumes after it.
func Stall() Step { return stallStep{} }

type signalStep struct{ ch chan<- struct{} }

func (s signalStep) run(q *stepCtx) (bool, error) {
	if s.ch == nil {
		return true, errors.New("signal on a nil channel")
	}
	select {
	case s.ch <- struct{}{}:
		return false, nil
	case <-q.r.Context().Done():
		return true, errClientClosed
	case <-q.srv.ctx.Done():
		return true, errServerClosed
	}
}

// Signal sends one value on ch when the scenario reaches it. The send
// runs in the handler goroutine. A full or unbuffered channel blocks
// the response until a receive, the client leaves, or the server stops.
func Signal(ch chan<- struct{}) Step { return signalStep{ch: ch} }

type waitStep struct{ ch <-chan struct{} }

func (s waitStep) run(q *stepCtx) (bool, error) {
	if s.ch == nil {
		return true, errors.New("wait on a nil channel")
	}
	select {
	case <-s.ch:
		return false, nil
	case <-q.r.Context().Done():
		return true, errClientClosed
	case <-q.srv.ctx.Done():
		return true, errServerClosed
	}
}

// Wait blocks the response until ch receives or is closed.
// The client leaving or the server stopping ends the step as a close.
func Wait(ch <-chan struct{}) Step { return waitStep{ch: ch} }

type redirectStep struct{ loc string }

func (s redirectStep) run(q *stepCtx) (bool, error) {
	if q.w.wrote {
		return true, errors.New("redirect after response status")
	}
	q.w.Header().Set("Location", resolveRedirect(q.r, s.loc))
	q.w.WriteHeader(http.StatusTemporaryRedirect)
	return true, nil
}

// Redirect finishes this request with 307. A relative Location is
// resolved against the request host and scheme. The next matching
// request continues the scenario, so a chain is several Redirect steps
// followed by the final response. Server.Client does not follow the
// Location itself.
func Redirect(loc string) Step { return redirectStep{loc: loc} }

func resolveRedirect(r *http.Request, loc string) string {
	ref, err := url.Parse(loc)
	if err != nil || ref.IsAbs() {
		return loc
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	base := &url.URL{Scheme: scheme, Host: r.Host}
	return base.ResolveReference(ref).String()
}

type acceptStep struct{}

func (acceptStep) run(q *stepCtx) (bool, error) {
	return false, q.accepted()
}

// Accepted writes 202 and leaves the body open for marker and terminal
// steps. The status is flushed before the next step runs.
func Accepted() Step { return acceptStep{} }

type lineStep struct {
	line   string
	finish bool
}

func (s lineStep) run(q *stepCtx) (bool, error) {
	if !q.w.wrote {
		if err := q.accepted(); err != nil {
			return true, err
		}
	}
	if q.w.status != http.StatusAccepted {
		return true, errors.New("terminal line on a non-202 response")
	}
	text := s.line
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	return s.finish, q.write([]byte(text))
}

// Success writes the XRootD terminal line "success: Created".
// It sends 202 first when the status has not been written.
func Success() Step { return lineStep{line: "success: Created", finish: true} }

// Failure writes "failure: " and msg, the XRootD failure line.
// It sends 202 first when the status has not been written.
func Failure(msg string) Step { return lineStep{line: "failure: " + msg, finish: true} }

// Aborted writes "aborted: " and msg, the XRootD abort line.
// It sends 202 first when the status has not been written.
func Aborted(msg string) Step { return lineStep{line: "aborted: " + msg, finish: true} }

// DPMSuccess writes the legacy DPM terminal line "Success".
// It sends 202 first when the status has not been written.
func DPMSuccess() Step { return lineStep{line: "Success", finish: true} }

// DPMFailed writes the legacy DPM terminal line "Failed: " and msg.
// It sends 202 first when the status has not been written.
func DPMFailed(msg string) Step { return lineStep{line: "Failed: " + msg, finish: true} }

type writeStep struct{ chunk string }

func (s writeStep) run(q *stepCtx) (bool, error) {
	if !q.w.wrote {
		return true, errors.New("body before response status")
	}
	return false, q.write([]byte(s.chunk))
}

// Write appends chunk to the response body. The status must already
// have been written. The chunk is not given a trailing newline, so it
// can replay a captured marker stream byte for byte.
func Write(chunk string) Step { return writeStep{chunk: chunk} }

type storeStep struct {
	path string
	body []byte
}

func (s storeStep) run(q *stepCtx) (bool, error) {
	_, err := q.srv.files.put(s.path, s.body)
	return false, err
}

// Store saves body at path in the file store and does not write a
// response. The parent collection must already exist. A later HEAD or
// GET sees the object, including computed adler32 and md5 digests.
func Store(path string, body []byte) Step {
	if body == nil {
		body = []byte{}
	}
	return storeStep{path: path, body: append([]byte{}, body...)}
}

type storeRequestStep struct {
	body []byte
}

func (s storeRequestStep) run(q *stepCtx) (bool, error) {
	p := "/"
	if q.r.URL != nil && q.r.URL.Path != "" {
		p = q.r.URL.Path
	}
	_, err := q.srv.files.put(p, s.body)
	return false, err
}

// StoreRequest saves body at the request path and does not write a
// response. The parent collection must already exist. Concurrent
// copies to different paths can share one looping scenario.
func StoreRequest(body []byte) Step {
	if body == nil {
		body = []byte{}
	}
	return storeRequestStep{body: append([]byte{}, body...)}
}
