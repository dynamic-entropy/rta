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

package webdav

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// MaxRedirects is how many Location hops Do follows.
// The original request is not counted.
const MaxRedirects = 10

// Doer sends one HTTP request and does not follow redirects.
// *httpclient.Client is the production Doer: each call uses the pool,
// CA set, and dial preference for that request's own authority.
type Doer interface {
	Do(req *http.Request) (*http.Response, error)
}

// Client is the WebDAV metadata client used by the pre- and post-transfer steps.
type Client struct {
	doer            Doer
	maxRedirects    int
	metadataTimeout time.Duration
	checksumTimeout time.Duration
}

// Option configures a Client.
type Option func(*Client)

// WithMetadataTimeout bounds HEAD, PROPFIND, MKCOL, and DELETE.
// Zero leaves those requests on the caller's context alone. COPY
// still goes through [Client.Do] and is not given this deadline.
// A HEAD that asks for Want-Digest uses [WithChecksumTimeout]
// instead, because the server may hash the file before it answers.
func WithMetadataTimeout(d time.Duration) Option {
	return func(c *Client) {
		c.metadataTimeout = d
	}
}

// WithChecksumTimeout bounds a HEAD that asks for Want-Digest.
// Zero leaves that request on the caller's context alone.
func WithChecksumTimeout(d time.Duration) Option {
	return func(c *Client) {
		c.checksumTimeout = d
	}
}

// New returns a client that sends metadata requests through doer.
// doer must not follow redirects. *httpclient.Client does not.
func New(doer Doer, opts ...Option) (*Client, error) {
	if doer == nil {
		return nil, errors.New("nil http client")
	}
	c := &Client{doer: doer, maxRedirects: MaxRedirects}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c, nil
}

// limitMetadata applies metadataTimeout unless the caller already has
// a sooner deadline. The returned cancel must be called.
func (c *Client) limitMetadata(ctx context.Context) (context.Context, context.CancelFunc) {
	return limitTimeout(ctx, c, metadataTimeoutOf)
}

// limitChecksum applies checksumTimeout unless the caller already has
// a sooner deadline. The returned cancel must be called.
func (c *Client) limitChecksum(ctx context.Context) (context.Context, context.CancelFunc) {
	return limitTimeout(ctx, c, checksumTimeoutOf)
}

func metadataTimeoutOf(c *Client) time.Duration {
	if c == nil {
		return 0
	}
	return c.metadataTimeout
}

func checksumTimeoutOf(c *Client) time.Duration {
	if c == nil {
		return 0
	}
	return c.checksumTimeout
}

func limitTimeout(ctx context.Context, c *Client, timeoutOf func(*Client) time.Duration) (context.Context, context.CancelFunc) {
	timeout := timeoutOf(c)
	if timeout <= 0 {
		return ctx, func() {}
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// Do sends req and follows redirects itself.
//
// net/http drops Authorization when a 307 crosses hosts. Do does not
// use that follower. Each hop is a new request with the same method and
// the same headers, including Authorization, sent back through the Doer
// so the redirected host gets its own connection pool. Location must be
// https. davs is rewritten to https before that check. A loop, a chain
// longer than MaxRedirects, or an http target is returned as an error
// and is not requested.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("nil request")
	}
	if req.URL == nil {
		return nil, errors.New("nil request url")
	}
	seen := make(map[string]struct{})
	current := req
	followed := 0
	for {
		key, err := redirectKey(current.URL)
		if err != nil {
			return nil, redirectFailure(current, 0, err)
		}
		if _, dup := seen[key]; dup {
			return nil, redirectFailure(current, 0, ErrRedirectLoop)
		}
		seen[key] = struct{}{}

		resp, err := c.doer.Do(current)
		if err != nil {
			return nil, transportFailure(current, err)
		}
		if resp == nil {
			return nil, transportFailure(current, errors.New("nil response"))
		}
		resp.Request = current
		if resp.Body == nil {
			resp.Body = http.NoBody
		}
		if !isRedirect(resp.StatusCode) {
			return resp, nil
		}
		if resp.StatusCode == http.StatusMultipleChoices && resp.Header.Get("Location") == "" {
			return resp, nil
		}
		if followed >= c.maxRedirects {
			rerr := redirectFailure(current, resp.StatusCode, ErrTooManyRedirects)
			if derr := discard(resp); derr != nil {
				return nil, errors.Join(rerr, derr)
			}
			return nil, rerr
		}
		next, nerr := nextRequest(current, resp, seen)
		if derr := discard(resp); derr != nil {
			if nerr != nil {
				return nil, errors.Join(nerr, derr)
			}
			return nil, derr
		}
		if nerr != nil {
			return nil, nerr
		}
		current = next
		followed++
	}
}

func isRedirect(status int) bool {
	switch status {
	case http.StatusMultipleChoices,
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func nextRequest(from *http.Request, resp *http.Response, seen map[string]struct{}) (*http.Request, error) {
	loc, err := resp.Location()
	if err != nil {
		return nil, redirectFailure(from, resp.StatusCode, fmt.Errorf("redirect missing location: %w", err))
	}
	rewriteScheme(loc)
	if err := checkRedirectScheme(from.URL, loc); err != nil {
		return nil, redirectFailure(from, resp.StatusCode, err)
	}
	key, err := redirectKey(loc)
	if err != nil {
		return nil, redirectFailure(from, resp.StatusCode, err)
	}
	if _, dup := seen[key]; dup {
		return nil, redirectFailure(from, resp.StatusCode, ErrRedirectLoop)
	}
	loc.Fragment = ""
	out, err := cloneForRedirect(from, loc)
	if err != nil {
		return nil, redirectFailure(from, resp.StatusCode, err)
	}
	return out, nil
}

func checkRedirectScheme(from, to *url.URL) error {
	if strings.EqualFold(to.Scheme, "https") {
		return nil
	}
	if from != nil && strings.EqualFold(from.Scheme, "https") && strings.EqualFold(to.Scheme, "http") {
		return ErrRedirectDowngrade
	}
	return fmt.Errorf("%w: %s", ErrRedirectNotHTTPS, to.Scheme)
}

func rewriteScheme(u *url.URL) {
	if u == nil {
		return
	}
	switch strings.ToLower(u.Scheme) {
	case "davs":
		u.Scheme = "https"
	case "dav":
		u.Scheme = "http"
	default:
		u.Scheme = strings.ToLower(u.Scheme)
	}
}

func cloneForRedirect(from *http.Request, target *url.URL) (*http.Request, error) {
	body, err := replayBody(from)
	if err != nil {
		return nil, err
	}
	ctx := from.Context()
	if ctx == nil {
		return nil, errors.New("nil request context")
	}
	out, err := http.NewRequestWithContext(ctx, from.Method, target.String(), body)
	if err != nil {
		return nil, err
	}
	out.Header = from.Header.Clone()
	dropHopByHop(out.Header)
	out.Header.Del("Host")
	out.Host = target.Host
	if from.GetBody != nil {
		out.GetBody = from.GetBody
		out.ContentLength = from.ContentLength
	}
	return out, nil
}

func replayBody(from *http.Request) (io.Reader, error) {
	if from.Body == nil || from.Body == http.NoBody {
		return nil, nil
	}
	if from.GetBody == nil {
		return nil, errors.New("redirect of a request with a non-replayable body")
	}
	return from.GetBody()
}

func redirectKey(u *url.URL) (string, error) {
	if u == nil {
		return "", errors.New("nil request url")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return "", fmt.Errorf("unsupported scheme %q", scheme)
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", errors.New("url missing host")
	}
	port := u.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	path := u.EscapedPath()
	if path == "" {
		path = "/"
	}
	key := scheme + "://" + net.JoinHostPort(host, port) + path
	if u.RawQuery != "" {
		key += "?" + u.RawQuery
	}
	return key, nil
}

var hopByHop = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

func dropHopByHop(h http.Header) {
	if conn := h.Get("Connection"); conn != "" {
		for name := range strings.SplitSeq(conn, ",") {
			if name = strings.TrimSpace(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopByHop {
		h.Del(name)
	}
}

func redirectFailure(req *http.Request, status int, err error) error {
	op, raw := requestInfo(req)
	return &Error{
		Op:         op,
		URL:        raw,
		StatusCode: status,
		Code:       CodeEINVAL,
		Err:        err,
	}
}

func transportFailure(req *http.Request, err error) error {
	op, raw := requestInfo(req)
	code := CodeEIO
	recoverable := true
	switch {
	case errors.Is(err, context.Canceled):
		code = CodeECANCELED
		recoverable = false
	case errors.Is(err, context.DeadlineExceeded):
		code = CodeETIMEDOUT
	default:
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			code = CodeETIMEDOUT
		} else if errors.Is(err, syscall.ECONNRESET) {
			code = CodeECONNRESET
		}
	}
	return &Error{
		Op:          op,
		URL:         raw,
		Code:        code,
		Recoverable: recoverable,
		Err:         err,
	}
}

func requestInfo(req *http.Request) (op, raw string) {
	if req == nil {
		return "", ""
	}
	if req.URL != nil {
		raw = req.URL.String()
	}
	return req.Method, raw
}

func discard(resp *http.Response) error {
	if resp == nil || resp.Body == nil {
		return nil
	}
	_, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return errors.Join(err, resp.Body.Close())
}
