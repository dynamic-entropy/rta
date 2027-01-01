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
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
)

const (
	methodPropfind = "PROPFIND"
	methodMkcol    = "MKCOL"
)

// Kind is whether a PROPFIND result is a file or a collection.
// HEAD does not carry a resource type, so it leaves Kind unknown.
type Kind int

const (
	// KindUnknown is a result that did not say if the resource is a collection.
	KindUnknown Kind = iota
	// KindFile is a resource whose resourcetype is empty.
	KindFile
	// KindCollection is a WebDAV collection.
	KindCollection
)

// Meta is the metadata a HEAD or PROPFIND returned.
type Meta struct {
	// URL is the final resource URL, after redirects and scheme rewrite.
	URL string
	// Exists is false when the server answered 404.
	// A 404 from HEAD or PROPFIND is not an error: the caller asked
	// whether the resource is there. DELETE and MKCOL still return ENOENT.
	Exists bool
	// StatusCode is the HTTP status of that answer.
	StatusCode int
	// Size is Content-Length or getcontentlength. It is -1 when the
	// server did not send a length.
	Size int64
	// Kind is collection, file, or unknown.
	Kind Kind
	// Digests maps adler32 and md5 to lowercase hex. Adler32 is 8 digits.
	// It is nil when the response had no Digest header.
	Digests map[string]string
	// ETag is the entity tag with one pair of surrounding quotes removed.
	ETag string
}

const propfindBody = `<?xml version="1.0" encoding="utf-8"?>
<D:propfind xmlns:D="DAV:">
  <D:prop>
    <D:getcontentlength/>
    <D:resourcetype/>
    <D:getetag/>
  </D:prop>
</D:propfind>`

// Head requests rawURL.
//
// algos, when set, are sent as Want-Digest (comma-separated, lowercase).
// A Digest header is parsed with ParseDigest. davs and dav are rewritten
// to https and http. A 404 returns a Meta with Exists false.
func (c *Client) Head(ctx context.Context, rawURL, token string, algos ...string) (*Meta, error) {
	var cancel context.CancelFunc
	if wantsDigest(algos) {
		ctx, cancel = c.limitChecksum(ctx)
	} else {
		ctx, cancel = c.limitMetadata(ctx)
	}
	defer cancel()
	u, err := resourceURL(rawURL)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u.String(), nil)
	if err != nil {
		return nil, err
	}
	setBearer(req.Header, token)
	setWantDigest(req.Header, algos)
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	final := responseURL(resp, u)
	if resp.StatusCode == http.StatusNotFound {
		if derr := discard(resp); derr != nil {
			return nil, derr
		}
		return &Meta{URL: final, StatusCode: resp.StatusCode, Size: -1}, nil
	}
	if !success(resp.StatusCode) {
		derr := discard(resp)
		st := statusError(http.MethodHead, final, resp.StatusCode)
		if derr != nil {
			return nil, errors.Join(st, derr)
		}
		return nil, st
	}
	meta := &Meta{
		URL:        final,
		Exists:     true,
		StatusCode: resp.StatusCode,
		Size:       responseLength(resp),
		ETag:       trimQuotes(resp.Header.Get("ETag")),
	}
	digests, derr := digestsOf(resp)
	if cerr := discard(resp); cerr != nil {
		if derr != nil {
			return nil, errors.Join(derr, cerr)
		}
		return nil, cerr
	}
	if derr != nil {
		return nil, &Error{Op: http.MethodHead, URL: final, StatusCode: resp.StatusCode, Code: CodeEINVAL, Err: derr}
	}
	meta.Digests = digests
	return meta, nil
}

// Propfind requests properties of rawURL with Depth: 0.
// A 404 returns a Meta with Exists false. The body is a multistatus
// document; getcontentlength, resourcetype, and getetag are kept.
func (c *Client) Propfind(ctx context.Context, rawURL, token string) (*Meta, error) {
	var cancel context.CancelFunc
	ctx, cancel = c.limitMetadata(ctx)
	defer cancel()
	u, err := resourceURL(rawURL)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, methodPropfind, u.String(), strings.NewReader(propfindBody))
	if err != nil {
		return nil, err
	}
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(propfindBody)), nil
	}
	req.ContentLength = int64(len(propfindBody))
	req.Header.Set("Depth", "0")
	req.Header.Set("Content-Type", "application/xml; charset=utf-8")
	setReplayable(req.Header)
	setBearer(req.Header, token)
	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	final := responseURL(resp, u)
	if resp.StatusCode == http.StatusNotFound {
		if derr := discard(resp); derr != nil {
			return nil, derr
		}
		return &Meta{URL: final, StatusCode: resp.StatusCode, Size: -1}, nil
	}
	if !success(resp.StatusCode) {
		derr := discard(resp)
		st := statusError(methodPropfind, final, resp.StatusCode)
		if derr != nil {
			return nil, errors.Join(st, derr)
		}
		return nil, st
	}
	body, rerr := readLimited(resp.Body, maxPropfindBody)
	if cerr := resp.Body.Close(); cerr != nil {
		if rerr != nil {
			return nil, errors.Join(rerr, cerr)
		}
		return nil, cerr
	}
	if rerr != nil {
		return nil, &Error{Op: methodPropfind, URL: final, StatusCode: resp.StatusCode, Code: CodeEIO, Err: rerr}
	}
	props, err := parseMultiStatus(body)
	if err != nil {
		return nil, &Error{Op: methodPropfind, URL: final, StatusCode: resp.StatusCode, Code: CodeEIO, Err: err}
	}
	return metaFromProps(final, resp.StatusCode, props), nil
}

// Stat is HEAD, and PROPFIND Depth:0 when the server refuses HEAD.
// Digests come from HEAD. The PROPFIND fallback does not repeat them.
func (c *Client) Stat(ctx context.Context, rawURL, token string, algos ...string) (*Meta, error) {
	meta, err := c.Head(ctx, rawURL, token, algos...)
	if err == nil || !IsMethodNotAllowed(err) {
		return meta, err
	}
	return c.Propfind(ctx, rawURL, token)
}

// Delete removes rawURL.
// A 404 is ENOENT. The cleanup step treats that as success; this method
// reports it so the caller can tell a missing file from a refused delete.
func (c *Client) Delete(ctx context.Context, rawURL, token string) error {
	return c.empty(ctx, http.MethodDelete, rawURL, token)
}

// Mkcol creates the collection at rawURL and does not create parents.
// A 405 means the collection already exists and is returned as an error.
// MkcolParents treats that 405 as success.
func (c *Client) Mkcol(ctx context.Context, rawURL, token string) error {
	return c.empty(ctx, methodMkcol, rawURL, token)
}

// MkcolParents creates the missing parent collections of fileURL.
// fileURL is the file, not the directory that will hold it. Parents that
// already exist are not sent MKCOL. A parent that HEAD refuses is checked
// with PROPFIND. A parent that is a file is an error. A MKCOL that loses
// a race and gets 405 is treated as the collection existing.
func (c *Client) MkcolParents(ctx context.Context, fileURL, token string) error {
	u, err := resourceURL(fileURL)
	if err != nil {
		return err
	}
	for _, parent := range parentURLs(u) {
		meta, err := c.Stat(ctx, parent, token)
		if err != nil {
			return err
		}
		if meta.Exists {
			if meta.Kind == KindFile {
				return &Error{
					Op:   methodMkcol,
					URL:  parent,
					Code: CodeEINVAL,
					Err:  errors.New("parent path is a file"),
				}
			}
			continue
		}
		if err := c.Mkcol(ctx, parent, token); err != nil {
			if IsMethodNotAllowed(err) {
				continue
			}
			return err
		}
	}
	return nil
}

// setReplayable lets the transport repeat a request when the server closed
// the pooled connection before answering. It already does that for HEAD.
// MKCOL, DELETE, and PROPFIND can be repeated too: the second answer is at
// worst "exists" or "missing", and callers accept both. An empty value
// marks the request and is not sent.
func setReplayable(h http.Header) {
	h["Idempotency-Key"] = nil
}

func (c *Client) empty(ctx context.Context, method, rawURL, token string) error {
	var cancel context.CancelFunc
	ctx, cancel = c.limitMetadata(ctx)
	defer cancel()
	u, err := resourceURL(rawURL)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return err
	}
	setReplayable(req.Header)
	setBearer(req.Header, token)
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	final := responseURL(resp, u)
	status := resp.StatusCode
	if derr := discard(resp); derr != nil {
		if !success(status) {
			return errors.Join(statusError(method, final, status), derr)
		}
		return derr
	}
	if !success(status) {
		return statusError(method, final, status)
	}
	return nil
}

func success(status int) bool {
	return status >= 200 && status <= 299
}

func resourceURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse url: %w", err)
	}
	if u.Host == "" {
		return nil, errors.New("url missing host")
	}
	switch strings.ToLower(u.Scheme) {
	case "davs":
		u.Scheme = "https"
	case "dav":
		u.Scheme = "http"
	case "https", "http":
		u.Scheme = strings.ToLower(u.Scheme)
	default:
		return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	return u, nil
}

func parentURLs(file *url.URL) []string {
	clean := path.Clean(file.Path)
	if clean == "/" || clean == "." {
		return nil
	}
	dir := path.Dir(clean)
	if dir == "/" || dir == "." {
		return nil
	}
	parts := strings.Split(strings.Trim(dir, "/"), "/")
	base := *file
	base.RawQuery = ""
	base.Fragment = ""
	base.RawPath = ""
	out := make([]string, 0, len(parts))
	for i, part := range parts {
		if part == "" {
			continue
		}
		u := base
		u.Path = "/" + strings.Join(parts[:i+1], "/")
		out = append(out, u.String())
	}
	return out
}

func setBearer(h http.Header, token string) {
	if token == "" {
		return
	}
	if len(token) >= 7 && strings.EqualFold(token[:7], "bearer ") {
		h.Set("Authorization", token)
		return
	}
	h.Set("Authorization", "Bearer "+token)
}

func wantsDigest(algos []string) bool {
	for _, algo := range algos {
		if strings.TrimSpace(algo) != "" {
			return true
		}
	}
	return false
}

func setWantDigest(h http.Header, algos []string) {
	parts := make([]string, 0, len(algos))
	for _, algo := range algos {
		algo = strings.ToLower(strings.TrimSpace(algo))
		if algo == "" {
			continue
		}
		parts = append(parts, algo)
	}
	if len(parts) == 0 {
		return
	}
	h.Set("Want-Digest", strings.Join(parts, ", "))
}

func responseURL(resp *http.Response, fallback *url.URL) string {
	if resp != nil && resp.Request != nil && resp.Request.URL != nil {
		return resp.Request.URL.String()
	}
	if fallback == nil {
		return ""
	}
	return fallback.String()
}

func responseLength(resp *http.Response) int64 {
	if resp.ContentLength >= 0 {
		return resp.ContentLength
	}
	if v := resp.Header.Get("Content-Length"); v != "" {
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err == nil && n >= 0 {
			return n
		}
	}
	return -1
}

func digestsOf(resp *http.Response) (map[string]string, error) {
	values := resp.Header.Values("Digest")
	if len(values) == 0 {
		return nil, nil
	}
	out := make(map[string]string)
	for _, value := range values {
		part, err := ParseDigest(value)
		if err != nil {
			return nil, err
		}
		for algo, sum := range part {
			if _, ok := out[algo]; !ok {
				out[algo] = sum
			}
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func metaFromProps(final string, httpStatus int, props davProps) *Meta {
	status := httpStatus
	exists := success(httpStatus)
	if props.status != 0 {
		status = props.status
		exists = success(props.status)
	}
	kind := KindUnknown
	if props.sawType {
		kind = KindFile
		if props.collection {
			kind = KindCollection
		}
	}
	size := int64(-1)
	if props.length != "" {
		if n, err := strconv.ParseInt(strings.TrimSpace(props.length), 10, 64); err == nil && n >= 0 {
			size = n
		}
	}
	return &Meta{
		URL:        final,
		Exists:     exists,
		StatusCode: status,
		Size:       size,
		Kind:       kind,
		ETag:       trimQuotes(props.etag),
	}
}

func readLimited(r io.Reader, limit int) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(body) > limit {
		return nil, errors.New("response body exceeds 1MiB")
	}
	return body, nil
}

func trimQuotes(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}
