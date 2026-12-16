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

package webdav_test

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/dynamic-entropy/rta/internal/httpclient"
	"github.com/dynamic-entropy/rta/internal/webdav"
)

// scriptDoer records each request and answers from next.
// It does not follow redirects. That is the httpclient.Client contract.
type scriptDoer struct {
	calls []httpCall
	next  func(call int, r *http.Request) (*http.Response, error)
}

type httpCall struct {
	method string
	url    string
	auth   string
	digest string
	depth  string
	body   string
}

func (s *scriptDoer) Do(r *http.Request) (*http.Response, error) {
	call := httpCall{
		method: r.Method,
		auth:   r.Header.Get("Authorization"),
		digest: r.Header.Get("Want-Digest"),
		depth:  r.Header.Get("Depth"),
	}
	if r.URL != nil {
		call.url = r.URL.String()
	}
	if r.Body != nil && r.Body != http.NoBody {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		call.body = string(b)
	}
	s.calls = append(s.calls, call)
	if s.next == nil {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("")),
		}, nil
	}
	return s.next(len(s.calls)-1, r)
}

func redirectResponse(status int, loc string) *http.Response {
	h := make(http.Header)
	if loc != "" {
		h.Set("Location", loc)
	}
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader("")),
	}
}

func okResponse() *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
	}
}

func TestRedirect307KeepsAuthorizationAcrossHosts(t *testing.T) {
	const token = "Bearer secret-token"
	doer := &scriptDoer{next: func(call int, _ *http.Request) (*http.Response, error) {
		if call == 0 {
			return redirectResponse(http.StatusTemporaryRedirect, "https://data.example/atlas/file?x=1"), nil
		}
		return okResponse(), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://door.example/atlas/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", token)
	req.Header.Set("Want-Digest", "adler32")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Body != nil {
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if len(doer.calls) != 2 {
		t.Fatalf("requests = %d, want 2", len(doer.calls))
	}
	first, second := doer.calls[0], doer.calls[1]
	if first.url == second.url {
		t.Fatalf("both requests went to %s", first.url)
	}
	if !strings.Contains(second.url, "data.example") {
		t.Fatalf("second url = %s, want the Location host", second.url)
	}
	if second.method != http.MethodHead {
		t.Fatalf("second method = %s, want HEAD", second.method)
	}
	if second.auth != token {
		t.Fatalf("second Authorization = %q, want %q", second.auth, token)
	}
	if second.digest != "adler32" {
		t.Fatalf("second Want-Digest = %q, want adler32", second.digest)
	}
}

func TestRedirectLoopIsRejected(t *testing.T) {
	doer := &scriptDoer{next: func(call int, _ *http.Request) (*http.Response, error) {
		switch call {
		case 0:
			return redirectResponse(http.StatusTemporaryRedirect, "https://b.example/x"), nil
		default:
			return redirectResponse(http.StatusTemporaryRedirect, "https://a.example/x"), nil
		}
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://a.example/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := c.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, webdav.ErrRedirectLoop) {
		t.Fatalf("error = %v, want redirect loop", err)
	}
	if len(doer.calls) != 2 {
		t.Fatalf("requests = %d, want 2 (the repeated URL is not sent)", len(doer.calls))
	}
}

func TestRedirectSelfLoopIsRejected(t *testing.T) {
	doer := &scriptDoer{next: func(int, *http.Request) (*http.Response, error) {
		return redirectResponse(http.StatusTemporaryRedirect, "https://a.example/x"), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://a.example/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, webdav.ErrRedirectLoop) {
		t.Fatalf("error = %v, want redirect loop", err)
	}
	if len(doer.calls) != 1 {
		t.Fatalf("requests = %d, want 1", len(doer.calls))
	}
}

func TestRedirectHTTPSDowngradeIsRejected(t *testing.T) {
	doer := &scriptDoer{next: func(int, *http.Request) (*http.Response, error) {
		return redirectResponse(http.StatusTemporaryRedirect, "http://data.example/file"), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://door.example/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := c.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, webdav.ErrRedirectDowngrade) {
		t.Fatalf("error = %v, want https to http downgrade", err)
	}
	if len(doer.calls) != 1 {
		t.Fatalf("requests = %d, want 1 (downgrade was not followed)", len(doer.calls))
	}
}

func TestRedirectToHTTPIsRejected(t *testing.T) {
	doer := &scriptDoer{next: func(int, *http.Request) (*http.Response, error) {
		return redirectResponse(http.StatusFound, "http://other.example/file"), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "http://door.example/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil {
		t.Fatal("http Location was followed")
	}
	if errors.Is(err, webdav.ErrRedirectDowngrade) {
		t.Fatal("http to http was reported as a downgrade")
	}
	if len(doer.calls) != 1 {
		t.Fatalf("requests = %d, want 1", len(doer.calls))
	}
}

func TestRedirectLimitIsTen(t *testing.T) {
	doer := &scriptDoer{next: func(call int, _ *http.Request) (*http.Response, error) {
		if call >= 10 {
			return okResponse(), nil
		}
		return redirectResponse(http.StatusTemporaryRedirect, "https://h"+itoa(call+1)+".example/f"), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://h0.example/f", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d after 10 redirects", resp.StatusCode)
	}
	if len(doer.calls) != 11 {
		t.Fatalf("requests = %d, want 11 (original plus 10)", len(doer.calls))
	}

	over := &scriptDoer{next: func(call int, _ *http.Request) (*http.Response, error) {
		return redirectResponse(http.StatusTemporaryRedirect, "https://h"+itoa(call+1)+".example/f"), nil
	}}
	c, err = webdav.New(over)
	if err != nil {
		t.Fatal(err)
	}
	req, err = http.NewRequestWithContext(t.Context(), http.MethodHead, "https://h0.example/f", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = c.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, webdav.ErrTooManyRedirects) {
		t.Fatalf("error = %v, want too many redirects", err)
	}
	if len(over.calls) != 11 {
		t.Fatalf("requests = %d, want 11 (the 11th redirect is not sent)", len(over.calls))
	}
}

func TestRedirectRelativeLocationKeepsAuthorization(t *testing.T) {
	doer := &scriptDoer{next: func(call int, _ *http.Request) (*http.Response, error) {
		if call == 0 {
			return redirectResponse(http.StatusTemporaryRedirect, "/data/file"), nil
		}
		return okResponse(), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://door.example/atlas/file", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if len(doer.calls) != 2 {
		t.Fatalf("requests = %d, want 2", len(doer.calls))
	}
	if doer.calls[1].url != "https://door.example/data/file" {
		t.Fatalf("url = %s", doer.calls[1].url)
	}
	if doer.calls[1].auth != "Bearer tok" {
		t.Fatalf("Authorization = %q", doer.calls[1].auth)
	}
}

func TestRedirectDefaultPortIsTheSameTarget(t *testing.T) {
	doer := &scriptDoer{next: func(int, *http.Request) (*http.Response, error) {
		return redirectResponse(http.StatusTemporaryRedirect, "https://a.example:443/x"), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodHead, "https://a.example/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Do(req)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, webdav.ErrRedirectLoop) {
		t.Fatalf("error = %v, want redirect loop", err)
	}
	if len(doer.calls) != 1 {
		t.Fatalf("requests = %d, want 1", len(doer.calls))
	}
}

func TestRedirect302KeepsMethodAndDavsLocation(t *testing.T) {
	doer := &scriptDoer{next: func(call int, _ *http.Request) (*http.Response, error) {
		if call == 0 {
			return redirectResponse(http.StatusFound, "davs://data.example/file"), nil
		}
		return okResponse(), nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	body := "propfind-body"
	req, err := http.NewRequestWithContext(t.Context(), "PROPFIND", "https://door.example/file", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader(body)), nil
	}
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Depth", "0")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if len(doer.calls) != 2 {
		t.Fatalf("requests = %d, want 2", len(doer.calls))
	}
	second := doer.calls[1]
	if second.method != "PROPFIND" {
		t.Fatalf("method = %s, want PROPFIND", second.method)
	}
	if second.url != "https://data.example/file" {
		t.Fatalf("url = %s, want davs rewritten to https", second.url)
	}
	if second.auth != "Bearer tok" || second.depth != "0" || second.body != body {
		t.Fatalf("replayed request = %+v", second)
	}
}

// *httpclient.Client is the production Doer. This fails to compile if
// that client stops matching the interface.
var _ webdav.Doer = (*httpclient.Client)(nil)

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
