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
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/dynamic-entropy/rta/internal/webdav"
)

func TestHeadReadsDigestSizeAndToken(t *testing.T) {
	var gotAuth, gotDigest, gotMethod string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotDigest = r.Header.Get("Want-Digest")
		gotMethod = r.Method
		w.Header().Set("Digest", "adler32=ff, md5=1B2M2Y8AsgTpgAmY7PhCfg==")
		w.Header().Set("Content-Length", "99")
		w.Header().Set("ETag", `"abc"`)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	c := newHTTPClient(t)
	meta, err := c.Head(t.Context(), srv.URL+"/atlas/file", "raw-token", "adler32", "md5")
	if err != nil {
		t.Fatal(err)
	}
	if gotMethod != http.MethodHead {
		t.Fatalf("method = %s", gotMethod)
	}
	if gotAuth != "Bearer raw-token" {
		t.Fatalf("Authorization = %q", gotAuth)
	}
	if gotDigest != "adler32, md5" {
		t.Fatalf("Want-Digest = %q", gotDigest)
	}
	if !meta.Exists || meta.Size != 99 || meta.ETag != "abc" {
		t.Fatalf("meta = %+v", meta)
	}
	if meta.Digests["adler32"] != "000000ff" {
		t.Fatalf("adler32 = %q", meta.Digests["adler32"])
	}
	if meta.Digests["md5"] != "d41d8cd98f00b204e9800998ecf8427e" {
		t.Fatalf("md5 = %q", meta.Digests["md5"])
	}
}

// A server may close an idle connection just as the next request goes
// out. Repeating these methods is harmless, so the caller must not see it.
func TestRequestsSurviveAClosedIdleConnection(t *testing.T) {
	calls := map[string]func(*webdav.Client, context.Context, string) error{
		"MKCOL":  func(c *webdav.Client, ctx context.Context, u string) error { return c.Mkcol(ctx, u, "") },
		"DELETE": func(c *webdav.Client, ctx context.Context, u string) error { return c.Delete(ctx, u, "") },
		"PROPFIND": func(c *webdav.Client, ctx context.Context, u string) error {
			_, err := c.Propfind(ctx, u, "")
			return err
		},
	}
	for method, call := range calls {
		t.Run(method, func(t *testing.T) {
			var mu sync.Mutex
			seen := map[string]int{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header["Idempotency-Key"] != nil {
					t.Error("Idempotency-Key was sent")
				}
				mu.Lock()
				seen[r.RemoteAddr]++
				second := seen[r.RemoteAddr] == 2
				mu.Unlock()
				if !second {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				conn, _, err := http.NewResponseController(w).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
			}))
			t.Cleanup(srv.Close)
			c := newHTTPClient(t)
			if _, err := c.Head(t.Context(), srv.URL+"/d", ""); err != nil {
				t.Fatal(err)
			}
			var status *webdav.Error
			if err := call(c, t.Context(), srv.URL+"/d"); err != nil && (!errors.As(err, &status) || status.StatusCode != http.StatusNotFound) {
				t.Fatalf("the closed connection reached the caller: %v", err)
			}
			if len(seen) != 2 {
				t.Fatalf("connections %d, want a second one", len(seen))
			}
		})
	}
}

func TestHeadMissingIsNotAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	meta, err := newHTTPClient(t).Head(t.Context(), srv.URL+"/nope", "")
	if err != nil {
		t.Fatal(err)
	}
	if meta.Exists || meta.StatusCode != http.StatusNotFound {
		t.Fatalf("meta = %+v", meta)
	}
}

func TestHeadOmitsWantDigestWhenNoAlgorithm(t *testing.T) {
	var digest string
	var set bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, set = r.Header["Want-Digest"]
		digest = r.Header.Get("Want-Digest")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	if _, err := newHTTPClient(t).Head(t.Context(), srv.URL+"/f", ""); err != nil {
		t.Fatal(err)
	}
	if set || digest != "" {
		t.Fatalf("Want-Digest set = %v value %q", set, digest)
	}
}

func TestHeadRejectsBadDigest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Digest", "adler32=zz")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	meta, err := newHTTPClient(t).Head(t.Context(), srv.URL+"/f", "", "adler32")
	if err == nil {
		t.Fatalf("bad digest returned meta %+v", meta)
	}
}

func TestStatusMappingOnVerbs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var status int
		switch path.Base(r.URL.Path) {
		case "401":
			status = http.StatusUnauthorized
		case "403":
			status = http.StatusForbidden
		case "404":
			status = http.StatusNotFound
		case "409":
			status = http.StatusConflict
		case "412":
			status = http.StatusPreconditionFailed
		case "405":
			status = http.StatusMethodNotAllowed
		case "500":
			status = http.StatusInternalServerError
		case "503":
			status = http.StatusServiceUnavailable
		case "507":
			status = http.StatusInsufficientStorage
		case "408":
			status = http.StatusRequestTimeout
		default:
			status = http.StatusOK
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	c := newHTTPClient(t)
	cases := []struct {
		name string
		call func(url string) error
		path string
		code string
		rec  bool
	}{
		{name: "401", call: func(u string) error { _, err := c.Head(t.Context(), u, "t"); return err }, path: "/401", code: webdav.CodeEACCES},
		{name: "403", call: func(u string) error { _, err := c.Head(t.Context(), u, "t"); return err }, path: "/403", code: webdav.CodeEACCES},
		{name: "delete 404", call: func(u string) error { return c.Delete(t.Context(), u, "t") }, path: "/404", code: webdav.CodeENOENT},
		{name: "mkcol 409", call: func(u string) error { return c.Mkcol(t.Context(), u, "t") }, path: "/409", code: webdav.CodeENOENT},
		{name: "412", call: func(u string) error { _, err := c.Head(t.Context(), u, "t"); return err }, path: "/412", code: webdav.CodeEEXIST},
		{name: "405", call: func(u string) error { _, err := c.Head(t.Context(), u, "t"); return err }, path: "/405", code: webdav.CodeENOTSUP},
		{name: "500", call: func(u string) error { _, err := c.Head(t.Context(), u, "t"); return err }, path: "/500", code: webdav.CodeEIO, rec: true},
		{name: "503", call: func(u string) error { return c.Delete(t.Context(), u, "t") }, path: "/503", code: webdav.CodeEIO, rec: true},
		{name: "507", call: func(u string) error { return c.Mkcol(t.Context(), u, "t") }, path: "/507", code: webdav.CodeENOSPC, rec: true},
		{name: "408", call: func(u string) error { _, err := c.Head(t.Context(), u, "t"); return err }, path: "/408", code: webdav.CodeETIMEDOUT, rec: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(srv.URL + tc.path)
			var se *webdav.Error
			if !errors.As(err, &se) {
				t.Fatalf("error = %v, want *webdav.Error", err)
			}
			if se.Code != tc.code || se.Recoverable != tc.rec {
				t.Fatalf("code = %s recoverable = %v, want %s recoverable %v", se.Code, se.Recoverable, tc.code, tc.rec)
			}
			if tc.code == webdav.CodeENOENT && !webdav.IsNotExist(err) {
				t.Fatal("IsNotExist was false")
			}
			if tc.code == webdav.CodeENOTSUP && !webdav.IsMethodNotAllowed(err) {
				t.Fatal("IsMethodNotAllowed was false")
			}
		})
	}
}

func TestTransportErrorsAreClassified(t *testing.T) {
	cases := []struct {
		name string
		err  error
		code string
		rec  bool
	}{
		{name: "timeout", err: timeoutErr("i/o timeout"), code: webdav.CodeETIMEDOUT, rec: true},
		{name: "reset", err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, code: webdav.CodeECONNRESET, rec: true},
		{name: "canceled", err: context.Canceled, code: webdav.CodeECANCELED, rec: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doer := &scriptDoer{next: func(int, *http.Request) (*http.Response, error) {
				return nil, tc.err
			}}
			c, err := webdav.New(doer)
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.Head(t.Context(), "https://se.example/file", "tok")
			var se *webdav.Error
			if !errors.As(err, &se) {
				t.Fatalf("error = %v", err)
			}
			if se.Code != tc.code || se.Recoverable != tc.rec {
				t.Fatalf("code = %s recoverable = %v, want %s %v", se.Code, se.Recoverable, tc.code, tc.rec)
			}
		})
	}
}

func TestPropfindDepthZero(t *testing.T) {
	const body = `<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/atlas/dir/</d:href>
    <d:propstat>
      <d:prop>
        <d:getcontentlength>42</d:getcontentlength>
        <d:resourcetype><d:collection/></d:resourcetype>
        <d:getetag>"dir-etag"</d:getetag>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>`
	var depth, auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		depth = r.Header.Get("Depth")
		auth = r.Header.Get("Authorization")
		if r.Method != "PROPFIND" {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	meta, err := newHTTPClient(t).Propfind(t.Context(), srv.URL+"/atlas/dir/", "tok")
	if err != nil {
		t.Fatal(err)
	}
	if depth != "0" || auth != "Bearer tok" {
		t.Fatalf("Depth = %q Authorization = %q", depth, auth)
	}
	if !meta.Exists || meta.Kind != webdav.KindCollection || meta.Size != 42 || meta.ETag != "dir-etag" {
		t.Fatalf("meta = %+v", meta)
	}
}

func TestPropfindFileAndMissing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if path.Base(r.URL.Path) == "missing" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		const body = `<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:">
  <D:response>
    <D:href>/atlas/file</D:href>
    <D:propstat>
      <D:prop>
        <D:getcontentlength>7</D:getcontentlength>
        <D:resourcetype></D:resourcetype>
      </D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
</D:multistatus>`
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	c := newHTTPClient(t)
	meta, err := c.Propfind(t.Context(), srv.URL+"/atlas/file", "")
	if err != nil {
		t.Fatal(err)
	}
	if !meta.Exists || meta.Kind != webdav.KindFile || meta.Size != 7 {
		t.Fatalf("file meta = %+v", meta)
	}
	missing, err := c.Propfind(t.Context(), srv.URL+"/missing", "")
	if err != nil {
		t.Fatal(err)
	}
	if missing.Exists || missing.StatusCode != http.StatusNotFound {
		t.Fatalf("missing meta = %+v", missing)
	}
}

func TestStatFallsBackToPropfind(t *testing.T) {
	const body = `<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:">
  <D:response>
    <D:href>/atlas/dir</D:href>
    <D:propstat>
      <D:prop>
        <D:resourcetype><D:collection/></D:resourcetype>
        <D:getcontentlength>1</D:getcontentlength>
      </D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
</D:multistatus>`
	var methods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	meta, err := newHTTPClient(t).Stat(t.Context(), srv.URL+"/atlas/dir", "tok")
	if err != nil {
		t.Fatal(err)
	}
	if len(methods) != 2 || methods[0] != http.MethodHead || methods[1] != "PROPFIND" {
		t.Fatalf("methods = %v", methods)
	}
	if !meta.Exists || meta.Kind != webdav.KindCollection || meta.Size != 1 {
		t.Fatalf("meta = %+v", meta)
	}
}

func TestDeleteSuccessAndNotFound(t *testing.T) {
	var method, auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method = r.Method
		auth = r.Header.Get("Authorization")
		if path.Base(r.URL.Path) == "gone" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	c := newHTTPClient(t)
	if err := c.Delete(t.Context(), srv.URL+"/atlas/file", "tok"); err != nil {
		t.Fatal(err)
	}
	if method != http.MethodDelete || auth != "Bearer tok" {
		t.Fatalf("method %s auth %q", method, auth)
	}
	err := c.Delete(t.Context(), srv.URL+"/gone", "tok")
	if !webdav.IsNotExist(err) {
		t.Fatalf("missing delete = %v, want ENOENT", err)
	}
}

func TestMkcolParentsCreatesOnlyMissing(t *testing.T) {
	t.Run("skips existing", func(t *testing.T) {
		tr := newTree()
		tr.dirs["/a"] = true
		c, srv := tr.server(t)
		if err := c.MkcolParents(t.Context(), srv.URL+"/a/b/c/file", "tok"); err != nil {
			t.Fatal(err)
		}
		if strings.Join(tr.mkcols(), ",") != "/a/b,/a/b/c" {
			t.Fatalf("MKCOL = %v", tr.mkcols())
		}
		if tr.sawAuth != "Bearer tok" {
			t.Fatalf("Authorization = %q", tr.sawAuth)
		}
	})
	t.Run("all missing", func(t *testing.T) {
		tr := newTree()
		c, srv := tr.server(t)
		if err := c.MkcolParents(t.Context(), srv.URL+"/a/b/file", "tok"); err != nil {
			t.Fatal(err)
		}
		if strings.Join(tr.mkcols(), ",") != "/a,/a/b" {
			t.Fatalf("MKCOL = %v", tr.mkcols())
		}
	})
	t.Run("all present", func(t *testing.T) {
		tr := newTree()
		tr.dirs["/a"] = true
		tr.dirs["/a/b"] = true
		c, srv := tr.server(t)
		if err := c.MkcolParents(t.Context(), srv.URL+"/a/b/file", "tok"); err != nil {
			t.Fatal(err)
		}
		if len(tr.mkcols()) != 0 {
			t.Fatalf("MKCOL = %v, want none", tr.mkcols())
		}
	})
	t.Run("head not allowed", func(t *testing.T) {
		tr := newTree()
		tr.dirs["/a"] = true
		tr.head405["/a"] = true
		c, srv := tr.server(t)
		if err := c.MkcolParents(t.Context(), srv.URL+"/a/b/file", "tok"); err != nil {
			t.Fatal(err)
		}
		if strings.Join(tr.mkcols(), ",") != "/a/b" {
			t.Fatalf("MKCOL = %v", tr.mkcols())
		}
		if len(tr.props) != 1 || tr.props[0] != "/a" {
			t.Fatalf("PROPFIND = %v, want /a", tr.props)
		}
	})
	t.Run("file parent is rejected", func(t *testing.T) {
		tr := newTree()
		tr.files["/a"] = true
		tr.head405["/a"] = true
		c, srv := tr.server(t)
		err := c.MkcolParents(t.Context(), srv.URL+"/a/b/file", "tok")
		if err == nil {
			t.Fatal("created a child of a file")
		}
		if len(tr.mkcols()) != 0 {
			t.Fatalf("MKCOL = %v", tr.mkcols())
		}
	})
	t.Run("mkcol already exists is success", func(t *testing.T) {
		tr := newTree()
		tr.mkcol405["/a"] = true
		c, srv := tr.server(t)
		if err := c.MkcolParents(t.Context(), srv.URL+"/a/b/file", "tok"); err != nil {
			t.Fatal(err)
		}
		if strings.Join(tr.mkcols(), ",") != "/a,/a/b" {
			t.Fatalf("MKCOL = %v", tr.mkcols())
		}
	})
	t.Run("no parents", func(t *testing.T) {
		tr := newTree()
		c, srv := tr.server(t)
		if err := c.MkcolParents(t.Context(), srv.URL+"/file", "tok"); err != nil {
			t.Fatal(err)
		}
		if len(tr.mkcols()) != 0 || len(tr.heads) != 0 {
			t.Fatalf("MKCOL %v HEAD %v", tr.mkcols(), tr.heads)
		}
	})
}

func TestDavsRewrittenToHTTPS(t *testing.T) {
	doer := &scriptDoer{}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := c.Head(t.Context(), "davs://SE.Example/atlas/file", "tok", "adler32")
	if err != nil {
		t.Fatal(err)
	}
	if !meta.Exists {
		t.Fatalf("meta = %+v", meta)
	}
	if len(doer.calls) != 1 {
		t.Fatalf("calls = %d", len(doer.calls))
	}
	if doer.calls[0].url != "https://SE.Example/atlas/file" {
		t.Fatalf("url = %s", doer.calls[0].url)
	}
	if doer.calls[0].digest != "adler32" || doer.calls[0].auth != "Bearer tok" {
		t.Fatalf("call = %+v", doer.calls[0])
	}
}

func TestHeadUnknownLength(t *testing.T) {
	doer := &scriptDoer{next: func(int, *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        make(http.Header),
			Body:          io.NopCloser(strings.NewReader("")),
			ContentLength: -1,
		}, nil
	}}
	c, err := webdav.New(doer)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := c.Head(t.Context(), "https://se.example/f", "")
	if err != nil {
		t.Fatal(err)
	}
	if meta.Size != -1 {
		t.Fatalf("size = %d, want -1", meta.Size)
	}
}

type timeoutErr string

func (e timeoutErr) Error() string   { return string(e) }
func (e timeoutErr) Timeout() bool   { return true }
func (e timeoutErr) Temporary() bool { return true }

func newHTTPClient(t *testing.T) *webdav.Client {
	t.Helper()
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	c, err := webdav.New(hc)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type collectionTree struct {
	mu       sync.Mutex
	dirs     map[string]bool
	files    map[string]bool
	head405  map[string]bool
	mkcol405 map[string]bool
	mkcol    []string
	heads    []string
	props    []string
	sawAuth  string
}

func newTree() *collectionTree {
	return &collectionTree{
		dirs:     map[string]bool{},
		files:    map[string]bool{},
		head405:  map[string]bool{},
		mkcol405: map[string]bool{},
	}
}

func (tr *collectionTree) server(t *testing.T) (*webdav.Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(tr.serve))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return newHTTPClient(t), srv
}

func (tr *collectionTree) serve(w http.ResponseWriter, r *http.Request) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if auth := r.Header.Get("Authorization"); auth != "" {
		tr.sawAuth = auth
	}
	p := path.Clean(r.URL.Path)
	switch r.Method {
	case http.MethodHead:
		tr.heads = append(tr.heads, p)
		if tr.head405[p] {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if tr.dirs[p] || tr.files[p] {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	case "PROPFIND":
		_, _ = io.Copy(io.Discard, r.Body)
		tr.props = append(tr.props, p)
		if r.Header.Get("Depth") != "0" {
			http.Error(w, "depth", http.StatusBadRequest)
			return
		}
		switch {
		case tr.dirs[p]:
			writeProp(w, true)
		case tr.files[p]:
			writeProp(w, false)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	case "MKCOL":
		tr.mkcol = append(tr.mkcol, p)
		if tr.mkcol405[p] {
			// HEAD already reported this path missing. 405 means another
			// client created it. Later children must see the parent.
			tr.dirs[p] = true
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		parent := path.Dir(p)
		if parent != "/" && !tr.dirs[parent] {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if tr.dirs[p] || tr.files[p] {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		tr.dirs[p] = true
		w.WriteHeader(http.StatusCreated)
	default:
		http.Error(w, "method", http.StatusMethodNotAllowed)
	}
}

func (tr *collectionTree) mkcols() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]string(nil), tr.mkcol...)
}

func writeProp(w http.ResponseWriter, collection bool) {
	kind := ""
	if collection {
		kind = "<D:collection/>"
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = io.WriteString(w, `<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:">
  <D:response>
    <D:href>/collection</D:href>
    <D:propstat>
      <D:prop>
        <D:resourcetype>`+kind+`</D:resourcetype>
      </D:prop>
      <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
  </D:response>
</D:multistatus>`)
}
