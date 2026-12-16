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

package fakestorage_test

import (
	"bytes"
	"crypto/md5" //nolint:gosec // G501: RFC 3230 content digest, not a password hash
	"encoding/base64"
	"fmt"
	"hash/adler32"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/dynamic-entropy/rta/test/fakestorage"
)

func TestWantDigestComputedAndPinned(t *testing.T) {
	const payload = "hi"
	srv := fakestorage.New(t,
		fakestorage.WithFile("/computed", []byte(payload)),
		fakestorage.WithObject("/pinned", fakestorage.Object{
			Body:    []byte(payload),
			Digests: map[string]string{"adler32": "0a1b2c3d"},
		}),
		fakestorage.WithObject("/sparse", fakestorage.Object{
			Size:    4,
			Digests: map[string]string{"adler32": "00000001"},
		}),
	)

	resp, _ := headDigest(t, srv, "/computed", "adler32")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Digest") != adlerDigest([]byte(payload)) {
		t.Fatalf("computed adler %d %q", resp.StatusCode, resp.Header.Get("Digest"))
	}
	if resp.ContentLength != int64(len(payload)) {
		t.Fatalf("length %d", resp.ContentLength)
	}
	resp, _ = headDigest(t, srv, "/computed", "ADLER32")
	if resp.Header.Get("Digest") != adlerDigest([]byte(payload)) {
		t.Fatalf("case %q", resp.Header.Get("Digest"))
	}
	resp, _ = headDigest(t, srv, "/computed", "md5")
	if resp.Header.Get("Digest") != md5Digest([]byte(payload)) {
		t.Fatalf("md5 %q", resp.Header.Get("Digest"))
	}
	resp, _ = headDigest(t, srv, "/computed", "sha256")
	if resp.Header.Get("Digest") != "" {
		t.Fatalf("unsupported digest %q", resp.Header.Get("Digest"))
	}
	resp, _ = headDigest(t, srv, "/computed", "adler32;q=0, md5;q=0.4")
	if resp.Header.Get("Digest") != md5Digest([]byte(payload)) {
		t.Fatalf("quality %q", resp.Header.Get("Digest"))
	}
	resp, _ = headDigest(t, srv, "/computed", "md5;q=0.2, adler32;q=0.9")
	if resp.Header.Get("Digest") != adlerDigest([]byte(payload)) {
		t.Fatalf("preferred %q", resp.Header.Get("Digest"))
	}

	resp, body := do(t, srv.Client, http.MethodGet, srv.URL+"/computed", nil, want("adler32"))
	if resp.StatusCode != http.StatusOK || string(body) != payload || resp.Header.Get("Digest") != adlerDigest([]byte(payload)) {
		t.Fatalf("get %d %q digest %q", resp.StatusCode, body, resp.Header.Get("Digest"))
	}

	resp, _ = headDigest(t, srv, "/pinned", "adler32")
	if resp.Header.Get("Digest") != "adler32=0a1b2c3d" {
		t.Fatalf("pinned %q", resp.Header.Get("Digest"))
	}
	resp, _ = headDigest(t, srv, "/pinned", "md5")
	if resp.Header.Get("Digest") != md5Digest([]byte(payload)) {
		t.Fatalf("pinned still computes md5 %q", resp.Header.Get("Digest"))
	}

	resp, body = do(t, srv.Client, http.MethodGet, srv.URL+"/sparse", nil, nil)
	if resp.StatusCode != http.StatusOK || resp.ContentLength != 4 || !bytes.Equal(body, []byte{0, 0, 0, 0}) {
		t.Fatalf("sparse %d len %d body %v", resp.StatusCode, resp.ContentLength, body)
	}
	resp, _ = headDigest(t, srv, "/sparse", "adler32")
	if resp.Header.Get("Digest") != "adler32=00000001" {
		t.Fatalf("sparse digest %q", resp.Header.Get("Digest"))
	}
	resp, _ = headDigest(t, srv, "/sparse", "md5")
	if resp.Header.Get("Digest") != "" {
		t.Fatalf("sparse md5 %q", resp.Header.Get("Digest"))
	}
}

func TestFileStoreVerbs(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.WithDir("/seed"))

	resp, _ := do(t, srv.Client, http.MethodPut, srv.URL+"/a/b", bytes.NewReader([]byte("z")), nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("put without parent %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodMkcol, srv.URL+"/a/b", nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("mkcol without parent %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodMkcol, srv.URL+"/a", strings.NewReader("nope"), nil)
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("mkcol body %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodMkcol, srv.URL+"/a", nil, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("mkcol %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodMkcol, srv.URL+"/a", nil, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("mkcol again %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodPut, srv.URL+"/a/b", bytes.NewReader([]byte("z")), nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("put %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodPut, srv.URL+"/a/b", bytes.NewReader([]byte("zz")), nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("overwrite %d", resp.StatusCode)
	}
	resp, body := do(t, srv.Client, http.MethodGet, srv.URL+"/a/b", nil, nil)
	if resp.StatusCode != http.StatusOK || string(body) != "zz" {
		t.Fatalf("get %d %q", resp.StatusCode, body)
	}
	got := srv.Requests()
	var putBody []byte
	for _, rec := range got {
		if rec.Method == http.MethodPut && rec.Path == "/a/b" && rec.Status == http.StatusNoContent {
			putBody = rec.Body
		}
	}
	if string(putBody) != "zz" {
		t.Fatalf("recorded put %q", putBody)
	}

	resp, body = do(t, srv.Client, fakestorage.MethodPropfind, srv.URL+"/a/b", propfindBody(), depth("0"))
	if resp.StatusCode != http.StatusMultiStatus || !strings.Contains(string(body), "<D:getcontentlength>2</D:getcontentlength>") {
		t.Fatalf("propfind file %d %s", resp.StatusCode, body)
	}
	if strings.Contains(string(body), "collection") {
		t.Fatalf("file propfind is a collection: %s", body)
	}
	resp, body = do(t, srv.Client, fakestorage.MethodPropfind, srv.URL+"/a", nil, depth("0"))
	if resp.StatusCode != http.StatusMultiStatus || !strings.Contains(string(body), "collection") {
		t.Fatalf("propfind dir %d %s", resp.StatusCode, body)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodPropfind, srv.URL+"/a", nil, depth("1"))
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("depth %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, fakestorage.MethodPropfind, srv.URL+"/missing", nil, depth("0"))
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing propfind %d", resp.StatusCode)
	}

	resp, _ = do(t, srv.Client, http.MethodHead, srv.URL+"/a", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("head dir %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodDelete, srv.URL+"/a", nil, nil)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete tree %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodGet, srv.URL+"/a/b", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("child after delete %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodDelete, srv.URL+"/a", nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("delete missing %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodDelete, srv.URL+"/", nil, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("delete root %d", resp.StatusCode)
	}
	resp, _ = do(t, srv.Client, http.MethodGet, srv.URL+"/seed", nil, nil)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("get dir %d", resp.StatusCode)
	}

	resp, _ = do(t, srv.Client, http.MethodPut, srv.URL+"/missing/child", nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("put missing parent %d", resp.StatusCode)
	}
}

func TestScenarioOverridesFileStore(t *testing.T) {
	srv := fakestorage.New(t,
		fakestorage.WithFile("/f", []byte("stored")),
		fakestorage.Route(fakestorage.Scenario{
			Method: http.MethodHead,
			Path:   "/f",
			Steps:  []fakestorage.Step{fakestorage.Status(http.StatusForbidden, "")},
		}),
	)
	resp, _ := do(t, srv.Client, http.MethodHead, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("head %d", resp.StatusCode)
	}
	resp, body := do(t, srv.Client, http.MethodGet, srv.URL+"/f", nil, nil)
	if resp.StatusCode != http.StatusOK || string(body) != "stored" {
		t.Fatalf("get %d %q", resp.StatusCode, body)
	}
}

func TestSeedParentsAndBadPath(t *testing.T) {
	srv := fakestorage.New(t, fakestorage.WithFile("/a/b/c", []byte("x")))
	resp, body := do(t, srv.Client, http.MethodGet, srv.URL+"/a/b/c", nil, nil)
	if resp.StatusCode != http.StatusOK || string(body) != "x" {
		t.Fatalf("get %d %q", resp.StatusCode, body)
	}
	resp, body = do(t, srv.Client, fakestorage.MethodPropfind, srv.URL+"/a/b", nil, depth("0"))
	if resp.StatusCode != http.StatusMultiStatus || !strings.Contains(string(body), "collection") {
		t.Fatalf("parent %d %s", resp.StatusCode, body)
	}
}

func headDigest(t *testing.T, srv *fakestorage.Server, path, want string) (reply, []byte) {
	t.Helper()
	return do(t, srv.Client, http.MethodHead, srv.URL+path, nil, wantHeader(want))
}

func want(algo string) http.Header {
	return wantHeader(algo)
}

func wantHeader(value string) http.Header {
	h := http.Header{}
	h.Set("Want-Digest", value)
	return h
}

func depth(value string) http.Header {
	h := http.Header{}
	h.Set("Depth", value)
	return h
}

func propfindBody() io.Reader {
	return strings.NewReader(`<?xml version="1.0"?><propfind xmlns="DAV:"><allprop/></propfind>`)
}

func adlerDigest(body []byte) string {
	return fmt.Sprintf("adler32=%08x", adler32.Checksum(body))
}

func md5Digest(body []byte) string {
	sum := md5.Sum(body) //nolint:gosec // G401: RFC 3230 content digest, not a password hash
	return "md5=" + base64.StdEncoding.EncodeToString(sum[:])
}
