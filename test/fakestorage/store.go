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
	"crypto/md5" //nolint:gosec // G501: RFC 3230 content digest, not a password hash
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/adler32"
	"html"
	"io"
	"maps"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
)

// Object is one file in the store.
//
// A non-nil Body is stored as those bytes and Size is ignored. Adler32
// and md5 are computed unless Digests already has that algorithm.
// Adler32 is eight lowercase hex digits. MD5 is standard base64, which
// is the RFC 3230 encoding. A nil Body with Size greater than zero is a
// sparse object: GET yields Size zero bytes and only Digests are
// served. A nil Body with Size zero is an empty file.
//
// Digest keys are matched case-insensitively to Want-Digest.
type Object struct {
	Body    []byte
	Size    int64
	Digests map[string]string
}

type seedFile struct {
	path string
	info Object
}

type node struct {
	dir     bool
	body    []byte
	size    int64
	sparse  bool
	digests map[string]string
}

type store struct {
	mu    sync.Mutex
	nodes map[string]*node
}

func newStore() *store {
	return &store{nodes: map[string]*node{"/": {dir: true}}}
}

var (
	errMissingParent = errors.New("parent missing")
	errNotFile       = errors.New("not a file")
)

func (s *store) seed(filePath string, info Object) error {
	filePath = cleanPath(filePath)
	if filePath == "/" {
		return errors.New("file path is the root collection")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureParents(filePath); err != nil {
		return err
	}
	s.nodes[filePath] = newFile(info)
	return nil
}

func (s *store) seedDir(dir string) error {
	dir = cleanPath(dir)
	if dir == "/" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureParents(dir); err != nil {
		return err
	}
	if n, ok := s.nodes[dir]; ok && !n.dir {
		return errors.New(dir + " is a file")
	}
	s.nodes[dir] = &node{dir: true}
	return nil
}

func (s *store) ensureParents(filePath string) error {
	parent := path.Dir(filePath)
	if parent == "/" || parent == "." {
		return nil
	}
	if err := s.ensureParents(parent); err != nil {
		return err
	}
	n, ok := s.nodes[parent]
	if !ok {
		s.nodes[parent] = &node{dir: true}
		return nil
	}
	if !n.dir {
		return errors.New(parent + " is not a collection")
	}
	return nil
}

func (s *store) parentOK(filePath string) error {
	parent := path.Dir(filePath)
	n, ok := s.nodes[parent]
	if !ok || !n.dir {
		return errMissingParent
	}
	return nil
}

// put stores body at filePath. The parent collection must exist.
// created reports that this call inserted the object.
func (s *store) put(filePath string, body []byte) (created bool, err error) {
	filePath = cleanPath(filePath)
	if filePath == "/" {
		return false, errNotFile
	}
	if body == nil {
		body = []byte{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.parentOK(filePath); err != nil {
		return false, err
	}
	if n, ok := s.nodes[filePath]; ok && n.dir {
		return false, errNotFile
	}
	_, existed := s.nodes[filePath]
	s.nodes[filePath] = newFile(Object{Body: append([]byte{}, body...)})
	return !existed, nil
}

func (s *store) serve(w *capture, r *http.Request, filePath string, body []byte) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		s.serveGet(w, r, filePath)
	case http.MethodPut:
		s.servePut(w, filePath, body)
	case http.MethodDelete:
		s.serveDelete(w, filePath)
	case MethodMkcol:
		s.serveMkcol(w, filePath, body)
	case MethodPropfind:
		s.servePropfind(w, r, filePath)
	default:
		return false
	}
	return true
}

func (s *store) serveGet(w *capture, r *http.Request, filePath string) {
	n, ok := s.snapshot(filePath)
	if !ok {
		http.Error(w, "fakestorage: not found\n", http.StatusNotFound)
		return
	}
	if n.dir {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Error(w, "fakestorage: collection\n", http.StatusMethodNotAllowed)
		return
	}
	applyDigest(w, r, &n)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(n.size, 10))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	if n.sparse {
		_, _ = io.CopyN(w, zeroReader{}, n.size)
		return
	}
	_, _ = w.Write(n.body)
}

func (s *store) servePut(w *capture, filePath string, body []byte) {
	created, err := s.put(filePath, body)
	if err != nil {
		writeStoreErr(w, err)
		return
	}
	if created {
		w.WriteHeader(http.StatusCreated)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *store) serveDelete(w *capture, filePath string) {
	filePath = cleanPath(filePath)
	if filePath == "/" {
		http.Error(w, "fakestorage: not allowed\n", http.StatusMethodNotAllowed)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[filePath]; !ok {
		http.Error(w, "fakestorage: not found\n", http.StatusNotFound)
		return
	}
	prefix := filePath + "/"
	for p := range s.nodes {
		if p == filePath || strings.HasPrefix(p, prefix) {
			delete(s.nodes, p)
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *store) serveMkcol(w *capture, filePath string, body []byte) {
	if len(body) != 0 {
		http.Error(w, "fakestorage: unsupported media type\n", http.StatusUnsupportedMediaType)
		return
	}
	filePath = cleanPath(filePath)
	if filePath == "/" {
		http.Error(w, "fakestorage: already exists\n", http.StatusMethodNotAllowed)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.nodes[filePath]; ok {
		http.Error(w, "fakestorage: already exists\n", http.StatusMethodNotAllowed)
		return
	}
	if err := s.parentOK(filePath); err != nil {
		writeStoreErr(w, err)
		return
	}
	s.nodes[filePath] = &node{dir: true}
	w.WriteHeader(http.StatusCreated)
}

func (s *store) servePropfind(w *capture, r *http.Request, filePath string) {
	depth := strings.TrimSpace(r.Header.Get("Depth"))
	if depth != "" && depth != "0" {
		http.Error(w, "fakestorage: only Depth 0 is supported\n", http.StatusForbidden)
		return
	}
	n, ok := s.snapshot(filePath)
	if !ok {
		http.Error(w, "fakestorage: not found\n", http.StatusNotFound)
		return
	}
	payload := propfindXML(filePath, &n)
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = w.Write(payload)
}

func (s *store) snapshot(filePath string) (node, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[filePath]
	if !ok {
		return node{}, false
	}
	cp := *n
	cp.body = cloneBytes(n.body)
	cp.digests = cloneDigests(n.digests)
	return cp, true
}

func writeStoreErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errMissingParent), errors.Is(err, errNotFile):
		http.Error(w, "fakestorage: parent missing\n", http.StatusConflict)
	default:
		http.Error(w, "fakestorage: "+err.Error()+"\n", http.StatusInternalServerError)
	}
}

func newFile(info Object) *node {
	n := &node{digests: map[string]string{}}
	if info.Body == nil && info.Size > 0 {
		n.sparse = true
		n.size = info.Size
	} else {
		body := info.Body
		if body == nil {
			body = []byte{}
		}
		n.body = body
		n.size = int64(len(body))
		n.digests["adler32"] = adlerHex(body)
		n.digests["md5"] = md5B64(body)
	}
	for algo, value := range info.Digests {
		n.digests[strings.ToLower(strings.TrimSpace(algo))] = value
	}
	return n
}

func adlerHex(body []byte) string {
	var raw [4]byte
	binary.BigEndian.PutUint32(raw[:], adler32.Checksum(body))
	return hex.EncodeToString(raw[:])
}

func md5B64(body []byte) string {
	sum := md5.Sum(body) //nolint:gosec // G401: RFC 3230 content digest, not a password hash
	return base64.StdEncoding.EncodeToString(sum[:])
}

func applyDigest(w http.ResponseWriter, r *http.Request, n *node) {
	algo, value, ok := chooseDigest(r.Header.Values("Want-Digest"), n.digests)
	if !ok {
		return
	}
	w.Header().Set("Digest", algo+"="+value)
}

type wantDigest struct {
	algo string
	q    float64
	pos  int
}

func chooseDigest(headers []string, have map[string]string) (string, string, bool) {
	var wants []wantDigest
	pos := 0
	for _, header := range headers {
		for part := range strings.SplitSeq(header, ",") {
			algo, q, ok := parseWant(part)
			if !ok {
				continue
			}
			wants = append(wants, wantDigest{algo: algo, q: q, pos: pos})
			pos++
		}
	}
	best := -1
	for i, want := range wants {
		if want.q <= 0 {
			continue
		}
		if _, ok := have[want.algo]; !ok {
			continue
		}
		if best < 0 || want.q > wants[best].q || (want.q == wants[best].q && want.pos < wants[best].pos) {
			best = i
		}
	}
	if best < 0 {
		return "", "", false
	}
	algo := wants[best].algo
	return algo, have[algo], true
}

func parseWant(part string) (string, float64, bool) {
	part = strings.TrimSpace(part)
	if part == "" {
		return "", 0, false
	}
	bits := strings.Split(part, ";")
	algo := strings.ToLower(strings.TrimSpace(bits[0]))
	if algo == "" || strings.ContainsAny(algo, " \t=") {
		return "", 0, false
	}
	q := 1.0
	for _, param := range bits[1:] {
		key, value, ok := strings.Cut(strings.TrimSpace(param), "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(key), "q") {
			continue
		}
		parsed, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err != nil || parsed < 0 || parsed > 1 {
			return "", 0, false
		}
		q = parsed
	}
	return algo, q, true
}

func propfindXML(filePath string, n *node) []byte {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?>`)
	b.WriteString(`<D:multistatus xmlns:D="DAV:">`)
	b.WriteString(`<D:response><D:href>`)
	b.WriteString(html.EscapeString(filePath))
	b.WriteString(`</D:href><D:propstat><D:prop>`)
	if !n.dir {
		b.WriteString(`<D:getcontentlength>`)
		b.WriteString(strconv.FormatInt(n.size, 10))
		b.WriteString(`</D:getcontentlength>`)
	}
	b.WriteString(`<D:resourcetype>`)
	if n.dir {
		b.WriteString(`<D:collection/>`)
	}
	b.WriteString(`</D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>`)
	return []byte(b.String())
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

func cleanPath(p string) string {
	if p == "" {
		return "/"
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return path.Clean(p)
}

func cloneDigests(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}
