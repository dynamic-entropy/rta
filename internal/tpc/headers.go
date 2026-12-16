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
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/token"
)

const methodCopy = "COPY"

// canonicalURL rewrites davs to https and dav to http, the same
// mapping as gfal get_canonical_uri and davix dropDav. The fragment
// is dropped: it is not part of the request target or of Source and
// Destination.
func canonicalURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, errors.New("parse url")
	}
	if u.Host == "" {
		return nil, errors.New("url missing host")
	}
	if u.User != nil {
		return nil, errors.New("url userinfo is not allowed")
	}
	switch strings.ToLower(u.Scheme) {
	case "davs":
		u.Scheme = "https"
	case "dav":
		u.Scheme = "http"
	case "https", "http":
		u.Scheme = strings.ToLower(u.Scheme)
	default:
		return nil, errors.New("url scheme must be http, https, dav, or davs")
	}
	u.Fragment = ""
	u.RawFragment = ""
	return u, nil
}

// checksumHeader is RequireChecksumVerification.
//
// gfal sends false when the active side is not the one that should
// verify: pull with a target check (or no check), and push with a
// source check (or no check). dCache treats a missing header as true,
// which is the other case (pull checks only the source, push checks
// only the target). The header is always written so the default is
// not left to the server. An empty mode is none.
func checksumHeader(mode msg.CopyMode, sum msg.ChecksumMode) (string, error) {
	if sum == "" {
		sum = msg.ChecksumNone
	}
	switch sum {
	case msg.ChecksumNone, msg.ChecksumSource, msg.ChecksumTarget, msg.ChecksumBoth:
	default:
		return "", errors.New("checksum mode must be none, source, target, or both")
	}
	verify := true
	switch mode {
	case msg.CopyPush:
		if sum == msg.ChecksumNone || sum == msg.ChecksumSource || sum == msg.ChecksumBoth {
			verify = false
		}
	case msg.CopyPull:
		if sum == msg.ChecksumNone || sum == msg.ChecksumTarget || sum == msg.ChecksumBoth {
			verify = false
		}
	default:
		return "", errors.New("copy mode must be pull or push")
	}
	if verify {
		return "true", nil
	}
	return "false", nil
}

// streamHeader is X-Number-Of-Streams. The header is omitted at the
// default of one unless send is set, which is how a config or a job
// option forces the hint onto the request. Zero is sent as one.
func streamHeader(streams int64, send bool) (string, error) {
	if streams < 0 || streams > msg.MaxStreams {
		return "", errors.New("streams must be between 0 and 16")
	}
	if streams <= 1 && !send {
		return "", nil
	}
	if streams < 1 {
		streams = 1
	}
	return strconv.FormatInt(streams, 10), nil
}

func sciTagHeader(tag int64) (string, error) {
	if tag < 0 || tag > msg.MaxSciTag {
		return "", errors.New("scitag must be between 0 and 65535")
	}
	if tag == 0 {
		return "", nil
	}
	return strconv.FormatInt(tag, 10), nil
}

func applyHeaders(h http.Header, mode msg.CopyMode, passive, streams, checksum, scitag string, overwrite bool, bearer token.CopyHeaders) {
	if mode == msg.CopyPush {
		h.Set("Destination", passive)
	} else {
		h.Set("Source", passive)
	}
	h.Set("Credential", "none")
	h.Set("X-No-Delegate", "true")
	if streams != "" {
		h.Set("X-Number-Of-Streams", streams)
	}
	if overwrite {
		h.Set("Overwrite", "T")
	} else {
		h.Set("Overwrite", "F")
	}
	// Go would store these two as Requirechecksumverification and
	// Scitag. Storage elements compare the spec spelling.
	setExact(h, "RequireChecksumVerification", checksum)
	if scitag != "" {
		setExact(h, "SciTag", scitag)
	}
	bearer.Set(h)
}

// setExact writes key with the spelling the caller passed.
// Header.Set rewrites mixed-case names, and Header.Del looks the name
// up in canonical form, so a previous canonical entry is removed and
// the spec name is then stored as its own map key.
func setExact(h http.Header, key, value string) {
	if h == nil {
		return
	}
	h.Del(key)
	delete(h, key)
	h[key] = []string{value}
}

// clip keeps a storage message inside the classifier's phrase rules:
// no surrounding space, no controls, and a bounded length so a long
// body cannot blow the result message.
func clip(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
	const maxBytes = 512
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	for s != "" && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return strings.TrimSpace(s)
}
