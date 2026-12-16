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
	"bytes"
	"encoding/xml"
	"errors"
	"io"
	"strconv"
	"strings"
)

// maxPropfindBody is the most XML a Depth:0 PROPFIND may return.
// A single resource is a few kilobytes. Anything larger is refused
// rather than buffered without a limit.
const maxPropfindBody = 1 << 20

type davProps struct {
	status     int
	length     string
	etag       string
	sawType    bool
	collection bool
}

func parseMultiStatus(body []byte) (davProps, error) {
	dec := xml.NewDecoder(bytes.NewReader(body))
	var stack []string
	var cur *davProps
	var got *davProps
	inPropstat := false
	var text strings.Builder

	flush := func() {
		if cur == nil || len(stack) == 0 {
			text.Reset()
			return
		}
		val := strings.TrimSpace(text.String())
		text.Reset()
		if val == "" {
			return
		}
		switch stack[len(stack)-1] {
		case "status":
			code := httpStatusCode(val)
			// A later failing propstat must not hide a successful one.
			// Servers split properties into one propstat per status.
			if inPropstat {
				if cur.status == 0 || (cur.status >= 400 && code >= 200 && code <= 299) {
					cur.status = code
				}
			} else if cur.status == 0 {
				cur.status = code
			}
		case "getcontentlength":
			cur.length = val
		case "getetag":
			cur.etag = val
		}
	}

	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return davProps{}, err
		}
		switch el := tok.(type) {
		case xml.StartElement:
			flush()
			name := strings.ToLower(el.Name.Local)
			stack = append(stack, name)
			switch name {
			case "response":
				cur = &davProps{}
			case "propstat":
				inPropstat = true
			case "resourcetype":
				if cur != nil {
					cur.sawType = true
				}
			case "collection":
				if cur != nil {
					cur.collection = true
					cur.sawType = true
				}
			}
		case xml.EndElement:
			flush()
			name := strings.ToLower(el.Name.Local)
			switch name {
			case "response":
				if cur != nil && got == nil {
					copied := *cur
					got = &copied
				}
				cur = nil
			case "propstat":
				inPropstat = false
			}
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		case xml.CharData:
			_, _ = text.Write(el)
		}
	}
	if got == nil {
		return davProps{}, errors.New("propfind response has no resource")
	}
	return *got, nil
}

func httpStatusCode(line string) int {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	n, err := strconv.Atoi(fields[1])
	if err != nil {
		return 0
	}
	return n
}
