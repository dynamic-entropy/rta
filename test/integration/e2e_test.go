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

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestPullChecksumBoth(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	res, sum, body := h.copyFile(ctx, t, msg.CopyPull, true, 2753, h.env.xrdB)
	if res.State != msg.StatusDone || res.CopyModeUsed != msg.CopyPull || res.AgentID != "rta-it" {
		t.Fatalf("result state %s mode %s agent %s err %+v", res.State, res.CopyModeUsed, res.AgentID, res.Error)
	}
	if res.Bytes != int64(len(body)) {
		t.Fatalf("bytes %d want %d", res.Bytes, len(body))
	}
	if res.Checksum == nil || res.Checksum.Algo != "adler32" || res.Checksum.Source != sum || res.Checksum.Destination != sum {
		t.Fatalf("checksum %+v want %s", res.Checksum, sum)
	}
}

func TestPushChecksumBoth(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	res, sum, body := h.copyFile(ctx, t, msg.CopyPush, true, 2754, h.env.xrdB)
	if res.State != msg.StatusDone || res.CopyModeUsed != msg.CopyPush || res.AgentID != "rta-it" {
		t.Fatalf("result state %s mode %s agent %s err %+v", res.State, res.CopyModeUsed, res.AgentID, res.Error)
	}
	if res.Bytes != int64(len(body)) {
		t.Fatalf("bytes %d want %d", res.Bytes, len(body))
	}
	if res.Checksum == nil || res.Checksum.Algo != "adler32" || res.Checksum.Source != sum || res.Checksum.Destination != sum {
		t.Fatalf("checksum %+v want %s", res.Checksum, sum)
	}
}

func TestOverwriteDisabled(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	name := newID(t)
	body := []byte("rta-integration overwrite " + name + "\n")
	sum := sumOf(body)
	srcTok := h.token(ctx)
	dstTok := h.token(ctx)
	src := h.env.xrdA + "/data/" + name
	dst := h.env.xrdB + "/data/" + name
	h.put(ctx, src, srcTok, body)
	h.put(ctx, dst, dstTok, body)
	id := h.publish(ctx, jobSpec{
		name: name, src: src, dst: dst,
		srcToken: srcTok, dstToken: dstTok,
		body: body, sum: sum,
		mode: msg.CopyPull, overwrite: false, scitag: 2755,
	})
	res := h.waitResult(ctx, id)
	if res.State != msg.StatusFailed || res.Error == nil {
		t.Fatalf("result state %s err %+v", res.State, res.Error)
	}
	if res.Error.Code != msg.CodeEEXIST || res.Error.Recoverable {
		t.Fatalf("error %+v", res.Error)
	}
	if !strings.Contains(res.Error.Message, msg.FileExistsMessage) {
		t.Fatalf("message %q", res.Error.Message)
	}
	if res.DstFile == nil || res.DstFile.Size != int64(len(body)) || res.DstFile.ChecksumType != "adler32" || res.DstFile.ChecksumValue != sum {
		t.Fatalf("dst_file %+v", res.DstFile)
	}
}

func TestCancelMidTransfer(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	name := newID(t)
	// The pull reads through the rate-limited proxy, so a few hundred
	// kilobytes stays in flight long enough to cancel.
	body := bytes.Repeat([]byte("rta-it-cancel\n"), (256<<10)/14+1)
	body = body[:256<<10]
	sum := sumOf(body)
	srcTok := h.token(ctx)
	dstTok := h.token(ctx)
	h.put(ctx, h.env.xrdA+"/data/"+name, srcTok, body)
	src := h.env.slow + "/data/" + name
	dst := h.env.xrdB + "/data/" + name
	id := h.publish(ctx, jobSpec{
		name: name, src: src, dst: dst,
		srcToken: srcTok, dstToken: dstTok,
		body: body, sum: sum,
		mode: msg.CopyPull, overwrite: true, scitag: 2756,
	})
	// The proxy holds the pull open for several seconds. Cancel once
	// the copy has had time to start, before it can finish.
	time.Sleep(2 * time.Second)
	select {
	case m := <-h.results:
		res, err := msg.ParseTransferResult(m.Data)
		if err == nil && res.TransferID == id {
			t.Fatalf("terminal result before cancel: %s %+v", res.State, res.Error)
		}
	default:
	}
	h.cancel(ctx, id)
	res := h.waitResult(ctx, id)
	if res.State != msg.StatusCanceled || res.Error != nil || res.DstFile != nil {
		t.Fatalf("result state %s err %+v dst %+v", res.State, res.Error, res.DstFile)
	}
	clean := time.Now().Add(20 * time.Second)
	for time.Now().Before(clean) {
		if len(findNamed(h.env.dataB, name)) == 0 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("partial destination remains: %v", findNamed(h.env.dataB, name))
}

func TestRedirectPreservesAuthorization(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	res, _, _ := h.copyFile(ctx, t, msg.CopyPull, true, 3351, h.env.redir)
	if res.State != msg.StatusDone || res.CopyModeUsed != msg.CopyPull {
		t.Fatalf("result state %s mode %s err %s", res.State, res.CopyModeUsed, redactErr(res.Error))
	}
	// The object name is the last segment of the source URL. It has to
	// land on xrd-b. That only happens when rta follows the manager's
	// 307 and sends the bearer token again. A manager that stored the
	// file itself would show it on the redirector volume.
	name := pathBase(res.SourceURLUsed)
	if name == "" || name == "/" {
		t.Fatal("result has no source url")
	}
	if len(findNamed(h.env.dataB, name)) == 0 {
		t.Fatalf("file %s is not on the data server; redirect was not followed. tree %v", name, listTree(h.env.dataB))
	}
	if len(findNamed(h.env.dataRedir, name)) != 0 {
		t.Fatalf("redirector stored %s itself: %v", name, findNamed(h.env.dataRedir, name))
	}
}

func TestSciTagHeader(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const tag = int64(24681)
	res, _, _ := h.copyFile(ctx, t, msg.CopyPull, true, tag, h.env.xrdB)
	if res.State != msg.StatusDone {
		t.Fatalf("result state %s err %+v", res.State, res.Error)
	}
	needle := "24681"
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if logHas(h.env.logDir, "scitag", needle) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("XRootD logs have no SciTag %s\n%s", needle, clip(logTail(h.env.logDir)))
}

func TestAnonymousDenied(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	missing := h.env.xrdA + "/data/no-such-" + newID(t)
	code := h.status(ctx, missing, "")
	if code != http.StatusUnauthorized && code != http.StatusForbidden {
		t.Fatalf("anonymous status %d", code)
	}
	tok := h.token(ctx)
	code = h.status(ctx, missing, tok)
	if code != http.StatusNotFound {
		t.Fatalf("authorized missing file status %d", code)
	}
}

func (h *harness) copyFile(ctx context.Context, t *testing.T, mode msg.CopyMode, overwrite bool, scitag int64, dstBase string) (*msg.TransferResult, string, []byte) {
	t.Helper()
	name := newID(t)
	body := []byte("rta-integration " + name + "\n")
	sum := sumOf(body)
	srcTok := h.token(ctx)
	dstTok := h.token(ctx)
	src := h.env.xrdA + "/data/" + name
	dst := dstBase + "/data/" + name
	h.put(ctx, src, srcTok, body)
	id := h.publish(ctx, jobSpec{
		name: name, src: src, dst: dst,
		srcToken: srcTok, dstToken: dstTok,
		body: body, sum: sum,
		mode: mode, overwrite: overwrite, scitag: scitag,
	})
	return h.waitResult(ctx, id), sum, body
}

func redactErr(err *msg.TransferError) string {
	if err == nil {
		return "<nil>"
	}
	msgText := err.Message
	if i := strings.Index(msgText, "Bearer"); i >= 0 {
		msgText = msgText[:i] + "Bearer [redacted]"
	}
	return fmt.Sprintf("%s %s %s http=%d", err.Scope, err.Phase, err.Code, err.HTTPStatus) + " " + msgText
}

func pathBase(raw string) string {
	if i := strings.LastIndex(raw, "/"); i >= 0 {
		return raw[i+1:]
	}
	return raw
}

func logHas(root, a, b string) bool {
	found := false
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || found {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		if bytes.Contains(bytes.ToLower(raw), []byte(a)) && bytes.Contains(raw, []byte(b)) {
			found = true
		}
		return nil
	})
	return found
}

func logTail(root string) []byte {
	var tail []byte
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		if len(raw) > 2000 {
			raw = raw[len(raw)-2000:]
		}
		tail = append(tail, '\n', '-', '-', ' ')
		tail = append(tail, path...)
		tail = append(tail, '\n')
		tail = append(tail, raw...)
		return nil
	})
	return tail
}
