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

// Command slowsrc is an HTTPS reverse proxy that dribbles GET bodies.
//
// The cancel integration test points a pull copy at this proxy so the
// destination XRootD receives the file slowly enough to abort mid-way.
// HEAD and other methods are forwarded immediately. Tokens are forwarded
// and never logged.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"
)

func main() {
	listen := flag.String("listen", ":8443", "HTTPS listen address")
	certFile := flag.String("cert", "", "TLS certificate PEM")
	keyFile := flag.String("key", "", "TLS private key PEM")
	caFile := flag.String("ca", "", "CA PEM for the upstream")
	upstream := flag.String("upstream", "https://xrd-a:8443", "upstream origin, no trailing slash")
	rate := flag.Int("rate", 64*1024, "maximum GET body bytes per second")
	flag.Parse()
	if flag.NArg() > 0 || *certFile == "" || *keyFile == "" || *caFile == "" || *upstream == "" || *rate < 1 {
		fmt.Fprintf(os.Stderr, "usage: slowsrc -cert file -key file -ca file [-upstream url] [-rate bytes]\n")
		os.Exit(2)
	}
	pool := x509.NewCertPool()
	pem, err := os.ReadFile(*caFile) //nolint:gosec // G304: -ca is a local path from the command line
	if err != nil {
		fmt.Fprintf(os.Stderr, "slowsrc: %s\n", err)
		os.Exit(1)
	}
	if !pool.AppendCertsFromPEM(pem) {
		fmt.Fprintf(os.Stderr, "slowsrc: no certificates in %s\n", *caFile)
		os.Exit(1)
	}
	cert, err := tls.LoadX509KeyPair(*certFile, *keyFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "slowsrc: %s\n", err)
		os.Exit(1)
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
	}}}
	srv := &http.Server{
		Addr: *listen,
		Handler: &proxy{
			upstream: *upstream,
			client:   client,
			rate:     *rate,
		},
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		},
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       5 * time.Minute,
	}
	if err := srv.ListenAndServeTLS("", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "slowsrc: %s\n", err)
		os.Exit(1)
	}
}

type proxy struct {
	upstream string
	client   *http.Client
	rate     int
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "ok\n")
		return
	}
	// The origin is the fixed -upstream flag. Only the path comes from
	// the caller, and the caller is the integration test.
	target, err := url.JoinPath(p.upstream, r.URL.EscapedPath()) //nolint:gosec // G704: upstream is operator configuration, not a remote redirect
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	up, err := http.NewRequestWithContext(r.Context(), r.Method, target, r.Body) //nolint:gosec // G704: target host is the fixed upstream
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	copyHeaders(up.Header, r.Header)
	resp, err := p.client.Do(up) //nolint:gosec // G704: request URL host is the fixed upstream
	if err != nil {
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	copyHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	var body io.Reader = resp.Body
	if r.Method == http.MethodGet && resp.StatusCode == http.StatusOK {
		body = &slowReader{r: resp.Body, rate: p.rate}
	}
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 16*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}

func copyHeaders(dst, src http.Header) {
	for key, values := range src {
		if key == "Host" || key == "Content-Length" || key == "Transfer-Encoding" {
			continue
		}
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

// slowReader spaces reads so the average rate stays near rate bytes/s.
type slowReader struct {
	r    io.Reader
	rate int
}

func (s *slowReader) Read(p []byte) (int, error) {
	if len(p) > 16*1024 {
		p = p[:16*1024]
	}
	n, err := s.r.Read(p)
	if n > 0 && s.rate > 0 {
		time.Sleep(time.Duration(n) * time.Second / time.Duration(s.rate))
	}
	return n, err
}
