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

package httpclient

import (
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
)

// hashFile is an OpenSSL hashed-dir name, the IGTF layout under
// /etc/grid-security/certificates: eight hex digits, a dot, and a
// generation number. c_rehash writes these as symlinks to the PEM.
var hashFile = regexp.MustCompile(`^[0-9a-fA-F]{8}\.[0-9]+$`)

// loadCADir reads hashed CA files from dir. When system is set, those
// certificates are added to a copy of the system pool. The returned
// pool is not modified again.
func loadCADir(dir string, system bool) (*x509.CertPool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("http.ca_path: %s: %w", dir, err)
	}
	var pool *x509.CertPool
	if system {
		pool, err = x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("http.append_system_roots: %w", err)
		}
	} else {
		pool = x509.NewCertPool()
	}
	n := 0
	for _, entry := range entries {
		name := entry.Name()
		if !hashFile.MatchString(name) {
			continue
		}
		added, err := appendCertFile(pool, filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		n += added
	}
	if n == 0 {
		return nil, fmt.Errorf("http.ca_path: %s contains no hashed CA certificates", dir)
	}
	return pool, nil
}

func appendCertFile(pool *x509.CertPool, path string) (int, error) {
	// Hashed names are chosen by the operator's CA directory, not by a request.
	raw, err := os.ReadFile(path) //nolint:gosec // G304: read a CA file under http.ca_path
	if err != nil {
		return 0, fmt.Errorf("http.ca_path: %s: %w", path, err)
	}
	n := 0
	rest := raw
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return 0, fmt.Errorf("http.ca_path: %s: %w", path, err)
		}
		pool.AddCert(cert)
		n++
	}
	if n == 0 {
		return 0, fmt.Errorf("http.ca_path: %s contains no certificates", path)
	}
	return n, nil
}
