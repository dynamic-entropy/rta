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

package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Load reads a YAML file and the process environment.
// An empty path uses defaults and the environment only.
// The returned config has passed Validate. On error the config is nil.
func Load(path string) (*Config, error) {
	return LoadFile(path, os.Environ())
}

// LoadFile reads path and applies environ on top of the file.
// An empty path skips the file. environ uses the same RTA_ names as Parse.
func LoadFile(path string, environ []string) (*Config, error) {
	var data []byte
	if path != "" {
		var err error
		data, err = readConfig(path)
		if err != nil {
			return nil, err
		}
	}
	return Parse(data, environ)
}

// Parse decodes YAML, applies environ, and validates.
// data may be nil or empty, in which case only defaults and environ are used.
// A UTF-8 BOM is ignored. Unknown fields, duplicate keys, aliases, and a
// second document are errors. On error the config is nil.
func Parse(data []byte, environ []string) (*Config, error) {
	if len(data) > maxConfigBytes {
		return nil, fmt.Errorf("parse config: larger than %d bytes", maxConfigBytes)
	}
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	cfg := Defaults()
	if len(bytes.TrimSpace(data)) != 0 {
		if err := unmarshal(data, &cfg); err != nil {
			return nil, err
		}
	}
	// Report environment, normalization, and validation problems together
	// so one check lists every fix.
	var errs []error
	if err := applyEnv(&cfg, environ); err != nil {
		errs = append(errs, err)
	}
	if err := normalize(&cfg); err != nil {
		errs = append(errs, err)
	}
	if err := cfg.Validate(); err != nil {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func readConfig(path string) (data []byte, err error) {
	// The path is the configuration file the operator named.
	f, err := os.Open(path) //nolint:gosec // G304: operator-selected config path, not a joined archive path
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("read config: %w", cerr)
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("read config: %s: not a regular file", path)
	}
	if info.Size() > maxConfigBytes {
		return nil, fmt.Errorf("read config: %s: larger than %d bytes", path, maxConfigBytes)
	}
	data, err = io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	if int64(len(data)) > maxConfigBytes {
		return nil, fmt.Errorf("read config: %s: larger than %d bytes", path, maxConfigBytes)
	}
	return data, nil
}

func unmarshal(data []byte, cfg *Config) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return fmt.Errorf("parse config: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("parse config: multiple documents are not allowed")
		}
		return fmt.Errorf("parse config: %w", err)
	}
	root, err := documentRoot(&doc)
	if err != nil {
		return err
	}
	if root == nil {
		return nil
	}
	if err := checkNode(root, "", 0); err != nil {
		return err
	}
	strict := yaml.NewDecoder(bytes.NewReader(data))
	strict.KnownFields(true)
	if err := strict.Decode(cfg); err != nil {
		return fmt.Errorf("parse config: %w", err)
	}
	return nil
}

func documentRoot(doc *yaml.Node) (*yaml.Node, error) {
	if doc == nil || doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, nil
	}
	if len(doc.Content) != 1 {
		return nil, errors.New("parse config: multiple documents are not allowed")
	}
	root := doc.Content[0]
	if root == nil || isNullNode(root) {
		return nil, nil
	}
	if root.Kind != yaml.MappingNode {
		return nil, errors.New("parse config: must be a mapping")
	}
	return root, nil
}

func isNullNode(n *yaml.Node) bool {
	if n.Kind == 0 || shortTag(n.Tag) == "!!null" {
		return true
	}
	if n.Kind != yaml.ScalarNode || shortTag(n.Tag) == "!!str" {
		return false
	}
	return n.Value == "" || n.Value == "null" || n.Value == "~"
}

func checkNode(n *yaml.Node, path string, depth int) error {
	if n == nil {
		return nil
	}
	if depth > maxYAMLDepth {
		return fmt.Errorf("parse config: %s: nesting is too deep", emptyPath(path))
	}
	if n.Kind == yaml.AliasNode {
		return fmt.Errorf("parse config: %s: aliases are not allowed", emptyPath(path))
	}
	switch n.Kind {
	case yaml.DocumentNode:
		var errs []error
		for _, child := range n.Content {
			errs = add(errs, checkNode(child, path, depth+1))
		}
		return errors.Join(errs...)
	case yaml.MappingNode:
		return checkMapping(n, path, depth)
	case yaml.SequenceNode:
		var errs []error
		for i, child := range n.Content {
			errs = add(errs, checkNode(child, indexed(path, i), depth+1))
		}
		return errors.Join(errs...)
	case yaml.ScalarNode:
		return checkScalar(n, path)
	default:
		return fmt.Errorf("parse config: %s: unsupported value", emptyPath(path))
	}
}

func checkMapping(n *yaml.Node, path string, depth int) error {
	if len(n.Content)%2 != 0 {
		return fmt.Errorf("parse config: %s: malformed mapping", emptyPath(path))
	}
	seen := make(map[string]int, len(n.Content)/2)
	var errs []error
	for i := 0; i < len(n.Content); i += 2 {
		k := n.Content[i]
		v := n.Content[i+1]
		name, ok := mappingKey(k)
		if !ok {
			errs = add(errs, fmt.Errorf("parse config: %s: mapping keys must be strings", emptyPath(path)))
			continue
		}
		if name == "<<" {
			errs = add(errs, fmt.Errorf("parse config: %s: merge keys are not allowed", joinPath(path, name)))
			continue
		}
		child := joinPath(path, name)
		if line, exists := seen[name]; exists {
			errs = add(errs, fmt.Errorf("parse config: %s: duplicate key (first at line %d)", child, line))
			continue
		}
		seen[name] = k.Line
		errs = add(errs, checkNode(v, child, depth+1))
	}
	return errors.Join(errs...)
}

func mappingKey(k *yaml.Node) (string, bool) {
	if k == nil || k.Kind != yaml.ScalarNode {
		return "", false
	}
	tag := shortTag(k.Tag)
	if tag != "" && tag != "!!str" && tag != "!!merge" {
		return "", false
	}
	return k.Value, true
}

func checkScalar(n *yaml.Node, path string) error {
	switch shortTag(n.Tag) {
	case "", "!!str", "!!bool":
		return nil
	case "!!null":
		return fmt.Errorf("parse config: %s: must not be null", emptyPath(path))
	case "!!float":
		return fmt.Errorf("parse config: %s: must not be a floating-point number", emptyPath(path))
	case "!!int":
		if !decimalInt(n.Value) {
			return fmt.Errorf("parse config: %s: integers must be decimal without a leading zero", emptyPath(path))
		}
		return nil
	default:
		return fmt.Errorf("parse config: %s: unsupported type %s", emptyPath(path), n.Tag)
	}
}

func joinPath(parent, child string) string {
	if parent == "" {
		return child
	}
	return parent + "." + child
}

func emptyPath(path string) string {
	if path == "" {
		return "document"
	}
	return path
}

func normalize(cfg *Config) error {
	cfg.NATS.User = strings.TrimSpace(cfg.NATS.User)
	cfg.NATS.CredsFile = strings.TrimSpace(cfg.NATS.CredsFile)
	cfg.NATS.TLS.CAFile = strings.TrimSpace(cfg.NATS.TLS.CAFile)
	cfg.NATS.TLS.CertFile = strings.TrimSpace(cfg.NATS.TLS.CertFile)
	cfg.NATS.TLS.KeyFile = strings.TrimSpace(cfg.NATS.TLS.KeyFile)
	cfg.Agent.ID = strings.TrimSpace(cfg.Agent.ID)
	cfg.Agent.LivenessFile = strings.TrimSpace(cfg.Agent.LivenessFile)
	cfg.HTTP.CAPath = strings.TrimSpace(cfg.HTTP.CAPath)
	cfg.HTTP.IPPreference = strings.TrimSpace(cfg.HTTP.IPPreference)
	cfg.Metrics.Listen = strings.TrimSpace(cfg.Metrics.Listen)
	for i, s := range cfg.NATS.Servers {
		cfg.NATS.Servers[i] = strings.TrimSpace(s)
	}
	return normalizeHosts(cfg)
}

func normalizeHosts(cfg *Config) error {
	if len(cfg.HTTP.IPPreferenceHosts) == 0 {
		if cfg.HTTP.IPPreferenceHosts == nil {
			cfg.HTTP.IPPreferenceHosts = map[string]string{}
		}
		return nil
	}
	keys := make([]string, 0, len(cfg.HTTP.IPPreferenceHosts))
	for k := range cfg.HTTP.IPPreferenceHosts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	trimmed := make(map[string]string, len(keys))
	for _, k := range keys {
		nk := strings.TrimSpace(k)
		nv := strings.TrimSpace(cfg.HTTP.IPPreferenceHosts[k])
		if nk == "" {
			return &FieldError{Field: "http.ip_preference_hosts", Text: "host must not be empty"}
		}
		if len(nk) > 255 {
			return &FieldError{Field: "http.ip_preference_hosts", Text: "host is too long"}
		}
		if _, ok := trimmed[nk]; ok {
			return &FieldError{Field: "http.ip_preference_hosts", Text: "duplicate host " + strconv.Quote(nk)}
		}
		trimmed[nk] = nv
	}
	cfg.HTTP.IPPreferenceHosts = trimmed
	return nil
}
