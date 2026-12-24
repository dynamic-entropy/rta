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
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"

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
	// Duration and type errors are collected here, before Decode. A
	// failing Unmarshaler aborts yaml.v3's error list, so a bad
	// duration would otherwise hide every other problem in the file.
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
	if path != "" {
		kind, ok := lookupKind(path)
		if !ok {
			return &FieldError{Field: path, Text: "unknown field"}
		}
		switch n.Kind {
		case yaml.ScalarNode:
			return checkTypedScalar(n, path, kind)
		case yaml.SequenceNode:
			if kind != kindStringSlice && kind != kindDurationSlice {
				return &FieldError{Field: path, Text: "must not be a list"}
			}
		case yaml.MappingNode:
			if kind != kindStruct && kind != kindStringMap && kind != kindStructMap {
				return &FieldError{Field: path, Text: "must not be a mapping"}
			}
		default:
			return fmt.Errorf("parse config: %s: unsupported value", path)
		}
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
	default:
		return nil
	}
}

func checkMapping(n *yaml.Node, path string, depth int) error {
	if len(n.Content)%2 != 0 {
		return fmt.Errorf("parse config: %s: malformed mapping", emptyPath(path))
	}
	if kind, ok := lookupKind(path); ok && kind == kindStringMap {
		return checkStringMap(n, path)
	}
	if kind, ok := lookupKind(path); ok && kind == kindStructMap {
		return checkStructMap(n, path)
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
		if _, known := lookupKind(child); !known {
			errs = add(errs, &FieldError{Field: child, Text: "unknown field"})
			continue
		}
		errs = add(errs, checkNode(v, child, depth+1))
	}
	return errors.Join(errs...)
}

func checkStructMap(n *yaml.Node, path string) error {
	seen := make(map[string]int, len(n.Content)/2)
	var errs []error
	for i := 0; i < len(n.Content); i += 2 {
		name, ok := mappingKey(n.Content[i])
		if !ok {
			errs = add(errs, fmt.Errorf("parse config: %s: mapping keys must be strings", emptyPath(path)))
			continue
		}
		child := joinPath(path, name)
		if line, exists := seen[name]; exists {
			errs = add(errs, fmt.Errorf("parse config: %s: duplicate key (first at line %d)", child, line))
			continue
		}
		seen[name] = n.Content[i].Line
		v := n.Content[i+1]
		if v.Kind != yaml.MappingNode {
			errs = add(errs, &FieldError{Field: child, Text: "must be a mapping"})
			continue
		}
		errs = add(errs, checkSiteLimit(v, child))
	}
	return errors.Join(errs...)
}

func checkSiteLimit(n *yaml.Node, path string) error {
	if len(n.Content)%2 != 0 {
		return fmt.Errorf("parse config: %s: malformed mapping", emptyPath(path))
	}
	seen := make(map[string]int, len(n.Content)/2)
	var errs []error
	for i := 0; i < len(n.Content); i += 2 {
		name, ok := mappingKey(n.Content[i])
		if !ok {
			errs = add(errs, fmt.Errorf("parse config: %s: mapping keys must be strings", emptyPath(path)))
			continue
		}
		child := joinPath(path, name)
		if line, exists := seen[name]; exists {
			errs = add(errs, fmt.Errorf("parse config: %s: duplicate key (first at line %d)", child, line))
			continue
		}
		seen[name] = n.Content[i].Line
		switch name {
		case "max_in_bps", "max_out_bps", "max_total_bps":
			v := n.Content[i+1]
			if v.Kind != yaml.ScalarNode {
				errs = add(errs, &FieldError{Field: child, Text: "must be an integer"})
				continue
			}
			errs = add(errs, checkIntScalar(v, child))
		default:
			errs = add(errs, &FieldError{Field: child, Text: "unknown field"})
		}
	}
	return errors.Join(errs...)
}

func checkStringMap(n *yaml.Node, path string) error {
	seen := make(map[string]int, len(n.Content)/2)
	var errs []error
	for i := 0; i < len(n.Content); i += 2 {
		name, ok := mappingKey(n.Content[i])
		if !ok {
			errs = add(errs, fmt.Errorf("parse config: %s: mapping keys must be strings", emptyPath(path)))
			continue
		}
		child := joinPath(path, name)
		if line, exists := seen[name]; exists {
			errs = add(errs, fmt.Errorf("parse config: %s: duplicate key (first at line %d)", child, line))
			continue
		}
		seen[name] = n.Content[i].Line
		v := n.Content[i+1]
		if v.Kind != yaml.ScalarNode {
			errs = add(errs, &FieldError{Field: child, Text: "must be a string"})
			continue
		}
		errs = add(errs, checkTypedScalar(v, child, kindString))
	}
	return errors.Join(errs...)
}

func checkTypedScalar(n *yaml.Node, path string, kind fieldKind) error {
	switch kind {
	case kindDuration:
		if _, err := durationFromNode(n); err != nil {
			return &FieldError{Field: path, Text: err.Error()}
		}
		return nil
	case kindInt, kindInt64:
		return checkIntScalar(n, path)
	case kindBool:
		return checkBoolScalar(n, path)
	case kindString:
		return checkStringScalar(n, path)
	default:
		return &FieldError{Field: path, Text: "must not be a scalar"}
	}
}

func checkIntScalar(n *yaml.Node, path string) error {
	switch shortTag(n.Tag) {
	case "!!null":
		return &FieldError{Field: path, Text: "must not be null"}
	case "!!float":
		return &FieldError{Field: path, Text: "must not be a floating-point number"}
	case "!!int":
		if !decimalInt(n.Value) {
			return &FieldError{Field: path, Text: "integers must be decimal without a leading zero"}
		}
		return nil
	default:
		return &FieldError{Field: path, Text: "must be an integer"}
	}
}

func checkBoolScalar(n *yaml.Node, path string) error {
	if shortTag(n.Tag) == "!!null" {
		return &FieldError{Field: path, Text: "must not be null"}
	}
	switch n.Value {
	case "true", "false":
		return nil
	default:
		return &FieldError{Field: path, Text: "must be true or false"}
	}
}

func checkStringScalar(n *yaml.Node, path string) error {
	if shortTag(n.Tag) == "!!null" || isNullNode(n) {
		return &FieldError{Field: path, Text: "must not be null"}
	}
	// Keep the original text. An unquoted 0123 is an integer node whose
	// Value is still "0123"; decoding that into a string keeps it.
	return nil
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

type fieldKind int

const (
	kindStruct fieldKind = iota + 1
	kindString
	kindInt
	kindBool
	kindDuration
	kindStringSlice
	kindDurationSlice
	kindStringMap
	kindStructMap
	kindInt64
)

var (
	schemaOnce sync.Once
	schema     map[string]fieldKind
)

func fieldSchema() map[string]fieldKind {
	schemaOnce.Do(func() {
		schema = map[string]fieldKind{"": kindStruct}
		walkSchema(reflect.TypeFor[Config](), "", schema)
	})
	return schema
}

func walkSchema(t reflect.Type, prefix string, out map[string]fieldKind) {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	for f := range t.Fields() {
		tag, _, _ := strings.Cut(f.Tag.Get("yaml"), ",")
		if tag == "" || tag == "-" {
			continue
		}
		path := tag
		if prefix != "" {
			path = prefix + "." + tag
		}
		out[path] = kindOf(f.Type)
		if f.Type.Kind() == reflect.Struct && f.Type != reflect.TypeFor[Duration]() {
			walkSchema(f.Type, path, out)
		}
	}
}

func kindOf(t reflect.Type) fieldKind {
	if t == reflect.TypeFor[Duration]() {
		return kindDuration
	}
	switch t.Kind() {
	case reflect.String:
		return kindString
	case reflect.Bool:
		return kindBool
	case reflect.Int:
		return kindInt
	case reflect.Int64:
		return kindInt64
	case reflect.Struct:
		return kindStruct
	case reflect.Slice:
		if t.Elem() == reflect.TypeFor[Duration]() {
			return kindDurationSlice
		}
		return kindStringSlice
	case reflect.Map:
		if t.Elem().Kind() == reflect.Struct {
			return kindStructMap
		}
		return kindStringMap
	default:
		return kindString
	}
}

func lookupKind(path string) (fieldKind, bool) {
	if k, ok := fieldSchema()[path]; ok {
		return k, true
	}
	if i := strings.LastIndex(path, "["); i >= 0 && strings.HasSuffix(path, "]") {
		switch parent, ok := fieldSchema()[path[:i]]; {
		case ok && parent == kindDurationSlice:
			return kindDuration, true
		case ok && parent == kindStringSlice:
			return kindString, true
		}
	}
	return 0, false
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
		s = strings.TrimSpace(s)
		if canon, err := canonicalServer(s); err == nil {
			cfg.NATS.Servers[i] = canon
		} else {
			cfg.NATS.Servers[i] = s
		}
	}
	if err := normalizeHosts(cfg); err != nil {
		return err
	}
	return normalizeSites(cfg)
}

func normalizeSites(cfg *Config) error {
	if len(cfg.Limits.Sites) == 0 {
		if cfg.Limits.Sites == nil {
			cfg.Limits.Sites = map[string]SiteLimit{}
		}
		return nil
	}
	keys := make([]string, 0, len(cfg.Limits.Sites))
	for k := range cfg.Limits.Sites {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	trimmed := make(map[string]SiteLimit, len(keys))
	for _, k := range keys {
		nk := strings.TrimSpace(k)
		if nk == "" {
			return &FieldError{Field: "limits.sites", Text: "RSE must not be empty"}
		}
		if _, ok := trimmed[nk]; ok {
			return &FieldError{Field: "limits.sites", Text: "duplicate RSE " + strconv.Quote(nk)}
		}
		trimmed[nk] = cfg.Limits.Sites[k]
	}
	cfg.Limits.Sites = trimmed
	return nil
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
