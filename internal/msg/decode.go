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

package msg

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
)

func jsonObject(data []byte) (map[string]json.RawMessage, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, errors.New("msg: decode: empty input")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, wrapDecode(err)
	}
	// null decodes to a nil map without an error.
	if obj == nil {
		return nil, errors.New("msg: decode: json object required")
	}
	return obj, nil
}

func isNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func requireKeys(obj map[string]json.RawMessage, prefix string, keys ...string) error {
	for _, key := range keys {
		path := key
		if prefix != "" {
			path = prefix + "." + key
		}
		raw, ok := obj[key]
		if !ok || isNull(raw) {
			return fieldErr(path, "required")
		}
	}
	return nil
}

func childObject(obj map[string]json.RawMessage, path, key string) (map[string]json.RawMessage, error) {
	raw, ok := obj[key]
	if !ok || isNull(raw) {
		return nil, fieldErr(path, "required")
	}
	var child map[string]json.RawMessage
	if err := json.Unmarshal(raw, &child); err != nil {
		return nil, wrapDecodeField(path, err)
	}
	if child == nil {
		return nil, fieldErr(path, "required")
	}
	return child, nil
}

func childArray(obj map[string]json.RawMessage, path, key string) ([]map[string]json.RawMessage, error) {
	raw, ok := obj[key]
	if !ok || isNull(raw) {
		return nil, fieldErr(path, "required")
	}
	var elems []json.RawMessage
	if err := json.Unmarshal(raw, &elems); err != nil {
		return nil, wrapDecodeField(path, err)
	}
	out := make([]map[string]json.RawMessage, len(elems))
	for i, el := range elems {
		item := path + "[" + strconv.Itoa(i) + "]"
		if isNull(el) {
			return nil, fieldErr(item, "required")
		}
		var child map[string]json.RawMessage
		if err := json.Unmarshal(el, &child); err != nil {
			return nil, wrapDecodeField(item, err)
		}
		if child == nil {
			return nil, fieldErr(item, "required")
		}
		out[i] = child
	}
	return out, nil
}

func hasKey(obj map[string]json.RawMessage, key string) bool {
	_, ok := obj[key]
	return ok
}

// foldIntegerFractions rewrites JSON numbers whose fraction is all zeros
// (1.0, 3.0) to integers. JSON Schema treats those as integers. A fraction
// that is not all zeros, and exponents, are left for the decoder to reject.
func foldIntegerFractions(data []byte) []byte {
	var b bytes.Buffer
	b.Grow(len(data))
	inString := false
	escaped := false
	for i := 0; i < len(data); {
		c := data[i]
		if inString {
			b.WriteByte(c)
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			i++
			continue
		}
		if c == '"' {
			inString = true
			b.WriteByte(c)
			i++
			continue
		}
		if c == '-' || (c >= '0' && c <= '9') {
			start := i
			if data[i] == '-' {
				i++
			}
			intStart := i
			for i < len(data) && data[i] >= '0' && data[i] <= '9' {
				i++
			}
			if i == intStart {
				b.WriteByte(data[start])
				continue
			}
			if i < len(data) && data[i] == '.' {
				frac := i + 1
				zeros := frac < len(data)
				for frac < len(data) && data[frac] >= '0' && data[frac] <= '9' {
					if data[frac] != '0' {
						zeros = false
					}
					frac++
				}
				if zeros && frac > i+1 && (frac >= len(data) || (data[frac] != 'e' && data[frac] != 'E')) {
					b.Write(data[start:i])
					i = frac
					continue
				}
			}
			b.Write(data[start:i])
			continue
		}
		b.WriteByte(c)
		i++
	}
	return b.Bytes()
}

// marshalValue encodes v without HTML escaping. encoding/json.Marshal
// re-escapes the bytes returned by MarshalJSON, so publishers use Marshal
// or MarshalJSON directly when metadata must be echoed verbatim.
func marshalValue(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// Marshal encodes a message without HTML escaping.
// A nil message returns an error.
func Marshal(v any) ([]byte, error) {
	switch m := v.(type) {
	case *TransferJob:
		return m.MarshalJSON()
	case *TransferResult:
		return m.MarshalJSON()
	case *Cancel:
		return m.MarshalJSON()
	case *TokenRequest:
		return m.MarshalJSON()
	case *TokenReply:
		return m.MarshalJSON()
	default:
		return nil, fieldErr("message", "unsupported type")
	}
}
