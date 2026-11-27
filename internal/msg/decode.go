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
	"math/big"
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

// prepareWire rewrites integer-valued JSON numbers (1.0, 3e0, 1e2) to
// canonical integers so Go accepts what JSON Schema accepts. The raw
// metadata value is copied unchanged.
func prepareWire(data []byte) []byte {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return data
	}
	folded := foldValue(json.RawMessage(trimmed))
	if len(folded) == 0 {
		return data
	}
	return folded
}

func foldValue(raw json.RawMessage) json.RawMessage {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return raw
	}
	switch raw[0] {
	case '{':
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return raw
		}
		out := make(map[string]json.RawMessage, len(obj))
		for key, val := range obj {
			if key == "metadata" {
				out[key] = val
				continue
			}
			out[key] = foldValue(val)
		}
		encoded, err := marshalValue(out)
		if err != nil {
			return raw
		}
		return encoded
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return raw
		}
		for i := range items {
			items[i] = foldValue(items[i])
		}
		encoded, err := marshalValue(items)
		if err != nil {
			return raw
		}
		return encoded
	default:
		if raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9') {
			return foldNumber(raw)
		}
		return raw
	}
}

// foldNumber rewrites a JSON number that is an integer to its decimal form.
// 3.5 and non-integers are left unchanged so the struct decoder rejects them.
func foldNumber(raw json.RawMessage) json.RawMessage {
	f, _, err := big.ParseFloat(string(raw), 10, 256, big.ToNearestEven)
	if err != nil || !f.IsInt() {
		return raw
	}
	i, acc := f.Int(nil)
	if acc != big.Exact || !i.IsInt64() {
		return raw
	}
	return json.RawMessage(i.String())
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
