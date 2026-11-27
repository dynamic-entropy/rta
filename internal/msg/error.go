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

import "fmt"

// Version is the only schema version these types encode and accept.
const Version = 1

// ValidationError is a message field the schema or the semantic rules reject.
type ValidationError struct {
	Field  string
	Reason string
}

// Error returns the field path and the reason.
func (e *ValidationError) Error() string {
	if e == nil {
		return "msg: nil validation error"
	}
	if e.Field == "" {
		return e.Reason
	}
	return e.Field + ": " + e.Reason
}

func fieldErr(field, reason string) error {
	return &ValidationError{Field: field, Reason: reason}
}

func wrapDecode(err error) error {
	return fmt.Errorf("msg: decode: %w", err)
}

func wrapDecodeField(field string, err error) error {
	return fmt.Errorf("msg: decode: %s: %w", field, err)
}
