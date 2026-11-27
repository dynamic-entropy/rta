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

// Package msg holds the v1 messages rta exchanges with Rucio: jobs,
// results, cancels, and token requests and replies.
//
// The JSON Schemas in schema/v1 are the wire contract. Unknown properties
// are allowed so an older reader accepts a newer field. Parse ignores
// unknown fields and requires v to be 1. Constructors fill the documented
// zero-value defaults and then validate. Marshal and MarshalJSON validate
// and do not HTML-escape, so metadata is echoed verbatim. encoding/json.Marshal
// re-escapes that output; publishers should use Marshal.
package msg
