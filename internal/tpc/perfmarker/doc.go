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

// Package perfmarker parses the performance-marker stream on a WLCG
// HTTP third-party copy 202 response.
//
// The active server writes Perf Marker blocks, then one terminal line:
// success:, failure:, aborted:, or the legacy DPM forms Success and
// Failed:. Parse reads that body from an io.Reader without buffering
// the whole stream. Unknown keys are ignored. A stream that ends
// without a terminal line is an error.
package perfmarker
