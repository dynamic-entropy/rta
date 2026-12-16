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

// Package lanes assigns free transfer slots across the high, normal,
// and low lanes.
//
// The share is weighted fair and work-conserving. Default weights are
// 60/30/10. A lane with nothing waiting donates its share to the lanes
// that have work. The lane served next is the one with the lowest
// active/share ratio. Low is also guaranteed floor(FloorPercent/100 *
// capacity) slots whenever it has work, which is floor(0.10 * capacity)
// at the default, so a saturated high or normal lane cannot starve it.
// Pick and Grant do not allocate.
package lanes
