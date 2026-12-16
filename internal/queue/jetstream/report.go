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

package jetstream

import (
	"fmt"
	"strings"
)

// Status is what Init did with one stream, consumer, or bucket.
type Status string

const (
	// StatusCreated means the object was absent and Init created it.
	StatusCreated Status = "created"
	// StatusUnchanged means the object already matched the config.
	StatusUnchanged Status = "unchanged"
	// StatusDiffers means the object exists and does not match. Init
	// left it in place because Apply was not set.
	StatusDiffers Status = "differs"
	// StatusUpdated means Apply replaced the object's settings.
	StatusUpdated Status = "updated"
)

// Diff is one field whose stored value is not the value Init wants.
// Have is the value on the server. Want is the value a successful
// apply leaves behind.
type Diff struct {
	Field string
	Have  string
	Want  string
}

// Action is the outcome for one object.
type Action struct {
	Kind   string
	Name   string
	Status Status
	Diffs  []Diff
}

// Report is the outcome of one Init call, in object order.
type Report struct {
	Actions []Action
}

// NeedsApply reports whether any existing object differed and was
// left unchanged.
func (r Report) NeedsApply() bool {
	for _, action := range r.Actions {
		if action.Status == StatusDiffers {
			return true
		}
	}
	return false
}

// String renders one line per object. Diffs are indented under the
// object. A report that still needs --apply ends with that instruction.
func (r Report) String() string {
	var b strings.Builder
	for _, action := range r.Actions {
		fmt.Fprintf(&b, "%s %s %s\n", action.Status, action.Kind, action.Name)
		for _, d := range action.Diffs {
			fmt.Fprintf(&b, "  %s: %s -> %s\n", d.Field, d.Have, d.Want)
		}
	}
	if r.NeedsApply() {
		b.WriteString("pass --apply to update\n")
	}
	return b.String()
}
