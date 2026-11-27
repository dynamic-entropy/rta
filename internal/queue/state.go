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

package queue

import (
	"errors"
	"strings"
	"time"
	"unicode"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// State is the rta_state value stored under a transfer id.
//
// The JSON names match the record Rucio and operators read back:
// agent_id, lane, state, attempt, and updated_at. The revision is the
// KV revision returned beside this value, not a field of it.
type State struct {
	AgentID   string    `json:"agent_id"`
	Lane      msg.Lane  `json:"lane"`
	State     string    `json:"state"`
	Attempt   int64     `json:"attempt"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Validate checks the fields the broker will store under transferID.
func (s State) Validate(transferID string) error {
	if err := plainKey("transfer_id", transferID); err != nil {
		return err
	}
	if err := plainKey("agent_id", s.AgentID); err != nil {
		return err
	}
	switch s.Lane {
	case msg.LaneHigh, msg.LaneNormal, msg.LaneLow:
	default:
		return errors.New("queue: lane must be high, normal, or low")
	}
	if s.State == "" || strings.TrimSpace(s.State) != s.State {
		return errors.New("queue: state is empty")
	}
	if strings.IndexFunc(s.State, isControl) >= 0 {
		return errors.New("queue: state contains a control character")
	}
	if s.Attempt < 0 {
		return errors.New("queue: attempt must not be negative")
	}
	if s.UpdatedAt.IsZero() {
		return errors.New("queue: updated_at is required")
	}
	return nil
}

func plainKey(field, value string) error {
	if value == "" || strings.ContainsFunc(value, unicode.IsSpace) || strings.IndexFunc(value, isControl) >= 0 {
		return errors.New("queue: " + field + " is empty or has whitespace")
	}
	return nil
}

func isControl(r rune) bool {
	return r < 0x20 || r == 0x7f
}
