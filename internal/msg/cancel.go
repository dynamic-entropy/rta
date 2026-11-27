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
	"encoding/json"
	"time"
)

// Cancel is the tombstone Rucio writes when a request should stop.
type Cancel struct {
	Version    int       `json:"v"`
	TransferID string    `json:"transfer_id"`
	RequestID  string    `json:"request_id"`
	Reason     string    `json:"reason"`
	IssuedAt   time.Time `json:"issued_at"`
}

// cancelWire is Cancel without the JSON methods, so encoding does not recurse.
type cancelWire Cancel

var cancelKeys = []string{"v", "transfer_id", "request_id", "reason", "issued_at"}

// ParseCancel decodes a Cancel. Unknown fields are ignored.
func ParseCancel(data []byte) (*Cancel, error) {
	data = foldIntegerFractions(data)
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	if err := requireKeys(obj, "", cancelKeys...); err != nil {
		return nil, err
	}
	var wire cancelWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, wrapDecode(err)
	}
	cancel := Cancel(wire)
	if err := cancel.Validate(); err != nil {
		return nil, err
	}
	return &cancel, nil
}

// NewCancel returns a validated copy of c. A zero version becomes 1.
func NewCancel(c *Cancel) (*Cancel, error) {
	if c == nil {
		return nil, fieldErr("cancel", "required")
	}
	cp := *c
	if cp.Version == 0 {
		cp.Version = Version
	}
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	return &cp, nil
}

// Validate checks a cancel message.
func (c *Cancel) Validate() error {
	if c == nil {
		return fieldErr("cancel", "required")
	}
	if err := versionOK(c.Version); err != nil {
		return err
	}
	if err := validateNATSToken("transfer_id", c.TransferID); err != nil {
		return err
	}
	if err := validateHexID("request_id", c.RequestID); err != nil {
		return err
	}
	if err := validatePhrase("reason", c.Reason); err != nil {
		return err
	}
	if c.IssuedAt.IsZero() {
		return fieldErr("issued_at", "required")
	}
	return nil
}

// UnmarshalJSON decodes and validates a Cancel.
func (c *Cancel) UnmarshalJSON(data []byte) error {
	if c == nil {
		return fieldErr("cancel", "required")
	}
	parsed, err := ParseCancel(data)
	if err != nil {
		return err
	}
	*c = *parsed
	return nil
}

// MarshalJSON validates c and encodes it.
func (c *Cancel) MarshalJSON() ([]byte, error) {
	if c == nil {
		return nil, fieldErr("cancel", "required")
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return marshalValue(cancelWire(*c))
}
