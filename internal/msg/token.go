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

import "encoding/json"

// Role is which end of the hop a token refresh is for.
type Role string

const (
	// RoleSource asks for a token the source storage will accept.
	RoleSource Role = "source"
	// RoleDestination asks for a token the destination storage will accept.
	RoleDestination Role = "destination"
)

// MaxTokenExp is the largest token expiry accepted as unix seconds.
// A millisecond timestamp (about 1e12) is above this and is rejected.
const MaxTokenExp int64 = 9_999_999_999

func (r Role) validate() error {
	switch r {
	case RoleSource, RoleDestination:
		return nil
	default:
		return fieldErr("role", "must be source or destination")
	}
}

// TokenRequest asks Rucio to mint a fresh bearer token for one RSE.
// The responder recomputes audience and scope; the request only names the job and the RSE.
type TokenRequest struct {
	Version         int    `json:"v"`
	TransferID      string `json:"transfer_id"`
	RequestID       string `json:"request_id"`
	RSEID           string `json:"rse_id"`
	Role            Role   `json:"role"`
	MinValidSeconds int64  `json:"min_valid_s"`
}

// tokenRequestWire is TokenRequest without the JSON methods, so encoding does not recurse.
type tokenRequestWire TokenRequest

var tokenRequestKeys = []string{
	"v", "transfer_id", "request_id", "rse_id", "role", "min_valid_s",
}

// ParseTokenRequest decodes a TokenRequest. Unknown fields are ignored.
func ParseTokenRequest(data []byte) (*TokenRequest, error) {
	data = prepareWire(data)
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	if err := requireKeys(obj, "", tokenRequestKeys...); err != nil {
		return nil, err
	}
	if hasKey(obj, "audience") {
		return nil, fieldErr("audience", "must not be set; the responder recomputes it")
	}
	if hasKey(obj, "scope") {
		return nil, fieldErr("scope", "must not be set; the responder recomputes it")
	}
	var wire tokenRequestWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, wrapDecode(err)
	}
	req := TokenRequest(wire)
	if err := req.Validate(); err != nil {
		return nil, err
	}
	return &req, nil
}

// NewTokenRequest returns a validated copy of r. A zero version becomes 1.
func NewTokenRequest(r *TokenRequest) (*TokenRequest, error) {
	if r == nil {
		return nil, fieldErr("token_request", "required")
	}
	cp := *r
	if cp.Version == 0 {
		cp.Version = Version
	}
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	return &cp, nil
}

// Validate checks a token request.
func (r *TokenRequest) Validate() error {
	if r == nil {
		return fieldErr("token_request", "required")
	}
	if err := versionOK(r.Version); err != nil {
		return err
	}
	if err := validateNATSToken("transfer_id", r.TransferID); err != nil {
		return err
	}
	if err := validateHexID("request_id", r.RequestID); err != nil {
		return err
	}
	if err := validateHexID("rse_id", r.RSEID); err != nil {
		return err
	}
	if err := r.Role.validate(); err != nil {
		return err
	}
	if r.MinValidSeconds < 1 {
		return fieldErr("min_valid_s", "must be at least 1")
	}
	return nil
}

// UnmarshalJSON decodes and validates a TokenRequest.
func (r *TokenRequest) UnmarshalJSON(data []byte) error {
	if r == nil {
		return fieldErr("token_request", "required")
	}
	parsed, err := ParseTokenRequest(data)
	if err != nil {
		return err
	}
	*r = *parsed
	return nil
}

// MarshalJSON validates r and encodes it.
func (r *TokenRequest) MarshalJSON() ([]byte, error) {
	if r == nil {
		return nil, fieldErr("token_request", "required")
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return marshalValue(tokenRequestWire(*r))
}

// CodeRequestNotActive means the Rucio request is missing or no longer SUBMITTED.
const CodeRequestNotActive = "REQUEST_NOT_ACTIVE"

// TokenError is the failure form of a token reply.
type TokenError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *TokenError) validate() error {
	if e == nil {
		return fieldErr("error", "required")
	}
	if !isCode(e.Code) {
		return fieldErr("error.code", "must match [A-Z][A-Z0-9_]*")
	}
	return validatePhrase("error.message", e.Message)
}

// TokenReply is the inbox response to a TokenRequest.
// A success sets Token and Exp. A failure sets Error. The two forms are mutually exclusive.
// Token must not be logged.
type TokenReply struct {
	Version int         `json:"v"`
	Token   secret      `json:"token,omitempty"`
	Exp     int64       `json:"exp,omitempty"`
	Error   *TokenError `json:"error,omitempty"`
}

// tokenReplyWire is TokenReply without the JSON methods, so encoding does not recurse.
type tokenReplyWire TokenReply

// ParseTokenReply decodes a TokenReply. Unknown fields are ignored.
func ParseTokenReply(data []byte) (*TokenReply, error) {
	data = prepareWire(data)
	obj, err := jsonObject(data)
	if err != nil {
		return nil, err
	}
	if err := requireKeys(obj, "", "v"); err != nil {
		return nil, err
	}
	tokenKey := hasKey(obj, "token")
	expKey := hasKey(obj, "exp")
	errKey := hasKey(obj, "error")
	switch {
	case errKey && (tokenKey || expKey):
		return nil, fieldErr("error", "must not be set together with token")
	case errKey:
		if isNull(obj["error"]) {
			return nil, fieldErr("error", "required")
		}
		if err := requirePresentObject(obj, "error", "code", "message"); err != nil {
			return nil, err
		}
	case tokenKey && expKey:
		if isNull(obj["token"]) {
			return nil, fieldErr("token", "required")
		}
		if isNull(obj["exp"]) {
			return nil, fieldErr("exp", "required")
		}
	case tokenKey:
		return nil, fieldErr("exp", "required")
	default:
		return nil, fieldErr("token", "required")
	}
	var wire tokenReplyWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, wrapDecode(err)
	}
	reply := TokenReply(wire)
	if err := reply.Validate(); err != nil {
		return nil, err
	}
	return &reply, nil
}

// NewTokenReply returns a successful token reply.
func NewTokenReply(token string, exp int64) (*TokenReply, error) {
	reply := &TokenReply{Version: Version, Token: secret(token), Exp: exp}
	if err := reply.Validate(); err != nil {
		return nil, err
	}
	return reply, nil
}

// NewTokenReplyError returns a failed token reply.
func NewTokenReplyError(code, message string) (*TokenReply, error) {
	reply := &TokenReply{
		Version: Version,
		Error:   &TokenError{Code: code, Message: message},
	}
	if err := reply.Validate(); err != nil {
		return nil, err
	}
	return reply, nil
}

// Validate checks that a reply is exactly one of the two wire forms.
func (r *TokenReply) Validate() error {
	if r == nil {
		return fieldErr("token_reply", "required")
	}
	if err := versionOK(r.Version); err != nil {
		return err
	}
	switch {
	case r.Error != nil && (r.Token != "" || r.Exp != 0):
		return fieldErr("error", "must not be set together with token")
	case r.Error != nil:
		return r.Error.validate()
	case r.Token == "" && r.Exp == 0:
		return fieldErr("token", "required")
	default:
		if err := validateID("token", string(r.Token)); err != nil {
			return err
		}
		if r.Exp < 1 || r.Exp > MaxTokenExp {
			return fieldErr("exp", "must be unix seconds, not milliseconds")
		}
		return nil
	}
}

// UnmarshalJSON decodes and validates a TokenReply.
func (r *TokenReply) UnmarshalJSON(data []byte) error {
	if r == nil {
		return fieldErr("token_reply", "required")
	}
	parsed, err := ParseTokenReply(data)
	if err != nil {
		return err
	}
	*r = *parsed
	return nil
}

// MarshalJSON validates r and encodes it.
func (r *TokenReply) MarshalJSON() ([]byte, error) {
	if r == nil {
		return nil, fieldErr("token_reply", "required")
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	wire := tokenReplyWire(*r)
	if loggingFromSlog() {
		wire.Token = "redacted"
	}
	return marshalValue(wire)
}
