// Package jsonrpc2 implements the JSON-RPC 2.0 protocol.
//
// Spec: https://www.jsonrpc.org/specification
package jsonrpc2

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// Version is the required value of the "jsonrpc" field.
const Version = "2.0"

// ID represents a JSON-RPC 2.0 request/response id.
//
// The spec allows id to be a string, number, or null, and distinguishes
// "id field absent" (a Notification) from "id: null" (a request with null id).
// A plain Go type cannot express this — we keep the raw bytes and a presence flag.
type ID struct {
	raw     json.RawMessage
	present bool
}

// StringID returns an ID with a string value.
func StringID(s string) ID {
	b, _ := json.Marshal(s)
	return ID{raw: b, present: true}
}

// NumberID returns an ID with a number value.
func NumberID(n int64) ID {
	b, _ := json.Marshal(n)
	return ID{raw: b, present: true}
}

// NullID returns an ID whose value is explicitly null (present but null).
// This is NOT a Notification — a Notification is IDs absent field entirely.
func NullID() ID {
	return ID{raw: json.RawMessage("null"), present: true}
}

// IsNotification reports whether the id field was absent (making the request a Notification).
func (id ID) IsNotification() bool { return !id.present }

// IsNull reports whether the id field is present and equal to JSON null.
func (id ID) IsNull() bool {
	return id.present && bytes.Equal(bytes.TrimSpace(id.raw), []byte("null"))
}

// Raw returns the raw JSON bytes of the id (nil if absent).
func (id ID) Raw() json.RawMessage {
	if !id.present {
		return nil
	}
	return id.raw
}

// String returns a stable string form for map keys / debug output.
// Notifications return "" and are not intended to be used as map keys.
func (id ID) String() string {
	if !id.present {
		return ""
	}
	return string(bytes.TrimSpace(id.raw))
}

// UnmarshalJSON records the raw bytes and marks the id as present.
// It also validates that the value is string, number, or null (per spec §4).
// Fractional numbers are permitted by the spec but discouraged.
func (id *ID) UnmarshalJSON(b []byte) error {
	id.present = true
	id.raw = append(id.raw[:0], b...)
	trimmed := bytes.TrimSpace(b)
	if len(trimmed) == 0 {
		return errors.New("jsonrpc2: empty id")
	}
	switch trimmed[0] {
	case '"', 'n':
		// string or null
		return nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return nil
	default:
		return fmt.Errorf("jsonrpc2: id must be string, number, or null, got %s", string(trimmed))
	}
}

// MarshalJSON emits the raw id bytes, or null if absent (callers that must
// omit the field entirely handle that at a higher level).
func (id ID) MarshalJSON() ([]byte, error) {
	if !id.present {
		return []byte("null"), nil
	}
	return id.raw, nil
}

// Request is a decoded JSON-RPC 2.0 request.
//
// Params is kept as RawMessage so it can be decoded against the target
// method's argument type later (positional array or named object).
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
	ID      ID              `json:"-"` // handled manually to preserve presence
}

// UnmarshalJSON decodes a request, treating a missing "id" as a Notification.
//
// We decode via a map so we can distinguish "id absent" from "id: null" —
// json.Unmarshal into *json.RawMessage collapses "null" and "absent" into the
// same nil-pointer state, which we need to keep separate.
func (r *Request) UnmarshalJSON(b []byte) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	if v, ok := m["jsonrpc"]; ok {
		if err := json.Unmarshal(v, &r.JSONRPC); err != nil {
			return err
		}
	}
	if v, ok := m["method"]; ok {
		if err := json.Unmarshal(v, &r.Method); err != nil {
			return err
		}
	}
	if v, ok := m["params"]; ok {
		r.Params = v
	}
	if v, ok := m["id"]; ok {
		if err := r.ID.UnmarshalJSON(v); err != nil {
			return err
		}
	}
	return nil
}

// MarshalJSON emits a request, omitting the id field entirely for Notifications.
func (r Request) MarshalJSON() ([]byte, error) {
	if r.ID.IsNotification() {
		return json.Marshal(struct {
			JSONRPC string          `json:"jsonrpc"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params,omitempty"`
		}{r.JSONRPC, r.Method, r.Params})
	}
	return json.Marshal(struct {
		JSONRPC string          `json:"jsonrpc"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params,omitempty"`
		ID      ID              `json:"id"`
	}{r.JSONRPC, r.Method, r.Params, r.ID})
}

// Validate checks that a decoded request conforms to the spec envelope.
// Returns an *Error suitable for sending back on the wire.
func (r *Request) Validate() *Error {
	if r.JSONRPC != Version {
		return NewError(CodeInvalidRequest, `"jsonrpc" must be "2.0"`, nil)
	}
	if r.Method == "" {
		return NewError(CodeInvalidRequest, `"method" must be a non-empty string`, nil)
	}
	if len(r.Params) > 0 {
		trimmed := bytes.TrimSpace(r.Params)
		if len(trimmed) > 0 && trimmed[0] != '[' && trimmed[0] != '{' {
			return NewError(CodeInvalidRequest, `"params" must be array or object`, nil)
		}
	}
	return nil
}

// Response is a JSON-RPC 2.0 response. Exactly one of Result or Error must be set.
//
// Success responses must serialize "result" even when its value is JSON null,
// so we cannot use omitempty. Error responses must NOT include "result".
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	Result  json.RawMessage `json:"-"`
	Error   *Error          `json:"-"`
	ID      ID              `json:"-"`
}

// NewResultResponse builds a successful response. result may be nil; if so,
// the wire form will contain "result": null.
func NewResultResponse(id ID, result json.RawMessage) *Response {
	if result == nil {
		result = json.RawMessage("null")
	}
	return &Response{JSONRPC: Version, Result: result, ID: id}
}

// NewErrorResponse builds an error response. The id may be Null when the
// server could not identify the offending request (e.g. parse errors).
func NewErrorResponse(id ID, err *Error) *Response {
	if !id.present {
		id = NullID()
	}
	return &Response{JSONRPC: Version, Error: err, ID: id}
}

// MarshalJSON emits either a success or error response with the correct
// fields present.
func (r Response) MarshalJSON() ([]byte, error) {
	if r.Error != nil {
		return json.Marshal(struct {
			JSONRPC string `json:"jsonrpc"`
			Error   *Error `json:"error"`
			ID      ID     `json:"id"`
		}{Version, r.Error, r.ID})
	}
	res := r.Result
	if res == nil {
		res = json.RawMessage("null")
	}
	return json.Marshal(struct {
		JSONRPC string          `json:"jsonrpc"`
		Result  json.RawMessage `json:"result"`
		ID      ID              `json:"id"`
	}{Version, res, r.ID})
}

// UnmarshalJSON decodes a response and enforces the result/error XOR invariant.
func (r *Response) UnmarshalJSON(b []byte) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	if v, ok := m["jsonrpc"]; ok {
		if err := json.Unmarshal(v, &r.JSONRPC); err != nil {
			return err
		}
	}
	hasResult := false
	if v, ok := m["result"]; ok {
		r.Result = v
		hasResult = true
	}
	if v, ok := m["error"]; ok {
		if err := json.Unmarshal(v, &r.Error); err != nil {
			return err
		}
	}
	if v, ok := m["id"]; ok {
		if err := r.ID.UnmarshalJSON(v); err != nil {
			return err
		}
	}
	if r.Error != nil && hasResult {
		return errors.New(`jsonrpc2: response must not contain both "result" and "error"`)
	}
	if r.Error == nil && !hasResult {
		return errors.New(`jsonrpc2: response must contain either "result" or "error"`)
	}
	return nil
}
