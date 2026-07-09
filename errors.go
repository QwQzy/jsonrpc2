package jsonrpc2

import (
	"encoding/json"
	"fmt"
)

// Standard JSON-RPC 2.0 error codes (spec §5.1).
const (
	CodeParseError     = -32700 // JSON parse error
	CodeInvalidRequest = -32600 // request object not conforming to the spec
	CodeMethodNotFound = -32601 // method does not exist / is not available
	CodeInvalidParams  = -32602 // invalid method parameter(s)
	CodeInternalError  = -32603 // internal JSON-RPC error (e.g. handler panic)

	// -32000 to -32099 are reserved for server-defined errors.
	CodeServerErrorMin = -32099
	CodeServerErrorMax = -32000
)

// Error is a JSON-RPC 2.0 error object.
type Error struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// NewError constructs an *Error. data may be nil; if non-nil, it will be JSON-encoded.
func NewError(code int, message string, data any) *Error {
	e := &Error{Code: code, Message: message}
	if data != nil {
		if raw, err := json.Marshal(data); err == nil {
			e.Data = raw
		}
	}
	return e
}

// Error implements the error interface.
func (e *Error) Error() string {
	if len(e.Data) > 0 {
		return fmt.Sprintf("jsonrpc2: %d %s (%s)", e.Code, e.Message, string(e.Data))
	}
	return fmt.Sprintf("jsonrpc2: %d %s", e.Code, e.Message)
}

// Predefined error constructors for the standard codes.

func ErrParse(data any) *Error {
	return NewError(CodeParseError, "Parse error", data)
}

func ErrInvalidRequest(data any) *Error {
	return NewError(CodeInvalidRequest, "Invalid Request", data)
}

func ErrMethodNotFound(method string) *Error {
	return NewError(CodeMethodNotFound, "Method not found", method)
}

func ErrInvalidParams(data any) *Error {
	return NewError(CodeInvalidParams, "Invalid params", data)
}

func ErrInternal(data any) *Error {
	return NewError(CodeInternalError, "Internal error", data)
}
