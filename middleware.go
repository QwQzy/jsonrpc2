package jsonrpc2

import (
	"context"
	"fmt"
	"io"
	"time"
)

// Handler is the terminal function inside a middleware chain: it takes a
// decoded Request and returns a Response (or an error, which is translated
// to a JSON-RPC error response by the caller).
//
// A Notification produces a nil Response and a nil error on success; the
// middleware chain still runs so cross-cutting concerns (logging, metrics)
// see notifications too.
type Handler func(ctx context.Context, req *Request) (*Response, error)

// Middleware wraps a Handler with additional behavior. Middlewares registered
// first run outermost — the same convention used by Express, Gin, and Chi.
//
// A middleware can:
//   - Run code before / after the wrapped handler
//   - Short-circuit by returning without calling next(ctx, req)
//   - Modify the request (e.g. inject headers into params) or the response
//   - Recover from panics in downstream code
type Middleware func(next Handler) Handler

// chain composes middlewares around a terminal Handler. The first middleware
// in mws becomes the outermost layer.
func chain(mws []Middleware, terminal Handler) Handler {
	h := terminal
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

// Recover returns a middleware that catches panics from downstream handlers
// or middlewares and converts them to a JSON-RPC -32603 Internal error.
//
// Server dispatch already recovers panics inside the user-registered method
// itself (see registry.go). This middleware protects the ADDITIONAL surface
// area introduced by middlewares — a panic in a Logger or Auth middleware
// would otherwise take down the whole connection.
func Recover() Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (resp *Response, err error) {
			defer func() {
				if p := recover(); p != nil {
					if req.ID.IsNotification() {
						resp, err = nil, nil
						return
					}
					resp = NewErrorResponse(req.ID, ErrInternal(fmt.Sprintf("middleware panic: %v", p)))
					err = nil
				}
			}()
			return next(ctx, req)
		}
	}
}

// Logger returns a middleware that writes one line per handled request:
//
//	<method> <duration> [notification | id=<id>] [err=<error>]
//
// It is intentionally minimal — production users should compose their own
// middleware around slog / zap / whatever. The zero value io.Discard is
// accepted (silences the middleware without removing it from the chain).
func Logger(w io.Writer) Middleware {
	if w == nil {
		w = io.Discard
	}
	return func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (*Response, error) {
			start := time.Now()
			resp, err := next(ctx, req)
			d := time.Since(start)
			suffix := ""
			if req.ID.IsNotification() {
				suffix = " notification"
			} else {
				suffix = " id=" + req.ID.String()
			}
			if err != nil {
				fmt.Fprintf(w, "%s %s%s err=%v\n", req.Method, d, suffix, err)
			} else if resp != nil && resp.Error != nil {
				fmt.Fprintf(w, "%s %s%s err=%d %s\n", req.Method, d, suffix, resp.Error.Code, resp.Error.Message)
			} else {
				fmt.Fprintf(w, "%s %s%s\n", req.Method, d, suffix)
			}
			return resp, err
		}
	}
}
