package jsonrpc2

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMiddleware_OrderOutermostFirst verifies that middlewares registered
// first run outermost (Express/Gin convention).
func TestMiddleware_OrderOutermostFirst(t *testing.T) {
	var log []string
	var mu sync.Mutex
	record := func(name string) Middleware {
		return func(next Handler) Handler {
			return func(ctx context.Context, req *Request) (*Response, error) {
				mu.Lock()
				log = append(log, name+":before")
				mu.Unlock()
				resp, err := next(ctx, req)
				mu.Lock()
				log = append(log, name+":after")
				mu.Unlock()
				return resp, err
			}
		}
	}

	srv := NewServer()
	_ = srv.Register(Arith{})
	srv.Use(record("A"), record("B"), record("C"))

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	var reply int
	if err := client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply); err != nil {
		t.Fatal(err)
	}
	want := []string{"A:before", "B:before", "C:before", "C:after", "B:after", "A:after"}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(log, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v want %v", log, want)
	}
}

// TestMiddleware_ShortCircuit verifies that a middleware can return a response
// without calling next.
func TestMiddleware_ShortCircuit(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	srv.Use(func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (*Response, error) {
			// Never reach the real handler.
			return NewErrorResponse(req.ID, NewError(-32001, "blocked by middleware", nil)), nil
		}
	})

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	var reply int
	err := client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)
	je, ok := err.(*Error)
	if !ok {
		t.Fatalf("want *Error, got %T", err)
	}
	if je.Code != -32001 {
		t.Fatalf("code=%d want -32001", je.Code)
	}
}

// TestMiddleware_SeesNotifications verifies that Notifications still traverse
// the middleware chain (useful for logging).
func TestMiddleware_SeesNotifications(t *testing.T) {
	var seen int32
	srv := NewServer()
	_ = srv.Register(&Log{})
	srv.Use(func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (*Response, error) {
			atomic.AddInt32(&seen, 1)
			return next(ctx, req)
		}
	})

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	if err := client.Notify(context.Background(), "Log.Say", SayArgs{Msg: "hi"}); err != nil {
		t.Fatal(err)
	}
	// Notifications are fire-and-forget; poll briefly.
	for i := 0; i < 100; i++ {
		if atomic.LoadInt32(&seen) == 1 {
			return
		}
		<-time.After(5 * time.Millisecond)
	}
	t.Fatalf("middleware did not see notification")
}

// TestMiddleware_ModifiesRequestParams verifies that a middleware can rewrite
// params before the terminal handler runs.
func TestMiddleware_ModifiesRequestParams(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	// Middleware that rewrites the params from [1,2] to [10,20].
	srv.Use(func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (*Response, error) {
			req.Params = []byte(`[10,20]`)
			return next(ctx, req)
		}
	})

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	var reply int
	if err := client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply != 30 {
		t.Fatalf("got %d want 30 (params rewritten)", reply)
	}
}

// TestMiddleware_Recover verifies that panicking middleware becomes -32603
// without killing the connection.
func TestMiddleware_Recover(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	srv.Use(Recover())
	srv.Use(func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (*Response, error) {
			if req.Method == "Arith.Add" {
				panic("boom")
			}
			return next(ctx, req)
		}
	})

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	var reply int
	err := client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply)
	je, ok := err.(*Error)
	if !ok {
		t.Fatalf("want *Error, got %T: %v", err, err)
	}
	if je.Code != CodeInternalError {
		t.Fatalf("code=%d want %d", je.Code, CodeInternalError)
	}
	if !strings.Contains(je.Message, "Internal") {
		t.Fatalf("message=%q", je.Message)
	}
	// Connection should still be alive.
	if err := client.Call(context.Background(), "Arith.Div", []int{10, 2}, &reply); err != nil {
		t.Fatalf("post-panic call: %v", err)
	}
	if reply != 5 {
		t.Fatalf("reply=%d want 5", reply)
	}
}

// TestMiddleware_Logger verifies that Logger writes a line per request.
func TestMiddleware_Logger(t *testing.T) {
	var buf bytes.Buffer
	srv := NewServer()
	_ = srv.Register(Arith{})
	srv.Use(Logger(&buf))

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	var reply int
	if err := client.Call(context.Background(), "Arith.Add", []int{1, 2}, &reply); err != nil {
		t.Fatal(err)
	}
	// Give the logger a moment to flush (it runs synchronously in Dispatch,
	// but reading over the pipe returns before the server-side goroutine
	// completes on some schedulers).
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), "Arith.Add") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	got := buf.String()
	if !strings.Contains(got, "Arith.Add") {
		t.Fatalf("log missing method: %q", got)
	}
	if !strings.Contains(got, "id=") {
		t.Fatalf("log missing id: %q", got)
	}
}

// Regression: a panicking middleware (without Recover() installed) must not
// take down the whole server. The dispatch goroutine has a bottom-level
// recover; the caller sees the connection close mid-call but subsequent
// connections still work.
func TestServer_DispatchPanicDoesNotKillProcess(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	// Panic middleware, NO Recover() installed.
	srv.Use(func(next Handler) Handler {
		return func(ctx context.Context, req *Request) (*Response, error) {
			if req.Method == "Arith.Add" {
				panic("kaboom")
			}
			return next(ctx, req)
		}
	})

	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	defer client.Close()

	// First call: the panic goroutine dies silently; the client never gets a
	// response for this id. Wait with a short ctx to observe the outcome.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	var reply int
	_ = client.Call(ctx, "Arith.Add", []int{1, 2}, &reply)
	// We don't assert the exact error here — the point is only that the
	// process is still alive and the next request on another connection works.
	// Open a fresh connection to prove the server is up.
	a2, b2 := newPair()
	go srv.ServeConn(b2)
	client2 := NewClient(NewStreamCodec(a2))
	defer client2.Close()

	// Call a method that doesn't trip the panic middleware.
	if err := client2.Call(context.Background(), "Arith.Div", Args{A: 10, B: 2}, &reply); err != nil {
		t.Fatalf("post-panic server unresponsive: %v", err)
	}
	if reply != 5 {
		t.Fatalf("reply=%d want 5", reply)
	}
}
