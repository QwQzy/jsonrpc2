package jsonrpc2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// ----- Test service -----

type Args struct {
	A, B int
}

type Arith struct{}

func (Arith) Add(_ context.Context, args *Args, reply *int) error {
	*reply = args.A + args.B
	return nil
}

func (Arith) Div(_ context.Context, args *Args, reply *int) error {
	if args.B == 0 {
		return NewError(-32001, "division by zero", nil)
	}
	*reply = args.A / args.B
	return nil
}

func (Arith) Boom(_ context.Context, _ *Args, _ *int) error {
	panic("kaboom")
}

type SayArgs struct{ Msg string }

type Log struct {
	mu   sync.Mutex
	last string
}

func (l *Log) Say(_ context.Context, args *SayArgs, _ *int) error {
	l.mu.Lock()
	l.last = args.Msg
	l.mu.Unlock()
	return nil
}

func (l *Log) Last() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last
}

// ----- ID parsing / presence -----

func TestID_PresenceAndTypes(t *testing.T) {
	cases := []struct {
		name    string
		wire    string
		wantAbs bool
		wantVal string
	}{
		{"absent", `{"jsonrpc":"2.0","method":"m"}`, true, ""},
		{"null", `{"jsonrpc":"2.0","method":"m","id":null}`, false, "null"},
		{"zero", `{"jsonrpc":"2.0","method":"m","id":0}`, false, "0"},
		{"neg", `{"jsonrpc":"2.0","method":"m","id":-1}`, false, "-1"},
		{"string", `{"jsonrpc":"2.0","method":"m","id":"abc"}`, false, `"abc"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var r Request
			if err := json.Unmarshal([]byte(c.wire), &r); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if r.ID.IsNotification() != c.wantAbs {
				t.Fatalf("IsNotification=%v want %v", r.ID.IsNotification(), c.wantAbs)
			}
			if !c.wantAbs && r.ID.String() != c.wantVal {
				t.Fatalf("id=%q want %q", r.ID.String(), c.wantVal)
			}
		})
	}
}

func TestID_RejectsInvalidTypes(t *testing.T) {
	// spec: id must be string, number, or null
	for _, wire := range []string{
		`{"jsonrpc":"2.0","method":"m","id":true}`,
		`{"jsonrpc":"2.0","method":"m","id":{"x":1}}`,
		`{"jsonrpc":"2.0","method":"m","id":[1]}`,
	} {
		var r Request
		if err := json.Unmarshal([]byte(wire), &r); err == nil {
			t.Fatalf("expected error for wire=%s", wire)
		}
	}
}

// ----- Response encoding -----

func TestResponse_ResultNullNotOmitted(t *testing.T) {
	resp := NewResultResponse(NumberID(1), nil)
	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"result":null`)) {
		t.Fatalf("result:null missing: %s", b)
	}
	if bytes.Contains(b, []byte(`"error"`)) {
		t.Fatalf("error should be absent: %s", b)
	}
}

func TestResponse_ErrorHasNoResult(t *testing.T) {
	resp := NewErrorResponse(NumberID(1), ErrMethodNotFound("x"))
	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte(`"result"`)) {
		t.Fatalf("error response must not contain result: %s", b)
	}
}

func TestResponse_ErrorIDNullOnParseFailure(t *testing.T) {
	resp := NewErrorResponse(ID{}, ErrParse("bad"))
	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"id":null`)) {
		t.Fatalf("id should be null: %s", b)
	}
}

// ----- Request validate -----

func TestRequest_ValidateEnvelope(t *testing.T) {
	bad := []string{
		`{"jsonrpc":"1.0","method":"m","id":1}`,
		`{"jsonrpc":"2.0","method":"","id":1}`,
		`{"jsonrpc":"2.0","method":"m","id":1,"params":"nope"}`,
		`{"jsonrpc":"2.0","method":"m","id":1,"params":1}`,
	}
	for _, w := range bad {
		var r Request
		if err := json.Unmarshal([]byte(w), &r); err != nil {
			t.Fatalf("unmarshal %s: %v", w, err)
		}
		if verr := r.Validate(); verr == nil {
			t.Fatalf("expected invalid: %s", w)
		}
	}
}

// ----- End-to-end helpers -----

// pipeConn is a bidirectional pipe implementing io.ReadWriteCloser.
type pipeConn struct {
	r *io.PipeReader
	w *io.PipeWriter
}

func (p *pipeConn) Read(b []byte) (int, error)  { return p.r.Read(b) }
func (p *pipeConn) Write(b []byte) (int, error) { return p.w.Write(b) }
func (p *pipeConn) Close() error {
	_ = p.r.Close()
	return p.w.Close()
}

// newPair returns two connected pipeConns: one for the client, one for the server.
func newPair() (*pipeConn, *pipeConn) {
	ar, bw := io.Pipe()
	br, aw := io.Pipe()
	return &pipeConn{r: ar, w: aw}, &pipeConn{r: br, w: bw}
}

func newTestServer(t *testing.T, svcs ...any) (*Client, func()) {
	t.Helper()
	srv := NewServer()
	for _, s := range svcs {
		if err := srv.Register(s); err != nil {
			t.Fatalf("register: %v", err)
		}
	}
	a, b := newPair()
	go srv.ServeConn(b)
	client := NewClient(NewStreamCodec(a))
	return client, func() {
		client.Close()
	}
}

// ----- Method dispatch -----

func TestCall_Positional(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()
	var reply int
	if err := client.Call(context.Background(), "Arith.Add", []int{2, 3}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply != 5 {
		t.Fatalf("got %d want 5", reply)
	}
}

func TestCall_Named(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()
	var reply int
	if err := client.Call(context.Background(), "Arith.Add", Args{A: 7, B: 8}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply != 15 {
		t.Fatalf("got %d want 15", reply)
	}
}

func TestCall_MethodNotFound(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()
	var reply int
	err := client.Call(context.Background(), "Arith.Nope", Args{}, &reply)
	je, ok := err.(*Error)
	if !ok {
		t.Fatalf("want *Error, got %T: %v", err, err)
	}
	if je.Code != CodeMethodNotFound {
		t.Fatalf("code=%d want %d", je.Code, CodeMethodNotFound)
	}
}

func TestCall_HandlerPanicReturnsInternalError(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()
	var reply int
	err := client.Call(context.Background(), "Arith.Boom", Args{}, &reply)
	je, ok := err.(*Error)
	if !ok {
		t.Fatalf("want *Error, got %T: %v", err, err)
	}
	if je.Code != CodeInternalError {
		t.Fatalf("code=%d want %d", je.Code, CodeInternalError)
	}
	// server should still be alive
	if err := client.Call(context.Background(), "Arith.Add", []int{1, 1}, &reply); err != nil {
		t.Fatalf("post-panic call: %v", err)
	}
	if reply != 2 {
		t.Fatalf("post-panic reply=%d", reply)
	}
}

func TestCall_TypedErrorFromHandler(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()
	var reply int
	err := client.Call(context.Background(), "Arith.Div", Args{A: 1, B: 0}, &reply)
	je, ok := err.(*Error)
	if !ok {
		t.Fatalf("want *Error, got %T", err)
	}
	if je.Code != -32001 {
		t.Fatalf("code=%d want -32001", je.Code)
	}
}

// ----- Notification -----

func TestNotify_NoResponse(t *testing.T) {
	log := &Log{}
	client, cleanup := newTestServer(t, log)
	defer cleanup()

	if err := client.Notify(context.Background(), "Log.Say", []string{"hello"}); err != nil {
		t.Fatal(err)
	}
	// Give the server a moment; there's no synchronous ack for a notification.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if log.Last() == "hello" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("notification not observed; last=%q", log.Last())
}

// ----- Batch -----

func TestBatch_MixedCallAndNotify(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{}, &Log{})
	defer cleanup()

	var r1, r2 int
	batch := client.NewBatch()
	if err := batch.Call("Arith.Add", []int{1, 2}, &r1); err != nil {
		t.Fatal(err)
	}
	if err := batch.Notify("Log.Say", []string{"hi"}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Call("Arith.Add", []int{3, 4}, &r2); err != nil {
		t.Fatal(err)
	}
	if err := batch.Do(context.Background()); err != nil {
		t.Fatalf("batch: %v", err)
	}
	if r1 != 3 || r2 != 7 {
		t.Fatalf("got %d/%d want 3/7", r1, r2)
	}
}

func TestBatch_EmptyRejected(t *testing.T) {
	// Send a raw empty batch to the server and check the response.
	srv := NewServer()
	_ = srv.Register(Arith{})
	a, b := newPair()
	go srv.ServeConn(b)
	defer a.Close()

	codec := NewStreamCodec(a)
	if err := codec.WriteMessage(json.RawMessage(`[]`)); err != nil {
		t.Fatal(err)
	}
	var raw json.RawMessage
	if err := codec.ReadMessage(&raw); err != nil {
		t.Fatal(err)
	}
	var resp Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("response not a single object: %s", raw)
	}
	if resp.Error == nil || resp.Error.Code != CodeInvalidRequest {
		t.Fatalf("want -32600, got %+v", resp.Error)
	}
}

func TestBatch_AllNotificationsProducesNoResponse(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(&Log{})
	a, b := newPair()
	go srv.ServeConn(b)
	defer a.Close()

	codec := NewStreamCodec(a)
	msg := json.RawMessage(`[
		{"jsonrpc":"2.0","method":"Log.Say","params":["x"]},
		{"jsonrpc":"2.0","method":"Log.Say","params":["y"]}
	]`)
	if err := codec.WriteMessage(msg); err != nil {
		t.Fatal(err)
	}
	// Nothing should arrive within a reasonable window.
	type readResult struct {
		raw json.RawMessage
		err error
	}
	ch := make(chan readResult, 1)
	go func() {
		var raw json.RawMessage
		err := codec.ReadMessage(&raw)
		ch <- readResult{raw, err}
	}()
	select {
	case r := <-ch:
		t.Fatalf("unexpected response: raw=%s err=%v", r.raw, r.err)
	case <-time.After(150 * time.Millisecond):
		// good
	}
}

// ----- Concurrency -----

func TestConcurrentCalls(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()

	const N = 32
	var wg sync.WaitGroup
	wg.Add(N)
	errs := make([]error, N)
	replies := make([]int, N)
	for i := 0; i < N; i++ {
		go func(i int) {
			defer wg.Done()
			errs[i] = client.Call(context.Background(), "Arith.Add", []int{i, 1}, &replies[i])
		}(i)
	}
	wg.Wait()
	for i := 0; i < N; i++ {
		if errs[i] != nil {
			t.Fatalf("call %d: %v", i, errs[i])
		}
		if replies[i] != i+1 {
			t.Fatalf("call %d: got %d want %d", i, replies[i], i+1)
		}
	}
}

// ----- Close wakes pending -----

func TestClose_WakesPending(t *testing.T) {
	// Server that never responds.
	a, b := newPair()
	go func() {
		buf := make([]byte, 1024)
		for {
			if _, err := b.Read(buf); err != nil {
				return
			}
		}
	}()
	client := NewClient(NewStreamCodec(a))
	defer b.Close()

	done := make(chan error, 1)
	go func() {
		var reply int
		done <- client.Call(context.Background(), "Never.Answer", []int{1}, &reply)
	}()
	// Give the goroutine a moment to register the pending call.
	time.Sleep(50 * time.Millisecond)
	client.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error after close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pending call not woken by Close")
	}
}

// ----- Context cancellation -----

func TestContextCancel(t *testing.T) {
	a, b := newPair()
	// Drain the server side so client writes don't block; never respond.
	go func() {
		buf := make([]byte, 1024)
		for {
			if _, err := b.Read(buf); err != nil {
				return
			}
		}
	}()
	client := NewClient(NewStreamCodec(a))
	defer client.Close()
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		var reply int
		done <- client.Call(ctx, "Never.Answer", []int{1}, &reply)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not unblock call")
	}
}

// ----- rpc. reserved prefix -----

type rpcThing struct{}

func (rpcThing) Ping(_ context.Context, _ *struct{}, _ *int) error { return nil }

func TestRegister_RejectsRPCPrefix(t *testing.T) {
	srv := NewServer()
	err := srv.RegisterName("rpc.something", rpcThing{})
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("expected reserved-prefix error, got %v", err)
	}
}

// ----- Server ignores id absent even when method missing (notification) -----

func TestServer_NotificationErrorsAreSilent(t *testing.T) {
	srv := NewServer()
	a, b := newPair()
	go srv.ServeConn(b)
	defer a.Close()

	codec := NewStreamCodec(a)
	msg := json.RawMessage(`{"jsonrpc":"2.0","method":"NoSuch.Method","params":[]}`) // no id
	if err := codec.WriteMessage(msg); err != nil {
		t.Fatal(err)
	}
	type readResult struct {
		raw json.RawMessage
		err error
	}
	ch := make(chan readResult, 1)
	go func() {
		var raw json.RawMessage
		err := codec.ReadMessage(&raw)
		ch <- readResult{raw, err}
	}()
	select {
	case r := <-ch:
		t.Fatalf("unexpected response to notification: raw=%s err=%v", r.raw, r.err)
	case <-time.After(150 * time.Millisecond):
	}
}

// ----- Ensure net.Listener based Accept works -----

func TestServer_AcceptTCP(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go srv.Accept(ln)

	client, err := Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	var reply int
	if err := client.Call(context.Background(), "Arith.Add", []int{40, 2}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply != 42 {
		t.Fatalf("got %d want 42", reply)
	}
}

// Regression: passing a nil context to Batch.Do / HTTPBatch.Do must not panic.
// Client.Call already tolerates nil ctx; the batch variants used to blindly
// select on <-ctx.Done() and crash.
func TestBatch_NilCtxDoesNotPanic(t *testing.T) {
	client, cleanup := newTestServer(t, Arith{})
	defer cleanup()

	batch := client.NewBatch()
	var r1 int
	if err := batch.Call("Arith.Add", []int{1, 2}, &r1); err != nil {
		t.Fatal(err)
	}
	//nolint:staticcheck // deliberately passing nil ctx for this regression test
	if err := batch.Do(nil); err != nil {
		t.Fatalf("Batch.Do(nil): %v", err)
	}
	if r1 != 3 {
		t.Fatalf("r1=%d want 3", r1)
	}
}

func TestHTTPBatch_NilCtxDoesNotPanic(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	hs := httptest.NewServer(srv.HTTPHandler())
	defer hs.Close()

	client := NewHTTPClient(hs.URL)
	batch := client.NewBatch()
	var r1 int
	if err := batch.Call("Arith.Add", []int{5, 6}, &r1); err != nil {
		t.Fatal(err)
	}
	//nolint:staticcheck // deliberately passing nil ctx for this regression test
	if err := batch.Do(nil); err != nil {
		t.Fatalf("HTTPBatch.Do(nil): %v", err)
	}
	if r1 != 11 {
		t.Fatalf("r1=%d want 11", r1)
	}
}
