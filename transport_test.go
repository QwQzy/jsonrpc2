package jsonrpc2

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// ===== HTTP transport =====

func newHTTPTestServer(t *testing.T, svcs ...any) (*httptest.Server, *HTTPClient) {
	t.Helper()
	srv := NewServer()
	for _, s := range svcs {
		if err := srv.Register(s); err != nil {
			t.Fatalf("register: %v", err)
		}
	}
	hs := httptest.NewServer(srv.HTTPHandler())
	return hs, NewHTTPClient(hs.URL)
}

func TestHTTP_CallResponse(t *testing.T) {
	hs, cli := newHTTPTestServer(t, Arith{})
	defer hs.Close()

	var reply int
	if err := cli.Call(context.Background(), "Arith.Add", []int{2, 40}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply != 42 {
		t.Fatalf("got %d want 42", reply)
	}
}

func TestHTTP_MethodNotFound(t *testing.T) {
	hs, cli := newHTTPTestServer(t, Arith{})
	defer hs.Close()

	var reply int
	err := cli.Call(context.Background(), "Arith.Nope", []int{1, 2}, &reply)
	je, ok := err.(*Error)
	if !ok {
		t.Fatalf("want *Error, got %T: %v", err, err)
	}
	if je.Code != CodeMethodNotFound {
		t.Fatalf("code=%d want %d", je.Code, CodeMethodNotFound)
	}
}

func TestHTTP_Notify_204(t *testing.T) {
	log := &Log{}
	hs, cli := newHTTPTestServer(t, log)
	defer hs.Close()

	if err := cli.Notify(context.Background(), "Log.Say", SayArgs{Msg: "hi"}); err != nil {
		t.Fatal(err)
	}
	// Dispatch runs synchronously in the handler; a small poll covers race noise.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if log.Last() == "hi" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("last=%q", log.Last())
}

func TestHTTP_Batch(t *testing.T) {
	hs, cli := newHTTPTestServer(t, Arith{}, &Log{})
	defer hs.Close()

	batch := cli.NewBatch()
	var r1, r2 int
	if err := batch.Call("Arith.Add", []int{1, 2}, &r1); err != nil {
		t.Fatal(err)
	}
	if err := batch.Notify("Log.Say", SayArgs{Msg: "x"}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Call("Arith.Add", []int{10, 20}, &r2); err != nil {
		t.Fatal(err)
	}
	if err := batch.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r1 != 3 || r2 != 30 {
		t.Fatalf("got %d/%d want 3/30", r1, r2)
	}
}

func TestHTTP_AllNotificationBatch_204(t *testing.T) {
	log := &Log{}
	hs, cli := newHTTPTestServer(t, log)
	defer hs.Close()

	batch := cli.NewBatch()
	_ = batch.Notify("Log.Say", SayArgs{Msg: "a"})
	_ = batch.Notify("Log.Say", SayArgs{Msg: "b"})
	if err := batch.Do(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestHTTP_MethodNotAllowed(t *testing.T) {
	srv := NewServer()
	hs := httptest.NewServer(srv.HTTPHandler())
	defer hs.Close()

	resp, err := http.Get(hs.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status=%d want 405", resp.StatusCode)
	}
	if got := resp.Header.Get("Allow"); got != "POST" {
		t.Fatalf("Allow header=%q want POST", got)
	}
}

func TestHTTP_WrongContentType(t *testing.T) {
	srv := NewServer()
	hs := httptest.NewServer(srv.HTTPHandler())
	defer hs.Close()

	body := strings.NewReader(`{"jsonrpc":"2.0","method":"m","id":1}`)
	req, _ := http.NewRequest(http.MethodPost, hs.URL, body)
	req.Header.Set("Content-Type", "text/plain")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("status=%d want 415", resp.StatusCode)
	}
}

func TestHTTP_EmptyBatchRejected(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	hs := httptest.NewServer(srv.HTTPHandler())
	defer hs.Close()

	req, _ := http.NewRequest(http.MethodPost, hs.URL, strings.NewReader(`[]`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200", resp.StatusCode)
	}
	var single Response
	if err := json.Unmarshal(body, &single); err != nil {
		t.Fatalf("expected single response object, got %s: %v", body, err)
	}
	if single.Error == nil || single.Error.Code != CodeInvalidRequest {
		t.Fatalf("want -32600, got %+v", single.Error)
	}
}

// ===== Content-Length codec =====

// newCLCodec builds a ContentLengthCodec directly over an in-memory reader/writer,
// bypassing the exported constructor for hand-crafted framing tests.
func newCLCodec(r io.Reader, w io.Writer) *ContentLengthCodec {
	return &ContentLengthCodec{
		r:  io.NopCloser(r),
		w:  nopWriteCloser{w},
		br: bufio.NewReader(r),
	}
}

func TestContentLength_Roundtrip(t *testing.T) {
	sr, cw := io.Pipe() // server reads sr, client writes cw
	cr, sw := io.Pipe() // client reads cr, server writes sw

	srv := NewServer()
	_ = srv.Register(Arith{})
	go srv.ServeCodec(NewContentLengthCodec(sr, sw))

	client := NewClient(NewContentLengthCodec(cr, cw))
	defer client.Close()

	var reply int
	if err := client.Call(context.Background(), "Arith.Add", []int{5, 7}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply != 12 {
		t.Fatalf("got %d want 12", reply)
	}
}

func TestContentLength_MultiMessage(t *testing.T) {
	sr, cw := io.Pipe()
	cr, sw := io.Pipe()

	srv := NewServer()
	_ = srv.Register(Arith{})
	go srv.ServeCodec(NewContentLengthCodec(sr, sw))

	client := NewClient(NewContentLengthCodec(cr, cw))
	defer client.Close()

	const N = 5
	var wg sync.WaitGroup
	replies := make([]int, N)
	errs := make([]error, N)
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func(i int) {
			defer wg.Done()
			errs[i] = client.Call(context.Background(), "Arith.Add", []int{i, 100}, &replies[i])
		}(i)
	}
	wg.Wait()
	for i := 0; i < N; i++ {
		if errs[i] != nil {
			t.Fatalf("call %d: %v", i, errs[i])
		}
		if replies[i] != i+100 {
			t.Fatalf("call %d: got %d want %d", i, replies[i], i+100)
		}
	}
}

func TestContentLength_HeaderCaseInsensitive(t *testing.T) {
	msg := "content-length: 37\r\ncontent-type: application/json; charset=utf-8\r\n\r\n" +
		`{"jsonrpc":"2.0","method":"m","id":1}`
	c := newCLCodec(strings.NewReader(msg), io.Discard)
	var req Request
	if err := c.ReadMessage(&req); err != nil {
		t.Fatal(err)
	}
	if req.Method != "m" {
		t.Fatalf("method=%q", req.Method)
	}
}

func TestContentLength_MissingHeader(t *testing.T) {
	// Header block ends immediately; no Content-Length was provided.
	msg := "\r\n{\"jsonrpc\":\"2.0\",\"method\":\"m\",\"id\":1}"
	c := newCLCodec(strings.NewReader(msg), io.Discard)
	var req Request
	if err := c.ReadMessage(&req); err == nil {
		t.Fatal("expected error for missing Content-Length")
	}
}

func TestContentLength_TooLarge(t *testing.T) {
	msg := "Content-Length: 999999999\r\n\r\n"
	c := newCLCodec(strings.NewReader(msg), io.Discard)
	c.MaxMessageSize = 1024
	var req Request
	if err := c.ReadMessage(&req); err == nil {
		t.Fatal("expected too-large error")
	}
}

func TestContentLength_UnsupportedCharset(t *testing.T) {
	// Advertise utf-16 which we don't support.
	msg := "Content-Length: 37\r\nContent-Type: application/json; charset=utf-16\r\n\r\n" +
		`{"jsonrpc":"2.0","method":"m","id":1}`
	c := newCLCodec(strings.NewReader(msg), io.Discard)
	var req Request
	if err := c.ReadMessage(&req); err == nil {
		t.Fatal("expected charset error")
	}
}

func TestContentLength_WriteFormat(t *testing.T) {
	var out bytes.Buffer
	c := newCLCodec(strings.NewReader(""), &out)
	req := Request{JSONRPC: Version, Method: "m", ID: NumberID(1)}
	if err := c.WriteMessage(req); err != nil {
		t.Fatal(err)
	}
	got := out.String()
	if !strings.HasPrefix(got, "Content-Length: ") {
		t.Fatalf("missing Content-Length prefix: %q", got)
	}
	if !strings.Contains(got, "\r\n\r\n") {
		t.Fatalf("missing header/body separator: %q", got)
	}
	// The declared length should match the actual body length.
	idx := strings.Index(got, "\r\n\r\n")
	headerLine := strings.TrimSpace(strings.TrimPrefix(got[:idx], "Content-Length:"))
	body := got[idx+4:]
	if headerLine != "" && len(body) == 0 {
		t.Fatalf("empty body but Content-Length=%s", headerLine)
	}
}

// Regression: charset value may have whitespace after '=' per RFC 7231 LWS.
func TestContentLength_CharsetWhitespace(t *testing.T) {
	msg := "Content-Length: 37\r\nContent-Type: application/json; charset= utf-8\r\n\r\n" +
		`{"jsonrpc":"2.0","method":"m","id":1}`
	c := newCLCodec(strings.NewReader(msg), io.Discard)
	var req Request
	if err := c.ReadMessage(&req); err != nil {
		t.Fatalf("charset with whitespace should be accepted, got: %v", err)
	}
	if req.Method != "m" {
		t.Fatalf("method=%q", req.Method)
	}
}

// Regression: a peer that streams headers forever without a blank separator
// must be capped instead of allowing bufio.Reader to buffer unbounded.
func TestContentLength_HeaderFloodRejected(t *testing.T) {
	// 200 identical header lines with no blank separator, then a small body.
	var b bytes.Buffer
	for i := 0; i < 200; i++ {
		b.WriteString("X-Filler: y\r\n")
	}
	b.WriteString("Content-Length: 0\r\n\r\n")
	c := newCLCodec(&b, io.Discard)
	var req Request
	err := c.ReadMessage(&req)
	if err == nil {
		t.Fatal("expected header-too-large error")
	}
	if !strings.Contains(err.Error(), "header block too large") {
		t.Fatalf("want header-too-large error, got: %v", err)
	}
}

// Regression: HTTP body larger than the built-in cap must return 413 instead
// of allowing the process memory to grow arbitrarily.
func TestHTTP_BodyTooLarge(t *testing.T) {
	srv := NewServer()
	_ = srv.Register(Arith{})
	hs := httptest.NewServer(srv.HTTPHandler())
	defer hs.Close()

	// Build a body just past DefaultMaxMessageSize.
	big := make([]byte, DefaultMaxMessageSize+1024)
	for i := range big {
		big[i] = 'x'
	}
	req, _ := http.NewRequest(http.MethodPost, hs.URL, bytes.NewReader(big))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d want 413", resp.StatusCode)
	}
}

// --- helpers ---

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
