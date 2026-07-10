package jsonrpc2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
)

// ErrClientClosed is returned by Call/Notify/Batch after the client has been closed.
var ErrClientClosed = errors.New("jsonrpc2: client is closed")

// Client is a JSON-RPC 2.0 client over a Codec.
//
// It multiplexes concurrent Call requests over a single connection by keying
// pending responses on their id. Notifications and Batch calls are also supported.
type Client struct {
	codec Codec

	nextID uint64

	mu       sync.Mutex
	pending  map[string]*call
	closed   bool
	closeErr error
	done     chan struct{}
}

type call struct {
	reply chan callResult
	// If non-nil, ctx.Done cancels the caller (server response is dropped
	// silently if it arrives later).
	ctx context.Context
}

type callResult struct {
	result json.RawMessage
	err    *Error
}

// NewClient wraps an existing Codec.
func NewClient(codec Codec) *Client {
	c := &Client{
		codec:   codec,
		pending: make(map[string]*call),
		done:    make(chan struct{}),
	}
	go c.readLoop()
	return c
}

// Dial opens a TCP connection and returns a Client using the StreamCodec.
func Dial(network, address string) (*Client, error) {
	conn, err := net.Dial(network, address)
	if err != nil {
		return nil, err
	}
	return NewClient(NewStreamCodec(conn)), nil
}

// Close closes the client and wakes any pending Call.
func (c *Client) Close() error {
	return c.closeWithErr(ErrClientClosed)
}

func (c *Client) closeWithErr(err error) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.closeErr = err
	pending := c.pending
	c.pending = nil
	close(c.done)
	c.mu.Unlock()

	// Wake every pending caller.
	for _, p := range pending {
		select {
		case p.reply <- callResult{err: NewError(CodeInternalError, err.Error(), nil)}:
		default:
		}
	}
	return c.codec.Close()
}

// nextIDValue returns the next client-generated ID (JSON number).
func (c *Client) nextIDValue() ID {
	n := atomic.AddUint64(&c.nextID, 1)
	return NumberID(int64(n))
}

// Call sends a request and waits for the response.
//
// params may be nil, a slice/array (positional), a struct/map (named), or a
// json.RawMessage. reply may be nil (result is discarded) or a pointer.
func (c *Client) Call(ctx context.Context, method string, params, reply any) error {
	id := c.nextIDValue()
	rawParams, err := marshalParams(params)
	if err != nil {
		return err
	}
	req := Request{JSONRPC: Version, Method: method, Params: rawParams, ID: id}

	cc := &call{reply: make(chan callResult, 1), ctx: ctx}
	key := id.String()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.closeErr
	}
	c.pending[key] = cc
	c.mu.Unlock()

	if err := c.codec.WriteMessage(req); err != nil {
		c.mu.Lock()
		delete(c.pending, key)
		c.mu.Unlock()
		return err
	}
	return c.wait(ctx, key, cc, reply)
}

// Notify sends a Notification (no id, no response expected).
func (c *Client) Notify(ctx context.Context, method string, params any) error {
	rawParams, err := marshalParams(params)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return c.closeErr
	}
	c.mu.Unlock()
	req := Request{JSONRPC: Version, Method: method, Params: rawParams, ID: ID{}}
	// respect context cancellation before writing
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return c.codec.WriteMessage(req)
}

// wait blocks until the response for key arrives, ctx is cancelled, or the
// client is closed.
func (c *Client) wait(ctx context.Context, key string, cc *call, reply any) error {
	var (
		res callResult
	)
	if ctx == nil {
		select {
		case res = <-cc.reply:
		case <-c.done:
			return c.closeErr
		}
	} else {
		select {
		case res = <-cc.reply:
		case <-ctx.Done():
			c.mu.Lock()
			delete(c.pending, key)
			c.mu.Unlock()
			return ctx.Err()
		case <-c.done:
			return c.closeErr
		}
	}
	if res.err != nil {
		return res.err
	}
	if reply == nil || len(res.result) == 0 {
		return nil
	}
	return json.Unmarshal(res.result, reply)
}

// readLoop reads responses from the codec and dispatches them to pending callers.
func (c *Client) readLoop() {
	for {
		var raw json.RawMessage
		if err := c.codec.ReadMessage(&raw); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				_ = c.closeWithErr(ErrClientClosed)
				return
			}
			_ = c.closeWithErr(err)
			return
		}
		// A response may be a single object or a batch (array).
		trimmed := trimSpace(raw)
		if len(trimmed) == 0 {
			continue
		}
		if trimmed[0] == '[' {
			var arr []json.RawMessage
			if err := json.Unmarshal(raw, &arr); err != nil {
				continue
			}
			for _, e := range arr {
				c.dispatchResponse(e)
			}
			continue
		}
		c.dispatchResponse(raw)
	}
}

func (c *Client) dispatchResponse(raw json.RawMessage) {
	var resp Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	key := resp.ID.String()
	if key == "" {
		// Notifications don't have responses; ignore stray messages with
		// missing id.
		return
	}
	c.mu.Lock()
	cc, ok := c.pending[key]
	if ok {
		delete(c.pending, key)
	}
	c.mu.Unlock()
	if !ok {
		return
	}
	select {
	case cc.reply <- callResult{result: resp.Result, err: resp.Error}:
	default:
	}
}

// marshalParams converts a user value to a JSON-RPC "params" payload.
// nil produces no params. json.RawMessage is passed through.
func marshalParams(params any) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	if r, ok := params.(json.RawMessage); ok {
		return r, nil
	}
	b, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	trimmed := trimSpace(b)
	if len(trimmed) == 0 {
		return nil, nil
	}
	if trimmed[0] != '[' && trimmed[0] != '{' {
		return nil, fmt.Errorf("jsonrpc2: params must marshal to array or object, got %s", string(trimmed))
	}
	return b, nil
}

// Batch collects multiple Call/Notify operations into a single request array.
type Batch struct {
	client   *Client
	requests []Request
	replies  []batchEntry
}

type batchEntry struct {
	id    ID // ID{} if this entry is a notification
	reply any
}

// NewBatch returns a new empty Batch.
func (c *Client) NewBatch() *Batch { return &Batch{client: c} }

// Call adds a Call to the batch. reply may be nil.
func (b *Batch) Call(method string, params, reply any) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	id := b.client.nextIDValue()
	b.requests = append(b.requests, Request{JSONRPC: Version, Method: method, Params: raw, ID: id})
	b.replies = append(b.replies, batchEntry{id: id, reply: reply})
	return nil
}

// Notify adds a Notification to the batch.
func (b *Batch) Notify(method string, params any) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	b.requests = append(b.requests, Request{JSONRPC: Version, Method: method, Params: raw, ID: ID{}})
	b.replies = append(b.replies, batchEntry{})
	return nil
}

// Do sends the batch and waits for all Call responses.
//
// Each Call entry's reply pointer is populated with its response, matched by id.
// If any Call returns an error, the first such *Error is returned; other errors
// still populate their reply pointer.
func (b *Batch) Do(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(b.requests) == 0 {
		return errors.New("jsonrpc2: empty batch")
	}
	// Register pending calls first, then write, then wait.
	pending := make(map[string]*call)
	for _, e := range b.replies {
		if e.id.IsNotification() {
			continue
		}
		pending[e.id.String()] = &call{reply: make(chan callResult, 1), ctx: ctx}
	}

	b.client.mu.Lock()
	if b.client.closed {
		b.client.mu.Unlock()
		return b.client.closeErr
	}
	for k, v := range pending {
		b.client.pending[k] = v
	}
	b.client.mu.Unlock()

	if err := b.client.codec.WriteMessage(b.requests); err != nil {
		b.client.mu.Lock()
		for k := range pending {
			delete(b.client.pending, k)
		}
		b.client.mu.Unlock()
		return err
	}

	var firstErr error
	for _, e := range b.replies {
		if e.id.IsNotification() {
			continue
		}
		cc := pending[e.id.String()]
		var res callResult
		select {
		case res = <-cc.reply:
		case <-ctx.Done():
			// Clean up remaining pending entries.
			b.client.mu.Lock()
			for k := range pending {
				delete(b.client.pending, k)
			}
			b.client.mu.Unlock()
			return ctx.Err()
		case <-b.client.done:
			return b.client.closeErr
		}
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
			}
			continue
		}
		if e.reply != nil && len(res.result) > 0 {
			if err := json.Unmarshal(res.result, e.reply); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// ==== stdio transport ====================================================

// DialStdio spawns a child process and returns a Client connected to the
// child's stdin/stdout via Content-Length framing.
//
// The returned *exec.Cmd is the running process; callers should typically:
//   - defer client.Close()
//   - defer cmd.Wait()  (or Kill if needed)
//
// The child's stderr is inherited from the parent so its diagnostics are
// visible; callers who want to redirect stderr should build the Cmd
// themselves and use DialStdioCmd.
func DialStdio(name string, args ...string) (*Client, *exec.Cmd, error) {
	cmd := exec.Command(name, args...)
	cmd.Stderr = os.Stderr
	return DialStdioCmd(cmd)
}

// DialStdioCmd is like DialStdio but takes a pre-configured *exec.Cmd.
// Callers can set env, working directory, or redirect stderr before calling.
// The command's stdin and stdout are replaced.
func DialStdioCmd(cmd *exec.Cmd) (*Client, *exec.Cmd, error) {
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, nil, err
	}
	codec := NewContentLengthCodec(stdout, stdin)
	return NewClient(codec), cmd, nil
}

// ==== HTTP transport =====================================================

// HTTPClient is a JSON-RPC 2.0 client that speaks HTTP. Each Call sends one
// POST and reads one response. Unlike *Client, there is no background
// read loop, no pending map, and no bidirectional traffic — HTTP does not
// support server-initiated messages.
type HTTPClient struct {
	url    string
	hc     *http.Client
	nextID uint64
}

// NewHTTPClient constructs an HTTPClient pointing at url using http.DefaultClient.
func NewHTTPClient(url string) *HTTPClient {
	return &HTTPClient{url: url, hc: http.DefaultClient}
}

// NewHTTPClientWith constructs an HTTPClient using a caller-supplied *http.Client
// (useful for setting timeouts, transports, TLS config, cookies, etc.).
func NewHTTPClientWith(url string, hc *http.Client) *HTTPClient {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &HTTPClient{url: url, hc: hc}
}

// Call sends a request and decodes the response.
func (c *HTTPClient) Call(ctx context.Context, method string, params, reply any) error {
	id := c.nextIDValue()
	rawParams, err := marshalParams(params)
	if err != nil {
		return err
	}
	req := Request{JSONRPC: Version, Method: method, Params: rawParams, ID: id}
	buf, err := json.Marshal(req)
	if err != nil {
		return err
	}
	respBody, err := c.doPOST(ctx, buf)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(respBody)) == 0 {
		return fmt.Errorf("jsonrpc2: empty response body")
	}
	var resp Response
	if err := json.Unmarshal(respBody, &resp); err != nil {
		return fmt.Errorf("jsonrpc2: decode response: %w", err)
	}
	if resp.Error != nil {
		return resp.Error
	}
	if reply == nil || len(resp.Result) == 0 {
		return nil
	}
	return json.Unmarshal(resp.Result, reply)
}

// Notify sends a Notification (no id). Servers MUST return 204 No Content per
// spec/library convention; any 2xx status is accepted, non-2xx becomes an error.
func (c *HTTPClient) Notify(ctx context.Context, method string, params any) error {
	rawParams, err := marshalParams(params)
	if err != nil {
		return err
	}
	req := Request{JSONRPC: Version, Method: method, Params: rawParams, ID: ID{}}
	buf, err := json.Marshal(req)
	if err != nil {
		return err
	}
	_, err = c.doPOST(ctx, buf)
	return err
}

// doPOST performs a POST with the given body and returns the response body
// or a non-2xx error.
func (c *HTTPClient) doPOST(ctx context.Context, body []byte) ([]byte, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpResp, err := c.hc.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()
	respBody, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, err
	}
	if httpResp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		return nil, fmt.Errorf("jsonrpc2: HTTP %d: %s", httpResp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return respBody, nil
}

func (c *HTTPClient) nextIDValue() ID {
	n := atomic.AddUint64(&c.nextID, 1)
	return NumberID(int64(n))
}

// HTTPBatch accumulates multiple Call/Notify operations into a single HTTP
// POST containing a JSON array.
type HTTPBatch struct {
	client   *HTTPClient
	requests []Request
	replies  []batchEntry
}

// NewBatch returns an empty HTTPBatch.
func (c *HTTPClient) NewBatch() *HTTPBatch { return &HTTPBatch{client: c} }

// Call adds a Call to the batch. reply may be nil.
func (b *HTTPBatch) Call(method string, params, reply any) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	id := b.client.nextIDValue()
	b.requests = append(b.requests, Request{JSONRPC: Version, Method: method, Params: raw, ID: id})
	b.replies = append(b.replies, batchEntry{id: id, reply: reply})
	return nil
}

// Notify adds a Notification to the batch.
func (b *HTTPBatch) Notify(method string, params any) error {
	raw, err := marshalParams(params)
	if err != nil {
		return err
	}
	b.requests = append(b.requests, Request{JSONRPC: Version, Method: method, Params: raw, ID: ID{}})
	b.replies = append(b.replies, batchEntry{})
	return nil
}

// Do sends the batch as a single HTTP POST and populates each Call entry's
// reply pointer with its matched response. Returns the first per-Call error,
// if any.
func (b *HTTPBatch) Do(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(b.requests) == 0 {
		return errors.New("jsonrpc2: empty batch")
	}
	body, err := json.Marshal(b.requests)
	if err != nil {
		return err
	}
	respBody, err := b.client.doPOST(ctx, body)
	if err != nil {
		return err
	}
	if len(respBody) == 0 {
		return nil
	}
	var resps []Response
	if err := json.Unmarshal(respBody, &resps); err != nil {
		return fmt.Errorf("jsonrpc2: decode batch response: %w", err)
	}
	byID := make(map[string]*Response, len(resps))
	for i := range resps {
		byID[resps[i].ID.String()] = &resps[i]
	}
	var firstErr error
	for _, e := range b.replies {
		if e.id.IsNotification() {
			continue
		}
		resp := byID[e.id.String()]
		if resp == nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("jsonrpc2: missing response for id=%s", e.id.String())
			}
			continue
		}
		if resp.Error != nil {
			if firstErr == nil {
				firstErr = resp.Error
			}
			continue
		}
		if e.reply != nil && len(resp.Result) > 0 {
			if err := json.Unmarshal(resp.Result, e.reply); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}
