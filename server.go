package jsonrpc2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
)

// Server dispatches JSON-RPC 2.0 requests to a Registry.
//
// A single Server may serve many connections concurrently; each connection
// runs its own dispatch loop but shares the Registry.
type Server struct {
	reg *Registry
}

// NewServer returns a Server with an empty Registry.
func NewServer() *Server {
	return &Server{reg: NewRegistry()}
}

// NewServerWithRegistry returns a Server backed by an existing Registry.
func NewServerWithRegistry(r *Registry) *Server {
	if r == nil {
		r = NewRegistry()
	}
	return &Server{reg: r}
}

// Register forwards to the underlying Registry.
func (s *Server) Register(rcvr any) error { return s.reg.Register(rcvr) }

// RegisterName forwards to the underlying Registry.
func (s *Server) RegisterName(name string, rcvr any) error {
	return s.reg.RegisterName(name, rcvr)
}

// Accept serves connections from ln until ln.Accept returns an error.
func (s *Server) Accept(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go s.ServeConn(conn)
	}
}

// ServeConn serves a single connection until it is closed or a fatal error
// occurs on the codec. It wraps the connection in a StreamCodec.
func (s *Server) ServeConn(rwc io.ReadWriteCloser) {
	s.ServeCodec(NewStreamCodec(rwc))
}

// ServeCodec drives the dispatch loop over an arbitrary Codec.
func (s *Server) ServeCodec(codec Codec) {
	defer codec.Close()
	for {
		var raw json.RawMessage
		if err := codec.ReadMessage(&raw); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				return
			}
			// Any other error at the frame boundary means we cannot recover
			// the stream — reply with a parse error (id: null) if possible
			// and terminate the connection.
			resp := NewErrorResponse(NullID(), ErrParse(err.Error()))
			_ = codec.WriteMessage(resp)
			return
		}
		go s.handleMessage(context.Background(), codec, raw)
	}
}

// handleMessage decodes one top-level JSON value and dispatches it. Batches
// are handled by fanning out to individual request handlers concurrently.
func (s *Server) handleMessage(ctx context.Context, codec Codec, raw json.RawMessage) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		_ = codec.WriteMessage(NewErrorResponse(NullID(), ErrInvalidRequest("empty message")))
		return
	}
	if trimmed[0] == '[' {
		s.handleBatch(ctx, codec, raw)
		return
	}
	resp := s.handleSingle(ctx, raw)
	if resp != nil {
		_ = codec.WriteMessage(resp)
	}
}

// handleSingle dispatches a single request. It returns nil if the request
// was a valid Notification (no response is to be sent).
func (s *Server) handleSingle(ctx context.Context, raw json.RawMessage) *Response {
	var req Request
	if err := json.Unmarshal(raw, &req); err != nil {
		return NewErrorResponse(NullID(), ErrParse(err.Error()))
	}
	if verr := req.Validate(); verr != nil {
		if req.ID.IsNotification() {
			return nil
		}
		return NewErrorResponse(req.ID, verr)
	}
	svc, m := s.reg.Lookup(req.Method)
	if svc == nil || m == nil {
		if req.ID.IsNotification() {
			return nil
		}
		return NewErrorResponse(req.ID, ErrMethodNotFound(req.Method))
	}
	result, jerr := svc.call(ctx, m, req.Params)
	if req.ID.IsNotification() {
		return nil
	}
	if jerr != nil {
		return NewErrorResponse(req.ID, jerr)
	}
	return NewResultResponse(req.ID, result)
}

// handleBatch dispatches every element of a batch concurrently and sends
// back an array of responses (omitting Notification responses). If the batch
// is empty or produces zero non-Notification responses, the server behavior
// follows the spec:
//
//   - []       → single -32600 response
//   - all notifications → no response at all
func (s *Server) handleBatch(ctx context.Context, codec Codec, raw json.RawMessage) {
	var elems []json.RawMessage
	if err := json.Unmarshal(raw, &elems); err != nil {
		_ = codec.WriteMessage(NewErrorResponse(NullID(), ErrParse(err.Error())))
		return
	}
	if len(elems) == 0 {
		_ = codec.WriteMessage(NewErrorResponse(NullID(), ErrInvalidRequest("empty batch")))
		return
	}
	responses := make([]*Response, len(elems))
	var wg sync.WaitGroup
	wg.Add(len(elems))
	for i, e := range elems {
		go func(i int, e json.RawMessage) {
			defer wg.Done()
			responses[i] = s.handleSingle(ctx, e)
		}(i, e)
	}
	wg.Wait()

	out := make([]*Response, 0, len(responses))
	for _, r := range responses {
		if r != nil {
			out = append(out, r)
		}
	}
	if len(out) == 0 {
		// All notifications: send nothing.
		return
	}
	_ = codec.WriteMessage(out)
}
