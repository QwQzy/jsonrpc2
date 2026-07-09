package jsonrpc2

import (
	"encoding/json"
	"io"
	"sync"
)

// Codec reads and writes framed JSON-RPC messages over a byte stream.
//
// The default implementation (StreamCodec) uses json.Decoder / json.Encoder,
// which relies on the JSON syntax itself for framing — no length prefix or
// delimiter is required between messages. This matches the framing used by
// Go's own net/rpc/jsonrpc package.
type Codec interface {
	// ReadMessage decodes the next JSON value from the stream into v.
	// v is typically *json.RawMessage so the caller can decide whether the
	// payload is a single request or a batch.
	ReadMessage(v any) error

	// WriteMessage encodes v as one JSON value and flushes it to the stream.
	// It is safe for concurrent callers.
	WriteMessage(v any) error

	// Close closes the underlying stream if it implements io.Closer.
	Close() error
}

// StreamCodec is a Codec built on top of a bidirectional byte stream.
type StreamCodec struct {
	rwc io.ReadWriteCloser
	dec *json.Decoder
	enc *json.Encoder

	writeMu sync.Mutex
}

// NewStreamCodec wraps a byte stream with a JSON codec.
func NewStreamCodec(rwc io.ReadWriteCloser) *StreamCodec {
	return &StreamCodec{
		rwc: rwc,
		dec: json.NewDecoder(rwc),
		enc: json.NewEncoder(rwc),
	}
}

// ReadMessage decodes the next JSON value into v.
// It is NOT safe to call ReadMessage concurrently from multiple goroutines
// on the same codec — reads are inherently sequential over a stream.
func (c *StreamCodec) ReadMessage(v any) error {
	return c.dec.Decode(v)
}

// WriteMessage encodes v as a JSON value and writes it to the stream.
// A mutex serializes concurrent writers so that messages do not interleave.
func (c *StreamCodec) WriteMessage(v any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.enc.Encode(v)
}

// Close closes the underlying stream.
func (c *StreamCodec) Close() error {
	return c.rwc.Close()
}
