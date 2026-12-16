package resp

import (
	"io"
	"strconv"
)

// Writer buffers replies until Flush. It never writes on its own, so a server
// can build a whole reply while holding a lock and send it afterwards.
type Writer struct {
	dst io.Writer
	buf []byte
}

// NewWriter returns a Writer that sends to dst on Flush.
func NewWriter(dst io.Writer) *Writer { return &Writer{dst: dst} }

// Buffered reports the bytes waiting for Flush.
func (w *Writer) Buffered() int { return len(w.buf) }

// Flush sends everything buffered and empties the buffer.
func (w *Writer) Flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	_, err := w.dst.Write(w.buf)
	w.buf = w.buf[:0]
	if cap(w.buf) > 1<<20 { // do not keep a huge reply's memory alive
		w.buf = nil
	}
	return err
}

// Raw appends bytes that are already encoded.
func (w *Writer) Raw(p []byte) { w.buf = append(w.buf, p...) }

// Simple writes +s.
func (w *Writer) Simple(s string) { w.buf = AppendSimple(w.buf, s) }

// Error writes -msg. The caller supplies the error kind, e.g. "ERR ...".
func (w *Writer) Error(msg string) { w.buf = AppendError(w.buf, msg) }

// Int writes :n.
func (w *Writer) Int(n int64) { w.buf = AppendInt(w.buf, n) }

// Bulk writes a bulk string.
func (w *Writer) Bulk(s string) { w.buf = AppendBulk(w.buf, s) }

// Null writes the null bulk string.
func (w *Writer) Null() { w.buf = AppendNull(w.buf) }

// NullArray writes the null array.
func (w *Writer) NullArray() { w.buf = append(w.buf, "*-1\r\n"...) }

// Array writes an array header; the caller then writes n elements.
func (w *Writer) Array(n int) { w.buf = AppendArray(w.buf, n) }

// Bulks writes an array of bulk strings.
func (w *Writer) Bulks(items []string) {
	w.Array(len(items))
	for _, s := range items {
		w.Bulk(s)
	}
}

// AppendSimple appends a simple string.
func AppendSimple(dst []byte, s string) []byte {
	dst = append(dst, '+')
	dst = append(dst, s...)
	return append(dst, '\r', '\n')
}

// AppendError appends an error reply.
func AppendError(dst []byte, msg string) []byte {
	dst = append(dst, '-')
	dst = append(dst, msg...)
	return append(dst, '\r', '\n')
}

// AppendInt appends an integer reply.
func AppendInt(dst []byte, n int64) []byte {
	dst = append(dst, ':')
	dst = strconv.AppendInt(dst, n, 10)
	return append(dst, '\r', '\n')
}

// AppendBulk appends a bulk string.
func AppendBulk(dst []byte, s string) []byte {
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(s)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, s...)
	return append(dst, '\r', '\n')
}

// AppendNull appends the null bulk string.
func AppendNull(dst []byte) []byte { return append(dst, "$-1\r\n"...) }

// AppendArray appends an array header.
func AppendArray(dst []byte, n int) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(n), 10)
	return append(dst, '\r', '\n')
}

// AppendCommand appends a command as an array of bulk strings, the form a
// client sends and the append-only file stores.
func AppendCommand(dst []byte, args ...string) []byte {
	dst = AppendArray(dst, len(args))
	for _, a := range args {
		dst = AppendBulk(dst, a)
	}
	return dst
}

// Discard drops everything buffered without sending it.
func (w *Writer) Discard() { w.buf = w.buf[:0] }
