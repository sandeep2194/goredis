// Package resp reads client commands and writes replies in the Redis
// serialization protocol, version 2 (RESP2).
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Limits match the defaults of Redis: they stop a client from making the
// server allocate memory for data that never arrives.
const (
	MaxBulkLen   = 512 << 20 // bytes in one argument
	MaxArgs      = 1 << 20   // arguments in one command
	smallBulk    = 64 << 10  // bulk strings up to this size are allocated up front
)

// ProtocolError means the client sent bytes that are not valid RESP. The
// connection cannot be resynchronised and must be closed after replying.
type ProtocolError struct{ Msg string }

func (e *ProtocolError) Error() string { return "Protocol error: " + e.Msg }

func protoErr(format string, a ...any) error {
	return &ProtocolError{Msg: fmt.Sprintf(format, a...)}
}

// Reader parses commands from a stream.
type Reader struct {
	br *bufio.Reader
}

// NewReader returns a Reader. Its 32 KiB buffer is also the longest header or
// inline line it accepts.
func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, 32<<10)}
}

// Buffered reports how many bytes are already read but not yet parsed. A
// server uses it to flush replies only when a pipelined batch is drained.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// ReadCommand reads one command: an array of bulk strings, or an inline
// command (a line of space-separated words, as typed into telnet). It returns
// an empty slice for an empty line or an empty array, which a server ignores.
func (r *Reader) ReadCommand() ([]string, error) {
	first, err := r.br.Peek(1)
	if err != nil {
		return nil, err
	}
	if first[0] != '*' {
		return r.readInline()
	}
	line, err := r.readHeader()
	if err != nil {
		return nil, err
	}
	n, err := parseLen(line[1:], MaxArgs, "multibulk")
	if err != nil {
		return nil, err
	}
	if n <= 0 {
		return []string{}, nil
	}
	// Never trust n for the allocation: a client can claim a million
	// arguments and send none.
	args := make([]string, 0, min(n, 64))
	for range n {
		arg, err := r.readBulk()
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	return args, nil
}

func (r *Reader) readInline() ([]string, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	line = bytes.TrimSuffix(line, []byte{'\r'})
	return strings.Fields(string(line)), nil
}

func (r *Reader) readBulk() (string, error) {
	hdr, err := r.readHeader()
	if err != nil {
		return "", err
	}
	if hdr[0] != '$' {
		return "", protoErr("expected '$', got '%c'", hdr[0])
	}
	size, err := parseLen(hdr[1:], MaxBulkLen, "bulk")
	if err != nil {
		return "", err
	}
	if size < 0 {
		return "", protoErr("invalid bulk length")
	}
	body, err := r.readBody(size)
	if err != nil {
		return "", err
	}
	var crlf [2]byte
	if _, err := io.ReadFull(r.br, crlf[:]); err != nil {
		return "", unexpectedEOF(err)
	}
	if crlf != [2]byte{'\r', '\n'} {
		return "", protoErr("bulk string not terminated by CRLF")
	}
	return body, nil
}

// readBody reads exactly size bytes. Large bodies grow as data arrives, so a
// huge declared length costs nothing until the bytes are really sent.
func (r *Reader) readBody(size int) (string, error) {
	if size <= smallBulk {
		buf := make([]byte, size)
		if _, err := io.ReadFull(r.br, buf); err != nil {
			return "", unexpectedEOF(err)
		}
		return string(buf), nil
	}
	var buf bytes.Buffer
	if _, err := io.CopyN(&buf, r.br, int64(size)); err != nil {
		return "", unexpectedEOF(err)
	}
	return buf.String(), nil
}

// readHeader reads a "*N" or "$N" line that must end in CRLF.
func (r *Reader) readHeader() ([]byte, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[len(line)-1] != '\r' {
		return nil, protoErr("line not terminated by CRLF")
	}
	line = line[:len(line)-1]
	if len(line) == 0 {
		return nil, protoErr("empty header line")
	}
	return line, nil
}

// readLine returns a line without its '\n'. The slice is only valid until the
// next read.
func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	switch {
	case err == nil:
		return line[:len(line)-1], nil
	case errors.Is(err, bufio.ErrBufferFull):
		return nil, protoErr("too big inline request")
	default:
		return nil, unexpectedEOF(err)
	}
}

// parseLen parses a non-negative length (or -1) bounded by max.
func parseLen(b []byte, max int, what string) (int, error) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil || n < -1 || n > int64(max) {
		return 0, protoErr("invalid %s length", what)
	}
	return int(n), nil
}

// unexpectedEOF turns an EOF in the middle of a command into
// io.ErrUnexpectedEOF; only an EOF between commands is a clean close.
func unexpectedEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
