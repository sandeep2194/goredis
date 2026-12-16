package goredis

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// ReadCommand reads one RESP array of bulk strings (a client command).
func ReadCommand(r *bufio.Reader) ([]string, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, errors.New("protocol error: expected array")
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 || n > 1024 {
		return nil, errors.New("protocol error: bad array length")
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, errors.New("protocol error: expected bulk string")
		}
		size, err := strconv.Atoi(hdr[1:])
		if err != nil || size < 0 || size > 512<<20 {
			return nil, errors.New("protocol error: bad bulk length")
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func readLine(r *bufio.Reader) (string, error) {
	s, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(s) < 2 || s[len(s)-2] != '\r' {
		return "", errors.New("protocol error: missing CRLF")
	}
	return s[:len(s)-2], nil
}

func simple(w io.Writer, s string)   { fmt.Fprintf(w, "+%s\r\n", s) }
func errReply(w io.Writer, s string) { fmt.Fprintf(w, "-ERR %s\r\n", s) }
func integer(w io.Writer, n int64)   { fmt.Fprintf(w, ":%d\r\n", n) }
func bulk(w io.Writer, s string)     { fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s) }
func null(w io.Writer)               { io.WriteString(w, "$-1\r\n") }
