package resp

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"
)

// FuzzReadCommand feeds arbitrary bytes to the parser. It must never panic or
// hang, and anything it accepts as an array command must survive a write and
// read round trip unchanged.
func FuzzReadCommand(f *testing.F) {
	for _, seed := range []string{
		"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
		"*1\r\n$4\r\nPING\r\n",
		"PING\r\n",
		"*0\r\n",
		"*-1\r\n",
		"*1\r\n$-1\r\n",
		"*2\r\n$3\r\nGET\r\n$536870912\r\n",
		"\r\n",
		"*1\r\n$3\r\nab",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for {
			args, err := r.ReadCommand()
			if err != nil {
				var pe *ProtocolError
				if !errors.As(err, &pe) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("unexpected error type: %v", err)
				}
				return
			}
			if len(args) == 0 {
				continue
			}
			again, err := NewReader(bytes.NewReader(AppendCommand(nil, args...))).ReadCommand()
			if err != nil || !reflect.DeepEqual(args, again) {
				t.Fatalf("round trip of %q gave %q, %v", args, again, err)
			}
		}
	})
}
