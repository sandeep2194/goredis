package resp

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestReadCommand(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{"array", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n", []string{"SET", "k", "v"}},
		{"empty bulk", "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n", []string{"ECHO", ""}},
		{"binary safe", "*1\r\n$4\r\na\r\nb\r\n", []string{"a\r\nb"}},
		{"inline", "PING hello  world\r\n", []string{"PING", "hello", "world"}},
		{"inline bare newline", "PING\n", []string{"PING"}},
		{"empty line", "\r\n", []string{}},
		{"empty array", "*0\r\n", []string{}},
		{"null array", "*-1\r\n", []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewReader(strings.NewReader(tt.in)).ReadCommand()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestReadCommandPipeline(t *testing.T) {
	in := string(AppendCommand(AppendCommand(nil, "PING"), "GET", "k"))
	r := NewReader(strings.NewReader(in))
	for _, want := range []string{"PING", "GET"} {
		got, err := r.ReadCommand()
		if err != nil || got[0] != want {
			t.Fatalf("got %q err %v, want %s", got, err, want)
		}
	}
	if _, err := r.ReadCommand(); !errors.Is(err, io.EOF) {
		t.Fatalf("want clean EOF between commands, got %v", err)
	}
}

func TestReadCommandErrors(t *testing.T) {
	for _, in := range []string{
		"*x\r\n",
		"*1\r\n:5\r\n",
		"*1\r\n$-1\r\n",
		"*1\r\n$3\r\nabcde\r\n",
		"*1\r\n$abc\r\n",
		"*2000000\r\n",
		"*1\r\n$536870913\r\n",
		"*1\n$3\r\nabc\r\n",                        // bare LF in a header
		"*1\r\n$3\nabc\r\n",                        // bare LF in a header
		"*" + strings.Repeat("1", 70<<10) + "\r\n", // header line too long
		strings.Repeat("a", 70<<10),                 // inline line too long
	} {
		assertProtocolError(t, in)
	}
}

func assertProtocolError(t *testing.T, in string) {
	t.Helper()
	_, err := NewReader(strings.NewReader(in)).ReadCommand()
	var pe *ProtocolError
	if !errors.As(err, &pe) {
		t.Errorf("%.40q: want ProtocolError, got %v", in, err)
	}
}

func TestReadCommandTruncated(t *testing.T) {
	full := string(AppendCommand(nil, "SET", "key", "value"))
	for i := 1; i < len(full); i++ {
		_, err := NewReader(strings.NewReader(full[:i])).ReadCommand()
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("cut at %d: want ErrUnexpectedEOF, got %v", i, err)
		}
	}
}

func TestLargeBulkIsRead(t *testing.T) {
	big := strings.Repeat("x", 3*smallBulk+7)
	got, err := NewReader(bytes.NewReader(AppendCommand(nil, "SET", "k", big))).ReadCommand()
	if err != nil || got[2] != big {
		t.Fatalf("large bulk: err %v, len %d", err, len(got[2]))
	}
}

func TestHugeDeclaredLengthDoesNotAllocate(t *testing.T) {
	in := "*1\r\n$500000000\r\nabc"
	allocs := testing.AllocsPerRun(5, func() {
		_, _ = NewReader(strings.NewReader(in)).ReadCommand()
	})
	if allocs > 100 {
		t.Fatalf("%v allocations for a cut-off huge bulk", allocs)
	}
	_, err := NewReader(strings.NewReader(in)).ReadCommand()
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want ErrUnexpectedEOF, got %v", err)
	}
}
