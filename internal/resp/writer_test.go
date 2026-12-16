package resp

import (
	"bytes"
	"testing"
)

func TestWriter(t *testing.T) {
	var out bytes.Buffer
	w := NewWriter(&out)
	w.Simple("OK")
	w.Error("ERR boom")
	w.Int(-42)
	w.Bulk("hello")
	w.Bulk("")
	w.Null()
	w.NullArray()
	w.Bulks([]string{"a", "bc"})
	if out.Len() != 0 {
		t.Fatal("Writer must not write before Flush")
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "+OK\r\n-ERR boom\r\n:-42\r\n$5\r\nhello\r\n$0\r\n\r\n$-1\r\n*-1\r\n*2\r\n$1\r\na\r\n$2\r\nbc\r\n"
	if got := out.String(); got != want {
		t.Fatalf("got %q\nwant %q", got, want)
	}
	if w.Buffered() != 0 {
		t.Fatal("Flush must empty the buffer")
	}
}

func TestAppendCommand(t *testing.T) {
	got := string(AppendCommand(nil, "SET", "k", "v"))
	if want := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}
