package aof

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/sandeep2194/goredis/internal/resp"
)

func openTemp(t *testing.T, policy Policy) (*Log, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	l, err := Open(path, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, path
}

func replayAll(t *testing.T, path string) [][]string {
	t.Helper()
	l, err := Open(path, Never, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	var got [][]string
	if err := l.Replay(func(a []string, _ int64) error { got = append(got, a); return nil }); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestAppendReplayRoundTrip(t *testing.T) {
	for _, p := range []Policy{Always, EverySec, Never} {
		t.Run(string(p), func(t *testing.T) {
			l, path := openTemp(t, p)
			want := [][]string{{"SET", "k", "v"}, {"RPUSH", "l", "a", "b\r\nc", ""}}
			if _, err := l.Append(want[:1]); err != nil {
				t.Fatal(err)
			}
			if _, err := l.Append(want[1:]); err != nil {
				t.Fatal(err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if got := replayAll(t, path); !reflect.DeepEqual(got, want) {
				t.Fatalf("got %q want %q", got, want)
			}
		})
	}
}

func TestReplayTruncatesTornTail(t *testing.T) {
	l, path := openTemp(t, Never)
	if _, err := l.Append([][]string{{"SET", "a", "1"}, {"SET", "b", "2"}}); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	whole, _ := os.ReadFile(path)
	torn := append(whole, resp.AppendCommand(nil, "SET", "c", "3")[:12]...)
	if err := os.WriteFile(path, torn, 0o644); err != nil {
		t.Fatal(err)
	}

	l2, err := Open(path, Never, nil)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := l2.Replay(func([]string, int64) error { n++; return nil }); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("replayed %d commands, want the 2 complete ones", n)
	}
	if _, err := l2.Append([][]string{{"SET", "d", "4"}}); err != nil {
		t.Fatal(err)
	}
	if err := l2.Close(); err != nil {
		t.Fatal(err)
	}
	got := replayAll(t, path)
	if len(got) != 3 || got[2][1] != "d" {
		t.Fatalf("after truncate and append: %q", got)
	}
}

func TestReplayRejectsDamageInTheMiddle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	data := string(resp.AppendCommand(nil, "SET", "a", "1")) + "*1\r\n:oops\r\n" + string(resp.AppendCommand(nil, "SET", "b", "2"))
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := Open(path, Never, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Replay(func([]string, int64) error { return nil }); err == nil || !strings.Contains(err.Error(), "damaged") {
		t.Fatalf("want a damage error, got %v", err)
	}
}

func TestRewriteReplacesFileAndKeepsAppending(t *testing.T) {
	l, path := openTemp(t, Always)
	for range 100 {
		if _, err := l.Append([][]string{{"INCR", "counter"}}); err != nil {
			t.Fatal(err)
		}
	}
	before := l.Size()
	err := l.Rewrite(func(e *Emitter) { e.Command("SET", "counter", "100") })
	if err != nil {
		t.Fatal(err)
	}
	if l.Size() >= before || l.BaseSize() != l.Size() {
		t.Fatalf("size %d (base %d) not smaller than %d", l.Size(), l.BaseSize(), before)
	}
	if _, err := l.Append([][]string{{"INCR", "counter"}}); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"SET", "counter", "100"}, {"INCR", "counter"}}
	if got := replayAll(t, path); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q want %q", got, want)
	}
	if _, err := os.Stat(path + ".rewrite"); !os.IsNotExist(err) {
		t.Fatal("temporary rewrite file must be gone")
	}
}

func TestParsePolicy(t *testing.T) {
	for _, s := range []string{"always", "everysec", "no"} {
		if p, err := ParsePolicy(s); err != nil || string(p) != s {
			t.Fatalf("%s: %v %v", s, p, err)
		}
	}
	if _, err := ParsePolicy("sometimes"); err == nil {
		t.Fatal("an unknown policy is an error, not a default")
	}
}

func TestSyncCoversEarlierAppends(t *testing.T) {
	l, _ := openTemp(t, Always)
	first, err := l.Append([][]string{{"SET", "a", "1"}})
	if err != nil {
		t.Fatal(err)
	}
	second, err := l.Append([][]string{{"SET", "b", "2"}})
	if err != nil {
		t.Fatal(err)
	}
	if second <= first {
		t.Fatalf("sequence must grow: %d then %d", first, second)
	}
	if err := l.Sync(second); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(first); err != nil { // already covered: must return at once
		t.Fatal(err)
	}
}
