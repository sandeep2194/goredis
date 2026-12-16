package goredis

import (
	"bufio"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

func cmd(args ...string) string {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		b.WriteString("$" + strconv.Itoa(len(a)) + "\r\n" + a + "\r\n")
	}
	return b.String()
}

func TestReadCommand(t *testing.T) {
	got, err := ReadCommand(bufio.NewReader(strings.NewReader(cmd("SET", "k", "v"))))
	if err != nil || strings.Join(got, ",") != "SET,k,v" {
		t.Fatalf("got %v err %v", got, err)
	}
	if _, err := ReadCommand(bufio.NewReader(strings.NewReader("PING\r\n"))); err == nil {
		t.Fatal("inline commands must be rejected")
	}
}

func TestExpiryWithFakeClock(t *testing.T) {
	now := time.Unix(1000, 0)
	s := NewStore(func() time.Time { return now })
	s.Set("a", "1", 10*time.Second)
	if s.TTL("a") != 10 {
		t.Fatalf("ttl %d", s.TTL("a"))
	}
	now = now.Add(11 * time.Second)
	if _, ok := s.Get("a"); ok {
		t.Fatal("expired key still readable")
	}
	if s.TTL("a") != -2 {
		t.Fatal("missing key ttl must be -2")
	}
}

func TestServerOverTCP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go (&Server{Store: NewStore(nil)}).Serve(l)
	c, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(c)
	steps := []struct{ send, want string }{
		{cmd("PING"), "+PONG\r\n"},
		{cmd("SET", "k", "hello"), "+OK\r\n"},
		{cmd("GET", "k"), "$5\r\nhello\r\n"},
		{cmd("GET", "nope"), "$-1\r\n"},
		{cmd("TTL", "k"), ":-1\r\n"},
		{cmd("EXPIRE", "k", "100"), ":1\r\n"},
		{cmd("DEL", "k", "nope"), ":1\r\n"},
		{cmd("BOGUS"), "-ERR unknown command 'BOGUS'\r\n"},
	}
	for _, s := range steps {
		c.Write([]byte(s.send))
		buf := make([]byte, len(s.want))
		if _, err := io.ReadFull(r, buf); err != nil || string(buf) != s.want {
			t.Fatalf("send %q: got %q want %q (%v)", s.send, buf, s.want, err)
		}
	}
}

func TestPipelining(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	defer l.Close()
	go (&Server{Store: NewStore(nil)}).Serve(l)
	c, _ := net.Dial("tcp", l.Addr().String())
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	c.Write([]byte(cmd("SET", "a", "1") + cmd("GET", "a") + cmd("PING")))
	want := "+OK\r\n$1\r\n1\r\n+PONG\r\n"
	buf := make([]byte, len(want))
	if _, err := io.ReadFull(c, buf); err != nil || string(buf) != want {
		t.Fatalf("got %q (%v)", buf, err)
	}
}
