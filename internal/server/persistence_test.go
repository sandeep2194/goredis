package server_test

import (
	"bufio"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/sandeep2194/goredis/internal/aof"
	"github.com/sandeep2194/goredis/internal/resp"
	"github.com/sandeep2194/goredis/internal/server"
)

func aofConfig(t *testing.T) server.Config {
	t.Helper()
	return server.Config{AOFPath: filepath.Join(t.TempDir(), "appendonly.aof"), Fsync: aof.Always}
}

// fillEverything writes one key of every type, plus a transaction and an expiry.
func fillEverything(t *testing.T, rdb *redis.Client) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(rdb.Set(ctx, "str", "value", 0).Err())
	must(rdb.Set(ctx, "ttl", "soon", time.Hour).Err())
	must(rdb.Set(ctx, "short", "gone", 50*time.Millisecond).Err())
	must(rdb.Incr(ctx, "counter").Err())
	must(rdb.IncrBy(ctx, "counter", 9).Err())
	must(rdb.RPush(ctx, "list", "a", "b", "c").Err())
	must(rdb.LPop(ctx, "list").Err())
	must(rdb.HSet(ctx, "hash", "f1", "v1", "f2", "v2").Err())
	must(rdb.SAdd(ctx, "set", "x", "y", "z").Err())
	must(rdb.SPopN(ctx, "set", 1).Err())
	must(rdb.ZAdd(ctx, "zset", redis.Z{Score: 1.5, Member: "a"}, redis.Z{Score: 2, Member: "b"}).Err())
	must(rdb.ZIncrBy(ctx, "zset", 10, "a").Err())
	must(rdb.Set(ctx, "deleted", "x", 0).Err())
	must(rdb.Del(ctx, "deleted").Err())
	_, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, "tx1", "1", 0)
		p.Set(ctx, "tx2", "2", 0)
		return nil
	})
	must(err)
	time.Sleep(100 * time.Millisecond) // let "short" expire
}

func checkEverything(t *testing.T, rdb *redis.Client) {
	t.Helper()
	if got, _ := rdb.Get(ctx, "str").Result(); got != "value" {
		t.Errorf("str = %q", got)
	}
	if ttl, _ := rdb.TTL(ctx, "ttl").Result(); ttl < 59*time.Minute || ttl > time.Hour {
		t.Errorf("ttl survived as %v", ttl)
	}
	if n, _ := rdb.Exists(ctx, "short", "deleted").Result(); n != 0 {
		t.Errorf("expired and deleted keys came back (%d)", n)
	}
	if got, _ := rdb.Get(ctx, "counter").Int(); got != 10 {
		t.Errorf("counter = %d", got)
	}
	assertList(t, rdb, "list", "b", "c")
	if h, _ := rdb.HGetAll(ctx, "hash").Result(); len(h) != 2 || h["f2"] != "v2" {
		t.Errorf("hash = %v", h)
	}
	if n, _ := rdb.SCard(ctx, "set").Result(); n != 2 {
		t.Errorf("SPOP must replay as the same removal, set has %d members", n)
	}
	if s, _ := rdb.ZScore(ctx, "zset", "a").Result(); s != 11.5 {
		t.Errorf("zset a = %v, want 11.5 (ZINCRBY must not apply twice)", s)
	}
	if got, _ := rdb.MGet(ctx, "tx1", "tx2").Result(); got[0] != "1" || got[1] != "2" {
		t.Errorf("transaction = %v", got)
	}
}

func TestAOFSurvivesRestart(t *testing.T) {
	for _, policy := range []aof.Policy{aof.Always, aof.EverySec, aof.Never} {
		t.Run(string(policy), func(t *testing.T) {
			cfg := aofConfig(t)
			cfg.Fsync = policy

			first := start(t, cfg)
			fillEverything(t, first.client(t))
			if err := first.stop(); err != nil {
				t.Fatal(err)
			}

			second := start(t, cfg)
			checkEverything(t, second.client(t))
		})
	}
}

func TestAOFRewriteKeepsTheDataset(t *testing.T) {
	cfg := aofConfig(t)
	first := start(t, cfg)
	rdb := first.client(t)
	fillEverything(t, rdb)
	for range 500 { // history that a rewrite throws away
		if err := rdb.Incr(ctx, "churn").Err(); err != nil {
			t.Fatal(err)
		}
	}
	before := fileSize(t, cfg.AOFPath)
	if err := rdb.BgRewriteAOF(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	after := fileSize(t, cfg.AOFPath)
	if after >= before/2 {
		t.Fatalf("rewrite left %d bytes of %d", after, before)
	}
	if err := rdb.Set(ctx, "after-rewrite", "kept", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := first.stop(); err != nil {
		t.Fatal(err)
	}

	second := start(t, cfg)
	rdb2 := second.client(t)
	checkEverything(t, rdb2)
	if got, _ := rdb2.Get(ctx, "churn").Int(); got != 500 {
		t.Errorf("churn = %d", got)
	}
	if got, _ := rdb2.Get(ctx, "after-rewrite").Result(); got != "kept" {
		t.Errorf("a write after the rewrite was lost: %q", got)
	}
}

func TestAOFAutomaticRewrite(t *testing.T) {
	cfg := aofConfig(t)
	cfg.RewriteMinSize = 2000
	cfg.RewritePercent = 50
	cfg.SweepInterval = 10 * time.Millisecond
	rdb := start(t, cfg).client(t)
	for range 400 {
		if err := rdb.Set(ctx, "k", strings.Repeat("v", 20), 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	// Without rewrites the file would hold all 400 commands (about 19 KB).
	eventually(t, "the log to be rewritten", func() bool {
		return fileSize(t, cfg.AOFPath) < 2500
	})
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

func TestAOFTornTailIsDropped(t *testing.T) {
	cfg := aofConfig(t)
	first := start(t, cfg)
	if err := first.client(t).Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := first.stop(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(cfg.AOFPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(resp.AppendCommand(nil, "SET", "half", "written")[:15]); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rdb := start(t, cfg).client(t)
	if got, _ := rdb.Get(ctx, "k").Result(); got != "v" {
		t.Fatalf("complete commands must replay, got %q", got)
	}
	if n, _ := rdb.Exists(ctx, "half").Result(); n != 0 {
		t.Fatal("a half-written command must not replay")
	}
	if err := rdb.Set(ctx, "next", "ok", 0).Err(); err != nil {
		t.Fatal(err)
	}
}

func TestAOFDroppedWhenCutInsideATransaction(t *testing.T) {
	cfg := aofConfig(t)
	var log []byte
	log = resp.AppendCommand(log, "SET", "before", "1")
	log = resp.AppendCommand(log, "MULTI")
	log = resp.AppendCommand(log, "SET", "inside", "2")
	if err := os.WriteFile(cfg.AOFPath, log, 0o644); err != nil {
		t.Fatal(err)
	}
	inst := start(t, cfg)
	rdb := inst.client(t)
	if n, _ := rdb.Exists(ctx, "before").Result(); n != 1 {
		t.Fatal("commands before the transaction must replay")
	}
	if n, _ := rdb.Exists(ctx, "inside").Result(); n != 0 {
		t.Fatal("a transaction with no EXEC never committed")
	}
	if err := rdb.Set(ctx, "later", "3", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := inst.stop(); err != nil {
		t.Fatal(err)
	}
	// Had the dangling MULTI stayed in the file, "later" would be swallowed by it.
	rdb2 := start(t, cfg).client(t)
	if n, _ := rdb2.Exists(ctx, "later").Result(); n != 1 {
		t.Fatal("a write after the dropped transaction was lost on the next start")
	}
}

func TestAOFWithUnknownCommandRefusesToStart(t *testing.T) {
	cfg := aofConfig(t)
	if err := os.WriteFile(cfg.AOFPath, resp.AppendCommand(nil, "FROBNICATE", "x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := server.New(cfg); err == nil {
		t.Fatal("a log with a command we do not know is damaged: starting would lose data")
	}
}

func TestGracefulShutdown(t *testing.T) {
	cfg := aofConfig(t)
	cfg.Fsync = aof.Never // only a clean close syncs the file
	inst := start(t, cfg)
	rdb := inst.client(t)

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			c := inst.client(t)
			for j := 0; ; j++ {
				if err := c.Set(ctx, "w"+string(rune('a'+i)), j, 0).Err(); err != nil {
					return // the server went away
				}
			}
		})
	}
	if err := rdb.Set(ctx, "before", "stop", 0).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)

	begin := time.Now()
	if err := inst.stop(); err != nil {
		t.Fatalf("Serve must return nil after a clean shutdown, got %v", err)
	}
	if d := time.Since(begin); d > 3*time.Second {
		t.Fatalf("shutdown took %v", d)
	}
	wg.Wait() // every client noticed the closed connection

	if _, err := net.DialTimeout("tcp", inst.addr, 200*time.Millisecond); err == nil {
		t.Fatal("the listener must be closed")
	}
	after := start(t, server.Config{AOFPath: cfg.AOFPath})
	if got, _ := after.client(t).Get(ctx, "before").Result(); got != "stop" {
		t.Fatalf("an acknowledged write was lost across shutdown: %q", got)
	}
}

// rawConn talks to the server without a client library, to see exact bytes.
type rawConn struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dialRaw(t *testing.T, addr string) *rawConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &rawConn{t: t, c: c, r: bufio.NewReader(c)}
}

func (r *rawConn) send(s string) {
	r.t.Helper()
	if _, err := r.c.Write([]byte(s)); err != nil {
		r.t.Fatal(err)
	}
}

// line reads one reply line without its CRLF.
func (r *rawConn) line() string {
	r.t.Helper()
	if err := r.c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		r.t.Fatal(err)
	}
	s, err := r.r.ReadString('\n')
	if err != nil {
		r.t.Fatalf("read: %v (got %q)", err, s)
	}
	return strings.TrimSuffix(s, "\r\n")
}

func TestRawProtocol(t *testing.T) {
	inst := start(t, server.Config{})
	r := dialRaw(t, inst.addr)

	r.send("PING\r\n") // inline, as typed into telnet
	if got := r.line(); got != "+PONG" {
		t.Fatalf("inline ping: %q", got)
	}
	r.send("*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n")
	if a, b := r.line(), r.line(); a != "$5" || b != "hello" {
		t.Fatalf("echo: %q %q", a, b)
	}
	r.send("*1\r\n$4\r\nNOPE\r\n")
	if got := r.line(); got != "-ERR unknown command 'NOPE'" {
		t.Fatalf("unknown command: %q", got)
	}
	r.send("*1\r\n$3\r\nGET\r\n")
	if got := r.line(); got != "-ERR wrong number of arguments for 'get' command" {
		t.Fatalf("arity: %q", got)
	}
	// The connection is still usable after command errors.
	r.send("PING\r\n")
	if got := r.line(); got != "+PONG" {
		t.Fatalf("after errors: %q", got)
	}

	// A pipelined batch in one write, and a command split across writes.
	r.send("PING\r\nPING\r\n*1\r\n$4\r\nPI")
	r.line()
	r.line()
	r.send("NG\r\n")
	if got := r.line(); got != "+PONG" {
		t.Fatalf("split command: %q", got)
	}

	// Garbage ends the connection with an error.
	r.send("*1\r\n$abc\r\n")
	if got := r.line(); !strings.HasPrefix(got, "-ERR Protocol error") {
		t.Fatalf("protocol error: %q", got)
	}
	if _, err := r.r.ReadByte(); err == nil {
		t.Fatal("the server must close a connection that broke the protocol")
	}
}

func TestQuit(t *testing.T) {
	r := dialRaw(t, start(t, server.Config{}).addr)
	r.send("QUIT\r\n")
	if got := r.line(); got != "+OK" {
		t.Fatalf("quit: %q", got)
	}
	if _, err := r.r.ReadByte(); err == nil {
		t.Fatal("QUIT must close the connection")
	}
}

func TestSubscribedConnectionRefusesOtherCommands(t *testing.T) {
	r := dialRaw(t, start(t, server.Config{}).addr)
	r.send("SUBSCRIBE ch\r\n")
	for _, want := range []string{"*3", "$9", "subscribe", "$2", "ch", ":1"} {
		if got := r.line(); got != want {
			t.Fatalf("subscribe reply: got %q want %q", got, want)
		}
	}
	r.send("GET k\r\n")
	if got := r.line(); !strings.HasPrefix(got, "-ERR Can't execute 'get'") {
		t.Fatalf("got %q", got)
	}
	r.send("PING\r\n")
	for _, want := range []string{"*2", "$4", "pong", "$0", ""} {
		if got := r.line(); got != want {
			t.Fatalf("ping in subscribe mode: got %q want %q", got, want)
		}
	}
}

func TestLargeValuesAndBinarySafety(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	big := strings.Repeat("0123456789abcdef", 1<<16) // 1 MiB
	if err := rdb.Set(ctx, "big", big, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got, _ := rdb.Get(ctx, "big").Result(); got != big {
		t.Fatalf("1 MiB value came back with length %d", len(got))
	}
	bin := "a\x00b\r\nc\xff"
	if err := rdb.Set(ctx, "bin", bin, 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got, _ := rdb.Get(ctx, "bin").Result(); got != bin {
		t.Fatalf("binary value came back as %q", got)
	}
}
