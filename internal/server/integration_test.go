package server_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/sandeep2194/goredis/internal/server"
)

// instance is a running server on a random local port.
type instance struct {
	addr string
	stop func() error
}

func start(t *testing.T, cfg server.Config) *instance {
	t.Helper()
	srv, err := server.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	var once sync.Once
	var stopErr error
	inst := &instance{addr: l.Addr().String()}
	inst.stop = func() error {
		once.Do(func() {
			cancel()
			select {
			case stopErr = <-done:
			case <-time.After(10 * time.Second):
				stopErr = errors.New("server did not stop within 10s")
			}
		})
		return stopErr
	}
	t.Cleanup(func() {
		if err := inst.stop(); err != nil {
			t.Errorf("server stop: %v", err)
		}
	})
	return inst
}

func (i *instance) client(t *testing.T) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: i.addr, Protocol: 2})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

var ctx = context.Background()

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestHandshakeAndPing(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	if got, err := rdb.Ping(ctx).Result(); err != nil || got != "PONG" {
		t.Fatalf("ping: %q %v", got, err)
	}
	if got, err := rdb.Echo(ctx, "hi").Result(); err != nil || got != "hi" {
		t.Fatalf("echo: %q %v", got, err)
	}
}

func TestDefaultProtocolFallsBackToRESP2(t *testing.T) {
	inst := start(t, server.Config{})
	rdb := redis.NewClient(&redis.Options{Addr: inst.addr}) // asks for RESP3 first
	defer rdb.Close()
	if err := rdb.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatalf("a client that tries HELLO 3 must still work: %v", err)
	}
}

func TestStrings(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)

	if err := rdb.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if got, _ := rdb.Get(ctx, "k").Result(); got != "v" {
		t.Fatalf("get %q", got)
	}
	if _, err := rdb.Get(ctx, "missing").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("missing key: %v", err)
	}
	if ok, _ := rdb.SetNX(ctx, "k", "other", 0).Result(); ok {
		t.Fatal("SETNX on an existing key must fail")
	}
	if ok, _ := rdb.SetXX(ctx, "absent", "x", 0).Result(); ok {
		t.Fatal("SETXX on a missing key must fail")
	}
	old, err := rdb.SetArgs(ctx, "k", "v2", redis.SetArgs{Get: true}).Result()
	if err != nil || old != "v" {
		t.Fatalf("SET GET: %q %v", old, err)
	}
	if n, _ := rdb.Append(ctx, "k", "!").Result(); n != 3 {
		t.Fatalf("append len %d", n)
	}
	if n, _ := rdb.StrLen(ctx, "k").Result(); n != 3 {
		t.Fatalf("strlen %d", n)
	}

	if n, _ := rdb.Incr(ctx, "n").Result(); n != 1 {
		t.Fatalf("incr %d", n)
	}
	if n, _ := rdb.IncrBy(ctx, "n", 41).Result(); n != 42 {
		t.Fatalf("incrby %d", n)
	}
	if n, _ := rdb.DecrBy(ctx, "n", 2).Result(); n != 40 {
		t.Fatalf("decrby %d", n)
	}
	if err := rdb.Set(ctx, "text", "abc", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Incr(ctx, "text").Err(); err == nil {
		t.Fatal("INCR on a non-number must fail")
	}
	if err := rdb.Set(ctx, "max", "9223372036854775807", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Incr(ctx, "max").Err(); err == nil {
		t.Fatal("INCR past int64 must fail, not wrap")
	}

	if err := rdb.MSet(ctx, "a", "1", "b", "2").Err(); err != nil {
		t.Fatal(err)
	}
	vals, err := rdb.MGet(ctx, "a", "nope", "b").Result()
	if err != nil || len(vals) != 3 || vals[0] != "1" || vals[1] != nil || vals[2] != "2" {
		t.Fatalf("mget %v %v", vals, err)
	}
	if got, _ := rdb.GetDel(ctx, "a").Result(); got != "1" {
		t.Fatalf("getdel %q", got)
	}
	if n, _ := rdb.Exists(ctx, "a").Result(); n != 0 {
		t.Fatal("GETDEL must remove the key")
	}
}

func TestKeys(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	for _, k := range []string{"user:1", "user:2", "post:1"} {
		if err := rdb.Set(ctx, k, "x", 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	keys, _ := rdb.Keys(ctx, "user:*").Result()
	if len(keys) != 2 {
		t.Fatalf("keys %v", keys)
	}
	if n, _ := rdb.Del(ctx, "user:1", "user:2", "ghost").Result(); n != 2 {
		t.Fatalf("del %d", n)
	}
	if n, _ := rdb.Exists(ctx, "post:1", "post:1").Result(); n != 2 {
		t.Fatalf("EXISTS counts a repeated key twice, got %d", n)
	}
	if err := rdb.Rename(ctx, "post:1", "post:2").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Rename(ctx, "ghost", "x").Err(); err == nil {
		t.Fatal("RENAME of a missing key must fail")
	}
	if kind, _ := rdb.Type(ctx, "post:2").Result(); kind != "string" {
		t.Fatalf("type %q", kind)
	}
	if kind, _ := rdb.Type(ctx, "ghost").Result(); kind != "none" {
		t.Fatalf("type %q", kind)
	}
	if n, _ := rdb.DBSize(ctx).Result(); n != 1 {
		t.Fatalf("dbsize %d", n)
	}
	if err := rdb.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if n, _ := rdb.DBSize(ctx).Result(); n != 0 {
		t.Fatalf("dbsize after flush %d", n)
	}
}

func TestWrongType(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	rdb.RPush(ctx, "list", "a")
	for name, err := range map[string]error{
		"GET on a list":  rdb.Get(ctx, "list").Err(),
		"HSET on a list": rdb.HSet(ctx, "list", "f", "v").Err(),
		"SADD on a list": rdb.SAdd(ctx, "list", "m").Err(),
		"ZADD on a list": rdb.ZAdd(ctx, "list", redis.Z{Score: 1, Member: "m"}).Err(),
	} {
		if err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
			t.Errorf("%s: want WRONGTYPE, got %v", name, err)
		}
	}
	rdb.Set(ctx, "str", "v", 0)
	if err := rdb.LPush(ctx, "str", "x").Err(); err == nil {
		t.Error("LPUSH on a string must fail")
	}
	// SET overwrites any type.
	if err := rdb.Set(ctx, "list", "now a string", 0).Err(); err != nil {
		t.Errorf("SET over a list: %v", err)
	}
}

func TestExpiryLazy(t *testing.T) {
	inst := start(t, server.Config{SweepInterval: time.Hour}) // sweeper effectively off
	rdb := inst.client(t)
	rdb.Set(ctx, "k", "v", 80*time.Millisecond)
	if ttl, _ := rdb.PTTL(ctx, "k").Result(); ttl <= 0 || ttl > 80*time.Millisecond {
		t.Fatalf("pttl %v", ttl)
	}
	time.Sleep(120 * time.Millisecond)
	if _, err := rdb.Get(ctx, "k").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("an expired key must read as missing, got %v", err)
	}
	if ttl, _ := rdb.TTL(ctx, "k").Result(); ttl != -2 {
		t.Fatalf("ttl of a missing key: %v", ttl)
	}
}

func TestExpiryActiveSweeperRemovesUnreadKeys(t *testing.T) {
	rdb := start(t, server.Config{SweepInterval: 10 * time.Millisecond}).client(t)
	pipe := rdb.Pipeline()
	for i := range 200 {
		pipe.Set(ctx, "k"+string(rune('a'+i%26))+string(rune('a'+i/26)), "v", 30*time.Millisecond)
	}
	pipe.Set(ctx, "forever", "v", 0)
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	// Nothing reads the expiring keys: only the sweeper can remove them.
	eventually(t, "the sweeper to remove 200 expired keys", func() bool {
		n, _ := rdb.DBSize(ctx).Result()
		return n == 1
	})
}

func TestExpireCommands(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	rdb.Set(ctx, "k", "v", 0)
	if ttl, _ := rdb.TTL(ctx, "k").Result(); ttl != -1 {
		t.Fatalf("ttl without expiry: %v", ttl)
	}
	if ok, _ := rdb.Expire(ctx, "k", 100*time.Second).Result(); !ok {
		t.Fatal("expire")
	}
	if ttl, _ := rdb.TTL(ctx, "k").Result(); ttl < 99*time.Second || ttl > 100*time.Second {
		t.Fatalf("ttl %v", ttl)
	}
	if ok, _ := rdb.Persist(ctx, "k").Result(); !ok {
		t.Fatal("persist")
	}
	if ok, _ := rdb.PExpireAt(ctx, "k", time.Now().Add(-time.Second)).Result(); !ok {
		t.Fatal("pexpireat")
	}
	if n, _ := rdb.Exists(ctx, "k").Result(); n != 0 {
		t.Fatal("an expiry in the past must remove the key at once")
	}
	if ok, _ := rdb.Expire(ctx, "ghost", time.Second).Result(); ok {
		t.Fatal("expire on a missing key")
	}
	rdb.Set(ctx, "k", "v", time.Hour)
	rdb.Set(ctx, "k", "w", 0)
	if ttl, _ := rdb.TTL(ctx, "k").Result(); ttl != -1 {
		t.Fatalf("a plain SET must clear the expiry, ttl %v", ttl)
	}
	rdb.Set(ctx, "k", "v", time.Hour)
	if err := rdb.SetArgs(ctx, "k", "w", redis.SetArgs{KeepTTL: true}).Err(); err != nil {
		t.Fatal(err)
	}
	if ttl, _ := rdb.TTL(ctx, "k").Result(); ttl <= 0 {
		t.Fatalf("KEEPTTL must keep the expiry, ttl %v", ttl)
	}
}

func TestLists(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	if n, _ := rdb.RPush(ctx, "l", "a", "b", "c").Result(); n != 3 {
		t.Fatalf("rpush %d", n)
	}
	if n, _ := rdb.LPush(ctx, "l", "y", "z").Result(); n != 5 {
		t.Fatalf("lpush %d", n)
	}
	assertList(t, rdb, "l", "z", "y", "a", "b", "c")
	if got, _ := rdb.LRange(ctx, "l", -2, -1).Result(); len(got) != 2 || got[0] != "b" {
		t.Fatalf("negative range %v", got)
	}
	if got, _ := rdb.LRange(ctx, "l", 10, 20).Result(); len(got) != 0 {
		t.Fatalf("range past the end %v", got)
	}
	if got, _ := rdb.LIndex(ctx, "l", -1).Result(); got != "c" {
		t.Fatalf("lindex %q", got)
	}
	if err := rdb.LSet(ctx, "l", 1, "Y").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.LSet(ctx, "l", 99, "x").Err(); err == nil {
		t.Fatal("LSET out of range must fail")
	}
	if got, _ := rdb.LPop(ctx, "l").Result(); got != "z" {
		t.Fatalf("lpop %q", got)
	}
	if got, _ := rdb.RPopCount(ctx, "l", 2).Result(); len(got) != 2 || got[0] != "c" || got[1] != "b" {
		t.Fatalf("rpop count %v", got)
	}
	if err := rdb.LTrim(ctx, "l", 0, 0).Err(); err != nil {
		t.Fatal(err)
	}
	assertList(t, rdb, "l", "Y")
	rdb.LPop(ctx, "l")
	if n, _ := rdb.Exists(ctx, "l").Result(); n != 0 {
		t.Fatal("a list popped empty must disappear")
	}
	if _, err := rdb.LPop(ctx, "l").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("pop from a missing list: %v", err)
	}
}

func assertList(t *testing.T, rdb *redis.Client, key string, want ...string) {
	t.Helper()
	got, err := rdb.LRange(ctx, key, 0, -1).Result()
	if err != nil || len(got) != len(want) {
		t.Fatalf("%s = %v (err %v), want %v", key, got, err, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s = %v, want %v", key, got, want)
		}
	}
}

func TestHashes(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	if n, _ := rdb.HSet(ctx, "h", "a", "1", "b", "2").Result(); n != 2 {
		t.Fatalf("hset %d", n)
	}
	if n, _ := rdb.HSet(ctx, "h", "a", "9", "c", "3").Result(); n != 1 {
		t.Fatalf("hset counts only new fields, got %d", n)
	}
	if got, _ := rdb.HGet(ctx, "h", "a").Result(); got != "9" {
		t.Fatalf("hget %q", got)
	}
	all, _ := rdb.HGetAll(ctx, "h").Result()
	if len(all) != 3 || all["b"] != "2" || all["c"] != "3" {
		t.Fatalf("hgetall %v", all)
	}
	if n, _ := rdb.HIncrBy(ctx, "h", "n", 5).Result(); n != 5 {
		t.Fatalf("hincrby %d", n)
	}
	if err := rdb.HIncrBy(ctx, "h", "a", 1).Err(); err != nil {
		t.Fatalf("a=9 is a number: %v", err)
	}
	if ok, _ := rdb.HSetNX(ctx, "h", "a", "x").Result(); ok {
		t.Fatal("HSETNX on an existing field")
	}
	vals, _ := rdb.HMGet(ctx, "h", "a", "zz").Result()
	if len(vals) != 2 || vals[0] != "10" || vals[1] != nil {
		t.Fatalf("hmget %v", vals)
	}
	if n, _ := rdb.HDel(ctx, "h", "a", "b", "c", "n", "ghost").Result(); n != 4 {
		t.Fatalf("hdel %d", n)
	}
	if n, _ := rdb.Exists(ctx, "h").Result(); n != 0 {
		t.Fatal("a hash with no fields must disappear")
	}
}

func TestSets(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	if n, _ := rdb.SAdd(ctx, "a", "1", "2", "3", "3").Result(); n != 3 {
		t.Fatalf("sadd %d", n)
	}
	rdb.SAdd(ctx, "b", "3", "4")
	if ok, _ := rdb.SIsMember(ctx, "a", "2").Result(); !ok {
		t.Fatal("sismember")
	}
	if n, _ := rdb.SCard(ctx, "a").Result(); n != 3 {
		t.Fatalf("scard %d", n)
	}
	inter, _ := rdb.SInter(ctx, "a", "b").Result()
	if len(inter) != 1 || inter[0] != "3" {
		t.Fatalf("sinter %v", inter)
	}
	union, _ := rdb.SUnion(ctx, "a", "b", "missing").Result()
	if len(union) != 4 {
		t.Fatalf("sunion %v", union)
	}
	diff, _ := rdb.SDiff(ctx, "a", "b").Result()
	if len(diff) != 2 {
		t.Fatalf("sdiff %v", diff)
	}
	if n, _ := rdb.SRem(ctx, "a", "1", "ghost").Result(); n != 1 {
		t.Fatalf("srem %d", n)
	}
	popped, err := rdb.SPopN(ctx, "a", 10).Result()
	if err != nil || len(popped) != 2 {
		t.Fatalf("spop %v %v", popped, err)
	}
	if n, _ := rdb.Exists(ctx, "a").Result(); n != 0 {
		t.Fatal("a set popped empty must disappear")
	}
}

func TestSortedSets(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	n, err := rdb.ZAdd(ctx, "z",
		redis.Z{Score: 3, Member: "c"}, redis.Z{Score: 1, Member: "a"}, redis.Z{Score: 2, Member: "b"}, redis.Z{Score: 2, Member: "bb"},
	).Result()
	if err != nil || n != 4 {
		t.Fatalf("zadd %d %v", n, err)
	}
	got, _ := rdb.ZRangeWithScores(ctx, "z", 0, -1).Result()
	order := ""
	for _, m := range got {
		order += m.Member.(string)
	}
	if order != "abbbc" {
		t.Fatalf("order %q, want ties broken by name", order)
	}
	rev, _ := rdb.ZRevRange(ctx, "z", 0, 1).Result()
	if len(rev) != 2 || rev[0] != "c" || rev[1] != "bb" {
		t.Fatalf("zrevrange %v", rev)
	}
	if s, _ := rdb.ZScore(ctx, "z", "b").Result(); s != 2 {
		t.Fatalf("zscore %v", s)
	}
	if r, _ := rdb.ZRank(ctx, "z", "c").Result(); r != 3 {
		t.Fatalf("zrank %d", r)
	}
	if r, _ := rdb.ZRevRank(ctx, "z", "c").Result(); r != 0 {
		t.Fatalf("zrevrank %d", r)
	}
	if s, _ := rdb.ZIncrBy(ctx, "z", 1.5, "a").Result(); s != 2.5 {
		t.Fatalf("zincrby %v", s)
	}
	byScore, _ := rdb.ZRangeByScore(ctx, "z", &redis.ZRangeBy{Min: "(2", Max: "+inf"}).Result()
	if len(byScore) != 2 || byScore[0] != "a" || byScore[1] != "c" {
		t.Fatalf("zrangebyscore %v", byScore)
	}
	if n, _ := rdb.ZCount(ctx, "z", "2", "3").Result(); n != 4 {
		t.Fatalf("zcount %d", n)
	}
	limited, _ := rdb.ZRangeByScore(ctx, "z", &redis.ZRangeBy{Min: "-inf", Max: "+inf", Offset: 1, Count: 2}).Result()
	if len(limited) != 2 || limited[0] != "bb" {
		t.Fatalf("limit %v", limited)
	}
	if n, _ := rdb.ZAddNX(ctx, "z", redis.Z{Score: 100, Member: "a"}).Result(); n != 0 {
		t.Fatal("ZADD NX must not touch an existing member")
	}
	if n, _ := rdb.ZRem(ctx, "z", "a", "b", "bb", "c", "ghost").Result(); n != 4 {
		t.Fatalf("zrem %d", n)
	}
	if n, _ := rdb.Exists(ctx, "z").Result(); n != 0 {
		t.Fatal("an empty sorted set must disappear")
	}
	if err := rdb.ZAdd(ctx, "z", redis.Z{Score: 1, Member: "m"}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Do(ctx, "ZADD", "z", "nan", "m").Err(); err == nil {
		t.Fatal("a NaN score must be refused")
	}
	if err := rdb.Do(ctx, "ZADD", "z", "1", "x", "oops", "y").Err(); err == nil {
		t.Fatal("a bad score must be refused")
	}
	if n, _ := rdb.ZCard(ctx, "z").Result(); n != 1 {
		t.Fatalf("a refused ZADD must change nothing, card %d", n)
	}
}

func TestPipelining(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	pipe := rdb.Pipeline()
	const n = 2000
	cmds := make([]*redis.IntCmd, n)
	for i := range n {
		cmds[i] = pipe.Incr(ctx, "counter")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	for i, c := range cmds {
		if c.Val() != int64(i+1) {
			t.Fatalf("reply %d = %d: pipelined replies must keep their order", i, c.Val())
		}
	}
}

func TestTransactions(t *testing.T) {
	inst := start(t, server.Config{})
	rdb := inst.client(t)

	var get *redis.StringCmd
	_, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, "a", "1", 0)
		p.Incr(ctx, "a")
		get = p.Get(ctx, "a")
		return nil
	})
	if err != nil || get.Val() != "2" {
		t.Fatalf("tx: %v %q", err, get.Val())
	}

	// A command that fails at run time does not stop the others.
	rdb.Set(ctx, "str", "x", 0)
	var okSet *redis.StatusCmd
	_, err = rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LPush(ctx, "str", "boom")
		okSet = p.Set(ctx, "after", "ran", 0)
		return nil
	})
	if err == nil {
		t.Fatal("the failing command's error must come back")
	}
	if okSet.Err() != nil {
		t.Fatalf("the command after the failure must run: %v", okSet.Err())
	}

	// A command that does not parse aborts the whole transaction.
	r := dialRaw(t, inst.addr)
	for _, step := range []struct{ send, want string }{
		{"MULTI\r\n", "+OK"},
		{"SET never 1\r\n", "+QUEUED"},
		{"NOSUCHCOMMAND\r\n", "-ERR unknown command 'NOSUCHCOMMAND'"},
		{"EXEC\r\n", "-EXECABORT Transaction discarded because of previous errors."},
		{"MULTI\r\n", "+OK"},
		{"SET discarded 1\r\n", "+QUEUED"},
		{"DISCARD\r\n", "+OK"},
		{"EXEC\r\n", "-ERR EXEC without MULTI"},
		{"MULTI\r\n", "+OK"},
		{"MULTI\r\n", "-ERR MULTI calls can not be nested"},
		{"DISCARD\r\n", "+OK"},
	} {
		r.send(step.send)
		if got := r.line(); got != step.want {
			t.Fatalf("%q: got %q, want %q", step.send, got, step.want)
		}
	}
	if n, _ := rdb.Exists(ctx, "never", "discarded").Result(); n != 0 {
		t.Fatal("an aborted or discarded transaction must not run")
	}
}

// TestTransactionsAreAtomic has writers bump two counters inside one
// transaction while readers read both inside another. If a transaction could
// be seen half done, a reader would see the counters differ.
func TestTransactionsAreAtomic(t *testing.T) {
	inst := start(t, server.Config{})
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var bad sync.Once
	mismatch := make(chan [2]string, 1)

	for range 4 {
		wg.Go(func() {
			rdb := inst.client(t)
			for range 300 {
				_, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
					p.Incr(ctx, "x")
					p.Incr(ctx, "y")
					return nil
				})
				if err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	var readers sync.WaitGroup
	for range 2 {
		readers.Go(func() {
			rdb := inst.client(t)
			for {
				select {
				case <-stop:
					return
				default:
				}
				var x, y *redis.StringCmd
				_, err := rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
					x, y = p.Get(ctx, "x"), p.Get(ctx, "y")
					return nil
				})
				if err != nil && !errors.Is(err, redis.Nil) {
					t.Error(err)
					return
				}
				if x.Val() != y.Val() {
					bad.Do(func() { mismatch <- [2]string{x.Val(), y.Val()} })
					return
				}
			}
		})
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	select {
	case m := <-mismatch:
		t.Fatalf("a reader saw a half-applied transaction: x=%s y=%s", m[0], m[1])
	default:
	}
}

func TestConcurrentClients(t *testing.T) {
	inst := start(t, server.Config{})
	const clients, perClient = 40, 250
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			rdb := inst.client(t)
			for range perClient {
				if err := rdb.Incr(ctx, "total").Err(); err != nil {
					t.Error(err)
					return
				}
				if err := rdb.LPush(ctx, "queue", "x").Err(); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	rdb := inst.client(t)
	if got, _ := rdb.Get(ctx, "total").Int(); got != clients*perClient {
		t.Fatalf("lost updates: total %d, want %d", got, clients*perClient)
	}
	if n, _ := rdb.LLen(ctx, "queue").Result(); n != clients*perClient {
		t.Fatalf("queue length %d", n)
	}
}

func TestPubSub(t *testing.T) {
	inst := start(t, server.Config{})
	pub := inst.client(t)
	sub := inst.client(t)

	ps := sub.Subscribe(ctx, "news")
	defer ps.Close()
	if _, err := ps.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	pps := sub.PSubscribe(ctx, "sport.*")
	defer pps.Close()
	if _, err := pps.Receive(ctx); err != nil {
		t.Fatal(err)
	}

	if n, _ := pub.Publish(ctx, "news", "hello").Result(); n != 1 {
		t.Fatalf("receivers %d", n)
	}
	if n, _ := pub.Publish(ctx, "sport.golf", "birdie").Result(); n != 1 {
		t.Fatalf("pattern receivers %d", n)
	}
	if n, _ := pub.Publish(ctx, "nobody", "x").Result(); n != 0 {
		t.Fatalf("receivers %d", n)
	}

	rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	msg, err := ps.ReceiveMessage(rctx)
	if err != nil || msg.Channel != "news" || msg.Payload != "hello" {
		t.Fatalf("message %+v %v", msg, err)
	}
	pmsg, err := pps.ReceiveMessage(rctx)
	if err != nil || pmsg.Pattern != "sport.*" || pmsg.Channel != "sport.golf" || pmsg.Payload != "birdie" {
		t.Fatalf("pattern message %+v %v", pmsg, err)
	}

	if err := ps.Unsubscribe(ctx, "news"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the unsubscribe to take effect", func() bool {
		n, _ := pub.Publish(ctx, "news", "again").Result()
		return n == 0
	})
}

func TestSubscriberLeavingIsForgotten(t *testing.T) {
	inst := start(t, server.Config{})
	pub := inst.client(t)
	ps := inst.client(t).Subscribe(ctx, "ch")
	if _, err := ps.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	if n, _ := pub.Publish(ctx, "ch", "x").Result(); n != 1 {
		t.Fatalf("receivers %d", n)
	}
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the closed subscriber to be dropped", func() bool {
		n, _ := pub.Publish(ctx, "ch", "x").Result()
		return n == 0
	})
}

func TestInfo(t *testing.T) {
	rdb := start(t, server.Config{}).client(t)
	rdb.Set(ctx, "k", "v", time.Hour)
	info, err := rdb.Info(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"redis_version:", "connected_clients:", "db0:keys=1,expires=1"} {
		if !strings.Contains(info, want) {
			t.Errorf("INFO lacks %q:\n%s", want, info)
		}
	}
}
