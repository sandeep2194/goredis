# goredis

A Redis-compatible server written in Go, using only the standard library (go-redis is a test dependency).
It speaks RESP2, so `redis-cli`, `redis-benchmark` and client libraries such as go-redis work against it unchanged.

- Strings, lists, hashes, sets and sorted sets, about 90 commands
- Key expiry, lazy and active (a sampling sweeper modelled on Redis')
- Append-only-file persistence with `always` / `everysec` / `no` fsync, replay on start and log rewriting
- Pipelining, `MULTI` / `EXEC` / `DISCARD`, pub/sub with patterns
- Concurrency-safe, tested with the race detector; graceful shutdown on SIGINT / SIGTERM

```
go run ./cmd/goredis -addr 127.0.0.1:6379 -aof appendonly.aof -fsync everysec
redis-cli -p 6379 set greeting hello
```

## Running

```
go build -o goredis ./cmd/goredis
./goredis -h
```

| flag | default | meaning |
|---|---|---|
| `-addr` | `127.0.0.1:6379` | listen address |
| `-aof` | *(off)* | append-only file; persistence is off when empty |
| `-fsync` | `everysec` | `always`, `everysec` or `no` |
| `-aof-rewrite-min-size` | 64 MiB | smallest file that triggers an automatic rewrite |
| `-aof-rewrite-percentage` | 100 | growth since the last rewrite that triggers one (negative: never) |
| `-sweep-interval` | 100 ms | how often expired keys are sampled |
| `-v` | off | debug logging |

`SIGINT` or `SIGTERM` stops the server gracefully: it stops accepting connections, lets each command in progress
finish and its reply be sent, then syncs and closes the log before exiting.

## Design

### One goroutine per connection, one lock for the data

Each connection gets a goroutine that parses commands, runs them and writes replies. Execution is serialised by a
single mutex around the whole keyspace.

I considered the alternative Redis uses, a single-threaded event loop over `epoll`. In Go that means giving up the
runtime's netpoller and goroutine scheduler to rebuild them by hand, for a gain that only shows at very high
connection counts. A goroutine per connection is the idiomatic shape in Go, costs a few KB per client, and keeps
parsing and socket I/O parallel across cores. Only the (short) command execution is serialised, and that is what
gives the same guarantee Redis gets from being single-threaded:

- every command is atomic, and
- `MULTI` / `EXEC` is atomic and isolated, with no extra machinery: `EXEC` runs the queued commands while holding the lock.

The cost is that data-structure work does not scale across cores. Sharding the keyspace would, but then a
multi-key command or a transaction needs several locks taken in order, and the log needs a global order, which is
exactly the complexity the single lock avoids. Real Redis makes the same trade.

Replies are built in a per-connection buffer while the lock is held and written to the socket after it is released,
so a client that reads slowly can never stall the others. Replies are flushed just before the connection would
block on its next read, which answers a pipelined batch with one write and a lone command immediately.

### Data structures

| type | representation | notes |
|---|---|---|
| string | Go `string` | |
| list | ring-buffer deque | O(1) push and pop at both ends; `LINDEX` is O(1), `LRANGE` O(n) in the slice returned |
| hash | `map[string]string` | |
| set | `map[string]struct{}` | `SPOP` takes what map iteration yields first: random, not uniform |
| sorted set | skip list with spans + `map` of scores | O(log n) insert, remove, rank, range start and `ZCOUNT`; O(1) `ZSCORE` |

The skip list follows the one in Redis (level probability 1/4, spans on every link so a rank is the sum of the
spans walked), ordered by score and then by member name. It is checked against a sorted-slice model in a randomised
test with many tied scores.

Collections are never empty: the last `LPOP`, `SREM`, `HDEL` or `ZREM` removes the key, as in Redis.

### Expiry

An expiry is an absolute time in milliseconds stored with the key.

- **Lazy:** every lookup checks the key's deadline and removes the key if it is past.
- **Active:** lazy expiry alone never frees a key nobody reads again. A sweeper wakes every 100 ms and does what
  Redis does: sample 20 keys from those that have an expiry, remove the expired ones, and sample again while more
  than a quarter of the sample was expired (at most 16 rounds per tick, so the lock is never held long).
  The sample is whatever Go's randomised map iteration starts at.

`SET ... EX` and friends are logged with an absolute `PXAT`, and expiry removals are logged as `DEL`, so replaying
the log never depends on the clock at replay time.

### Persistence: append-only file

Every write command is appended to the log in the same RESP form clients send, and replayed on start through the
normal command path. A command is logged in a deterministic form where needed: `SPOP` logs the members it removed as
`SREM`, `INCR` logs the resulting value, `SET ... EX` logs an absolute time. A `MULTI`/`EXEC` block is logged as one
block, and replay applies it as a unit.

| `-fsync` | durability | cost |
|---|---|---|
| `always` | nothing acknowledged is lost | an `fsync` before the reply; concurrent writers share one (group commit) |
| `everysec` | up to about a second lost on a crash | a background `fsync` once a second |
| `no` | whatever the OS had not flushed | none |

**Crash recovery.** A crash during a write leaves a command cut off at the end of the file. On start it is
detected, dropped and the file truncated before it, and a transaction cut off before its `EXEC` is dropped whole.
Garbage in the *middle* of the file, or a command it does not know, is an error and the server refuses to
start rather than silently lose data.

**Rewriting.** The log grows with every write, including history that no longer matters (a counter incremented a
million times is a million lines). A rewrite writes the commands that rebuild the current dataset to a new file,
syncs it and renames it over the old one, so a crash at any moment leaves one complete file. It runs on
`BGREWRITEAOF`, and automatically once the file is at least `-aof-rewrite-min-size` and has grown by
`-aof-rewrite-percentage` since the last rewrite.

**Trade-off against Redis.** Redis forks a child that snapshots the dataset copy-on-write while the parent keeps
serving and buffers new writes. Go cannot fork a running runtime, so goredis does the rewrite while holding the data
lock: the server pauses for the length of the rewrite (about a second per few million keys). It is simple and
obviously correct; the next step would be a copy-on-write snapshot of the keyspace. Likewise the `everysec` fsync
runs under the log's lock, so a slow disk can stall writers, as it can in Redis.

There is no RDB snapshot format.

### Pub/sub

`SUBSCRIBE`, `PSUBSCRIBE` (glob patterns), their `UN` forms and `PUBLISH`. Publishing does not take the data lock.
Each subscriber has a bounded queue drained by its own goroutine; a subscriber that cannot keep up is disconnected
(like Redis' client-output-buffer limit) instead of making publishers wait.

### Protocol

RESP2 requests as arrays of bulk strings, and inline commands (so `telnet` and `nc` work). The parser bounds every
size before allocating (512 MiB per argument, 1M arguments; a large bulk string grows as its bytes arrive, so a
client that *claims* 500 MB and sends nothing costs nothing), is binary-safe, and is fuzzed.
`HELLO 3` answers `NOPROTO`, so clients fall back to RESP2.

## Supported commands

**Strings** `GET SET` (`EX PX EXAT PXAT NX XX GET KEEPTTL`) `SETNX SETEX PSETEX GETSET GETDEL APPEND STRLEN INCR DECR INCRBY DECRBY MGET MSET MSETNX`
**Keys** `DEL EXISTS EXPIRE PEXPIRE EXPIREAT PEXPIREAT TTL PTTL PERSIST TYPE KEYS RENAME DBSIZE FLUSHALL FLUSHDB`
**Lists** `LPUSH RPUSH LPOP RPOP` (with count) `LLEN LRANGE LINDEX LSET LTRIM`
**Hashes** `HSET HMSET HSETNX HGET HMGET HDEL HEXISTS HLEN HGETALL HKEYS HVALS HINCRBY`
**Sets** `SADD SREM SISMEMBER SMEMBERS SCARD SPOP SUNION SINTER SDIFF`
**Sorted sets** `ZADD` (`NX XX CH`) `ZINCRBY ZREM ZSCORE ZCARD ZRANK ZREVRANK ZRANGE ZREVRANGE ZRANGEBYSCORE ZREVRANGEBYSCORE ZCOUNT`
**Transactions** `MULTI EXEC DISCARD`
**Pub/sub** `SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE PUBLISH`
**Server** `PING ECHO QUIT SELECT` (0 only) `HELLO CLIENT COMMAND CONFIG GET INFO TIME BGREWRITEAOF`

## What is not supported

- RESP3, Lua scripting, modules, ACLs, `AUTH`/TLS, replication, Cluster, Sentinel
- Multiple databases (`SELECT 0` only)
- `WATCH` (optimistic locking), blocking commands (`BLPOP`, `BRPOP`, …), streams, `SCAN`, bitmaps, HyperLogLog, geo, `OBJECT`/`DEBUG`
- `ZADD` options `GT`, `LT`, `INCR`; `SET` has no `IFEQ`; `EXPIRE` has no `NX`/`XX`/`GT`/`LT`
- RDB snapshots, `maxmemory` and eviction
- A rewrite that does not pause the server (see above)

Errors for these are the same shape as Redis': `unknown command` or a clear `ERR ... not supported`.

## Tests

```
go test -race ./...                                       # unit + integration, race detector on
go test ./internal/resp -run '^$' -fuzz FuzzReadCommand   # fuzz the parser
```

- **Unit:** RESP reader and writer, glob matching, the keyspace with an injected clock (so expiry is tested exactly,
  not with sleeps), the ring-buffer list, the skip list against a sorted-slice model, the log (round trip, torn tail,
  damage, rewrite).
- **Integration:** a real [go-redis](https://github.com/redis/go-redis) client against a server on a random port:
  every command group, pipelining of 2000 commands, `MULTI`/`EXEC` including a test that readers never see a
  half-applied transaction, 40 concurrent clients, pub/sub, restart with the log (all types, expiry, a transaction,
  and `SPOP` / `INCR` replaying exactly once), a crash-torn log, automatic rewrite, graceful shutdown under load,
  and raw-socket tests of the exact bytes (inline commands, split commands, protocol errors).
- **Fuzz:** `FuzzReadCommand` never panics or hangs, and anything the parser accepts survives a write-and-read round trip.

CI runs gofmt, `go vet`, `golangci-lint` (config in `.golangci.yml`), the tests with `-race`, and 30 s of fuzzing.

## Benchmarks

`scripts/bench.sh` builds goredis, starts it and Redis 7.4 in containers
with one CPU each on a throw-away Docker network, and drives both with the stock `redis-benchmark`
(200,000 requests per test, 100,000 random keys, 50 connections). Run it yourself: it needs only Docker.

The numbers below are from one run on a shared 2-CPU test runner, where the load generator and both servers compete
for the same two cores. Treat them as indicative: the ratios are meaningful, the absolute figures are not, and
single tests move by 10-20% between runs.


**50 clients, no pipelining, no persistence**

| test | Redis (req/s) | goredis (req/s) | goredis / Redis |
|---|---:|---:|---:|
| SET | 117440 | 96200 | 0.82 |
| GET | 124378 | 98765 | 0.79 |
| INCR | 126582 | 75758 | 0.60 |
| LPUSH | 125156 | 92166 | 0.74 |
| RPUSH | 127307 | 91912 | 0.72 |
| LPOP | 128370 | 99256 | 0.77 |
| RPOP | 121877 | 99800 | 0.82 |
| SADD | 124301 | 99900 | 0.80 |
| HSET | 126743 | 91533 | 0.72 |
| SPOP | 126103 | 94429 | 0.75 |
| ZADD | 124922 | 55726 | 0.45 |
| LRANGE_100 | 37265 | 33858 | 0.91 |
| MSET (10 keys) | 91408 | 44101 | 0.48 |

**50 clients, pipeline depth 16, no persistence**

| test | Redis (req/s) | goredis (req/s) | goredis / Redis |
|---|---:|---:|---:|
| SET | 796813 | 419287 | 0.53 |
| GET | 938967 | 336134 | 0.36 |
| INCR | 917431 | 284900 | 0.31 |
| LPUSH | 476190 | 399202 | 0.84 |
| RPUSH | 985222 | 507614 | 0.52 |
| LPOP | 657895 | 437637 | 0.67 |
| RPOP | 819672 | 662252 | 0.81 |
| SADD | 904977 | 327332 | 0.36 |
| HSET | 687285 | 310559 | 0.45 |
| SPOP | 896861 | 331675 | 0.37 |
| ZADD | 406504 | 128452 | 0.32 |
| LRANGE_100 | 42301 | 41537 | 0.98 |
| MSET (10 keys) | 202840 | 95420 | 0.47 |

**SET, 50 clients, append-only file, fsync everysec**

| test | Redis (req/s) | goredis (req/s) | goredis / Redis |
|---|---:|---:|---:|
| SET | 117096 | 60957 | 0.52 |

**SET, 50 clients, append-only file, fsync always**

| test | Redis (req/s) | goredis (req/s) | goredis / Redis |
|---|---:|---:|---:|
| SET | 39487 | 33294 | 0.84 |


How to read them:

- **Without pipelining** goredis reaches roughly 0.7-0.8 of Redis on simple commands. At 50 connections the
  bottleneck is the system call per request on both sides, and Go's netpoller costs a little more than Redis' epoll loop.
- **Pipelined**, where per-command cost dominates, the gap widens to 0.3-0.5 on simple commands. This is the honest price of
  Go: allocations per command (arguments are copied into strings, replies are built in a buffer), a garbage
  collector, and a mutex around every command. Redis does none of these.
- **`ZADD` and `MSET`** are the weakest. `ZADD` allocates a skip-list node and updates a map per member. `MSET`
  allocates ten entries. Both would gain from pooling nodes and avoiding the string copy of arguments.
- **List commands** are close to Redis: the ring buffer does the same O(1) work and the cost is mostly I/O.
- **Persistence.** With `everysec`, goredis writes each command to the file with its own `write` call; Redis
  buffers and writes once per event-loop iteration, which accounts for the 0.5. With `always`, goredis is
  at 0.84 of Redis because concurrent writers share an `fsync` (group commit). Before group commit, every
  write paid for its own `fsync` under the global lock and the same test ran at 3% of Redis.
