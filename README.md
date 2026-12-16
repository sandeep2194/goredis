# goredis

A small Redis-compatible server in Go, standard library only. Learning project: RESP2 over TCP.

**Works today:** PING, GET, SET (with EX), DEL, EXISTS, EXPIRE, TTL; lazy expiry; pipelining; concurrent clients.
**Next:** active expiry sweeper, append-only-file persistence with replay and rewrite, benchmarks against redis-benchmark,
a `cmd/goredis` main.
**Not planned:** clustering, Lua, pub/sub, RESP3.

```
go test -race ./...
```
