#!/usr/bin/env bash
# Compares goredis with real Redis under redis-benchmark, everything in containers on one throw-away network.
#
#   scripts/bench.sh                 # markdown tables on stdout
#   N=500000 scripts/bench.sh        # requests per test (default 200000)
#
# Needs docker and network access (golang, alpine and redis images). Both servers get one CPU; the benchmark client
# runs on the same host, so numbers are only comparable within one run. See README.md "Benchmarks".
set -euo pipefail
cd "$(dirname "$0")/.."

N=${N:-200000}
REDIS_IMAGE=${REDIS_IMAGE:-redis:7.4-alpine}
TESTS=set,get,incr,lpush,rpush,lpop,rpop,sadd,hset,spop,zadd,lrange_100,mset

net=goredis-bench-$$
work=$(mktemp -d "$PWD/.bench.XXXXXX")
cleanup() {
  docker rm -f "$net-redis" "$net-goredis" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

echo "building goredis" >&2
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e GOCACHE=/tmp/gocache -e GOMODCACHE=/tmp/gomod \
  -e CGO_ENABLED=0 -v "$PWD:/app" -w /app golang:1.27 \
  go build -trimpath -o "${work#"$PWD"/}/goredis" ./cmd/goredis

docker network create "$net" >/dev/null

# start NAME KIND [server args…]: KIND is redis or goredis.
start() {
  local name=$1 kind=$2
  shift 2
  docker rm -f "$net-$name" >/dev/null 2>&1 || true
  if [ "$kind" = redis ]; then
    docker run -d --name "$net-$name" --network "$net" --cpus 1 "$REDIS_IMAGE" redis-server "$@" >/dev/null
  else
    docker run -d --name "$net-$name" --network "$net" --cpus 1 -v "$work:/bench" alpine:3 \
      /bench/goredis -addr 0.0.0.0:6379 "$@" >/dev/null
  fi
  for _ in $(seq 50); do
    if docker run --rm --network "$net" "$REDIS_IMAGE" redis-cli -h "$net-$name" ping 2>/dev/null | grep -q PONG; then
      return
    fi
    sleep 0.2
  done
  echo "$name did not start" >&2
  docker logs "$net-$name" >&2 || true
  exit 1
}

# bench NAME OUTFILE [redis-benchmark args…]: requests per second per test, as "TEST,rps" lines.
bench() {
  local name=$1 out=$2
  shift 2
  docker run --rm --network "$net" "$REDIS_IMAGE" redis-benchmark -h "$net-$name" -p 6379 \
    --csv -n "$N" -r 100000 "$@" | tr -d '"' | awk -F, 'NR > 0 && $2 + 0 > 0 { print toupper($1) "," $2 }' >"$out"
}

# table TITLE REDISFILE GOREDISFILE: a markdown table joining the two result files.
table() {
  echo
  echo "**$1**"
  echo
  echo "| test | Redis (req/s) | goredis (req/s) | goredis / Redis |"
  echo "|---|---:|---:|---:|"
  awk -F, -v OFS=' | ' 'NR == FNR { r[$1] = $2; order[++n] = $1; next } { g[$1] = $2 }
    END { for (i = 1; i <= n; i++) { t = order[i]; if (t in g)
      printf "| %s | %.0f | %.0f | %.2f |\n", t, r[t], g[t], g[t] / r[t] } }' "$2" "$3"
}

echo "host: $(nproc) CPUs; $(docker run --rm "$REDIS_IMAGE" redis-server --version | cut -d' ' -f1-3)" >&2

# 1. No persistence, 50 clients, one request at a time and pipelined 16 deep.
start redis redis --save "" --appendonly no
start goredis goredis
for p in 1 16; do
  bench redis "$work/redis-p$p" -q -c 50 -P "$p" -t "$TESTS"
  bench goredis "$work/goredis-p$p" -q -c 50 -P "$p" -t "$TESTS"
done
table "50 clients, no pipelining, no persistence" "$work/redis-p1" "$work/goredis-p1"
table "50 clients, pipeline depth 16, no persistence" "$work/redis-p16" "$work/goredis-p16"

# 2. Persistence: SET with an append-only file, fsync every second and on every write.
for policy in everysec always; do
  start redis redis --save "" --appendonly yes --appendfsync "$policy" --dir /tmp
  start goredis goredis -aof /tmp/appendonly.aof -fsync "$policy"
  bench redis "$work/redis-aof-$policy" -q -c 50 -t set
  bench goredis "$work/goredis-aof-$policy" -q -c 50 -t set
  table "SET, 50 clients, append-only file, fsync $policy" "$work/redis-aof-$policy" "$work/goredis-aof-$policy"
done
