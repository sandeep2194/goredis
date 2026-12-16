package server

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// version is what INFO and HELLO report. It is the Redis version whose
// protocol and command behaviour goredis follows, so client libraries that
// check it enable the right features.
const version = "7.0.0"

func init() {
	register(
		command{name: "ping", arity: -1, fn: cmdPing, noLock: true, inSubscribeMode: true},
		command{name: "echo", arity: 2, fn: func(x *call) { x.w.Bulk(x.args[1]) }, noLock: true},
		command{name: "quit", arity: -1, fn: cmdQuit, noLock: true, inSubscribeMode: true},
		command{name: "select", arity: 2, fn: cmdSelect, noLock: true},
		command{name: "hello", arity: -1, fn: cmdHello, noLock: true},
		command{name: "client", arity: -2, fn: cmdClient, noLock: true},
		command{name: "command", arity: -1, fn: cmdCommand, noLock: true},
		command{name: "config", arity: -2, fn: cmdConfig, noLock: true},
		command{name: "info", arity: -1, fn: cmdInfo},
		command{name: "time", arity: 1, fn: cmdTime, noLock: true},
		command{name: "bgrewriteaof", arity: 1, fn: cmdRewriteAOF},
	)
}

func cmdPing(x *call) {
	if len(x.args) > 2 {
		x.w.Error("ERR wrong number of arguments for 'ping' command")
		return
	}
	arg := ""
	if len(x.args) == 2 {
		arg = x.args[1]
	}
	switch {
	case x.c.subscribed(): // a subscribed connection gets its replies as push messages
		x.w.Array(2)
		x.w.Bulk("pong")
		x.w.Bulk(arg)
	case len(x.args) == 2:
		x.w.Bulk(arg)
	default:
		x.w.Simple("PONG")
	}
}

func cmdQuit(x *call) {
	x.c.quit = true
	x.w.Simple("OK")
}

// cmdSelect accepts database 0 only: goredis has a single keyspace.
func cmdSelect(x *call) {
	n, err := strconv.Atoi(x.args[1])
	switch {
	case err != nil:
		x.w.Error("ERR invalid DB index")
	case n != 0:
		x.w.Error("ERR DB index is out of range")
	default:
		x.w.Simple("OK")
	}
}

// cmdHello answers the RESP2 handshake. RESP3 is not supported, and clients
// that ask for it fall back to RESP2 after the NOPROTO error.
func cmdHello(x *call) {
	if len(x.args) > 1 {
		if v, err := strconv.Atoi(x.args[1]); err != nil || v != 2 {
			x.w.Error("NOPROTO this server only supports protocol version 2")
			return
		}
	}
	x.w.Array(14)
	x.w.Bulk("server")
	x.w.Bulk("goredis")
	x.w.Bulk("version")
	x.w.Bulk(version)
	x.w.Bulk("proto")
	x.w.Int(2)
	x.w.Bulk("id")
	x.w.Int(x.c.id)
	x.w.Bulk("mode")
	x.w.Bulk("standalone")
	x.w.Bulk("role")
	x.w.Bulk("master")
	x.w.Bulk("modules")
	x.w.Array(0)
}

// cmdClient accepts the sub-commands client libraries send on connect.
func cmdClient(x *call) {
	switch strings.ToUpper(x.args[1]) {
	case "SETNAME", "SETINFO", "REPLY", "NO-EVICT", "NO-TOUCH":
		x.w.Simple("OK")
	case "ID":
		x.w.Int(x.c.id)
	case "GETNAME":
		x.w.Null()
	default:
		x.w.Error("ERR unknown subcommand '" + x.args[1] + "'")
	}
}

// cmdCommand reports no command metadata: clients do not need it to work.
func cmdCommand(x *call) {
	if len(x.args) > 1 && strings.EqualFold(x.args[1], "COUNT") {
		x.w.Int(int64(len(commands)))
		return
	}
	x.w.Array(0)
}

// cmdConfig answers CONFIG GET with nothing, which is what tools such as
// redis-benchmark need; there is no runtime configuration to change.
func cmdConfig(x *call) {
	if strings.EqualFold(x.args[1], "GET") {
		x.w.Array(0)
		return
	}
	x.w.Error("ERR CONFIG " + strings.ToUpper(x.args[1]) + " is not supported")
}

func cmdTime(x *call) {
	now := time.Now()
	x.w.Array(2)
	x.w.Bulk(strconv.FormatInt(now.Unix(), 10))
	x.w.Bulk(strconv.FormatInt(int64(now.Nanosecond()/1000), 10))
}

func cmdInfo(x *call) {
	s := x.s
	var b strings.Builder
	fmt.Fprintf(&b, "# Server\r\nredis_version:%s\r\nserver:goredis\r\nuptime_in_seconds:%d\r\n\r\n",
		version, int64(time.Since(s.started).Seconds()))
	s.connsMu.Lock()
	clients := len(s.conns)
	s.connsMu.Unlock()
	fmt.Fprintf(&b, "# Clients\r\nconnected_clients:%d\r\n\r\n", clients)
	fmt.Fprintf(&b, "# Stats\r\ntotal_connections_received:%d\r\ntotal_commands_processed:%d\r\nexpired_keys:%d\r\n\r\n",
		s.totalConn.Load(), s.totalCmds.Load(), s.expired)
	aofOn, aofSize := 0, int64(0)
	if s.aof != nil {
		aofOn, aofSize = 1, s.aof.Size()
	}
	fmt.Fprintf(&b, "# Persistence\r\naof_enabled:%d\r\naof_current_size:%d\r\n\r\n", aofOn, aofSize)
	fmt.Fprintf(&b, "# Keyspace\r\n")
	if n := s.db.Len(); n > 0 {
		fmt.Fprintf(&b, "db0:keys=%d,expires=%d\r\n", n, s.db.VolatileLen())
	}
	x.w.Bulk(b.String())
}

// cmdRewriteAOF compacts the append-only file. Unlike Redis, which forks a
// child, this holds the database lock while it writes, so it is stop-the-world:
// the reply comes when the new file is in place.
func cmdRewriteAOF(x *call) {
	if x.s.aof == nil {
		x.w.Error(errAOFOff.Error())
		return
	}
	if err := x.s.aof.Rewrite(x.s.snapshot); err != nil {
		x.w.Error("ERR " + err.Error())
		return
	}
	x.w.Simple("Background append only file rewriting started")
}
