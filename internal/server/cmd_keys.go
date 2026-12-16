package server

import (
	"math"
	"strconv"
)

func init() {
	register(
		command{name: "del", arity: -2, fn: cmdDelete},
		command{name: "exists", arity: -2, fn: cmdExists},
		command{name: "expire", arity: 3, fn: cmdExpire(1000, false)},
		command{name: "pexpire", arity: 3, fn: cmdExpire(1, false)},
		command{name: "expireat", arity: 3, fn: cmdExpire(1000, true)},
		command{name: "pexpireat", arity: 3, fn: cmdExpire(1, true)},
		command{name: "ttl", arity: 2, fn: cmdTTL(1000)},
		command{name: "pttl", arity: 2, fn: cmdTTL(1)},
		command{name: "persist", arity: 2, fn: cmdPersist},
		command{name: "type", arity: 2, fn: cmdType},
		command{name: "keys", arity: 2, fn: cmdKeys},
		command{name: "rename", arity: 3, fn: cmdRename},
		command{name: "dbsize", arity: 1, fn: cmdDBSize},
		command{name: "flushall", arity: -1, fn: cmdFlush},
		command{name: "flushdb", arity: -1, fn: cmdFlush},
	)
}

func cmdDelete(x *call) {
	var n int64
	for _, k := range x.args[1:] {
		if x.db().Remove(k) {
			n++
		}
	}
	if n > 0 {
		x.log()
	}
	x.w.Int(n)
}

func cmdExists(x *call) {
	var n int64
	for _, k := range x.args[1:] {
		if x.db().Exists(k) {
			n++
		}
	}
	x.w.Int(n)
}

// cmdExpire serves EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT. msPerUnit is the
// unit of the argument; absolute says it is a point in time, not a delay.
func cmdExpire(msPerUnit int64, absolute bool) func(x *call) {
	return func(x *call) {
		n, err := parseInt(x.args[2])
		if x.fail(err) {
			return
		}
		db := x.db()
		now := db.NowMillis()
		if n > math.MaxInt64/msPerUnit || n < math.MinInt64/msPerUnit {
			x.w.Error(errBadExpire.Error())
			return
		}
		at := n * msPerUnit
		if !absolute {
			if at > math.MaxInt64-now {
				x.w.Error(errBadExpire.Error())
				return
			}
			at += now
		}
		if !db.SetExpireAt(x.args[1], at) {
			x.w.Int(0)
			return
		}
		if at <= now {
			x.propagate("DEL", x.args[1])
		} else {
			x.propagate("PEXPIREAT", x.args[1], strconv.FormatInt(at, 10))
		}
		x.w.Int(1)
	}
}

func cmdTTL(msPerUnit int64) func(x *call) {
	return func(x *call) {
		db := x.db()
		at, ok := db.ExpireAt(x.args[1])
		switch {
		case !ok:
			x.w.Int(-2)
		case at == 0:
			x.w.Int(-1)
		default:
			left := at - db.NowMillis()
			x.w.Int((left + msPerUnit/2) / msPerUnit) // rounded, as Redis does
		}
	}
}

func cmdPersist(x *call) {
	if x.db().Persist(x.args[1]) {
		x.log()
		x.w.Int(1)
		return
	}
	x.w.Int(0)
}

func cmdType(x *call) {
	if kind, ok := x.db().Kind(x.args[1]); ok {
		x.w.Simple(string(kind))
		return
	}
	x.w.Simple("none")
}

func cmdKeys(x *call) {
	x.w.Bulks(x.db().Keys(x.args[1]))
}

func cmdRename(x *call) {
	if !x.db().Rename(x.args[1], x.args[2]) {
		x.w.Error(errNoSuchKey.Error())
		return
	}
	x.log()
	x.w.Simple("OK")
}

func cmdDBSize(x *call) { x.w.Int(int64(x.db().Len())) }

func cmdFlush(x *call) {
	x.db().Flush()
	x.propagate("FLUSHALL")
	x.w.Simple("OK")
}
