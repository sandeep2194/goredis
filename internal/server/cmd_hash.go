package server

import (
	"math"
	"strconv"
)

func init() {
	register(
		command{name: "hset", arity: -4, fn: cmdHSet(false)},
		command{name: "hmset", arity: -4, fn: cmdHSet(true)},
		command{name: "hsetnx", arity: 4, fn: cmdHSetNX},
		command{name: "hget", arity: 3, fn: cmdHGet},
		command{name: "hmget", arity: -3, fn: cmdHMGet},
		command{name: "hdel", arity: -3, fn: cmdHDel},
		command{name: "hexists", arity: 3, fn: cmdHExists},
		command{name: "hlen", arity: 2, fn: cmdHLen},
		command{name: "hgetall", arity: 2, fn: cmdHGetAll},
		command{name: "hkeys", arity: 2, fn: cmdHKeys},
		command{name: "hvals", arity: 2, fn: cmdHVals},
		command{name: "hincrby", arity: 4, fn: cmdHIncrBy},
	)
}

// cmdHSet serves HSET (replies with the number of new fields) and HMSET
// (replies OK).
func cmdHSet(legacy bool) func(x *call) {
	return func(x *call) {
		if len(x.args)%2 != 0 {
			x.w.Error("ERR wrong number of arguments for '" + x.args[0] + "' command")
			return
		}
		h, err := x.db().Hash(x.args[1], true)
		if x.fail(err) {
			return
		}
		var added int64
		for i := 2; i < len(x.args); i += 2 {
			if _, exists := h[x.args[i]]; !exists {
				added++
			}
			h[x.args[i]] = x.args[i+1]
		}
		x.log()
		if legacy {
			x.w.Simple("OK")
		} else {
			x.w.Int(added)
		}
	}
}

func cmdHSetNX(x *call) {
	h, err := x.db().Hash(x.args[1], true)
	if x.fail(err) {
		return
	}
	if _, exists := h[x.args[2]]; exists {
		x.w.Int(0)
		return
	}
	h[x.args[2]] = x.args[3]
	x.log()
	x.w.Int(1)
}

func cmdHGet(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	if v, ok := h[x.args[2]]; ok { // a nil map reads as empty
		x.w.Bulk(v)
		return
	}
	x.w.Null()
}

func cmdHMGet(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Array(len(x.args) - 2)
	for _, f := range x.args[2:] {
		if v, ok := h[f]; ok {
			x.w.Bulk(v)
		} else {
			x.w.Null()
		}
	}
}

func cmdHDel(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	var n int64
	for _, f := range x.args[2:] {
		if _, ok := h[f]; ok {
			delete(h, f)
			n++
		}
	}
	x.db().DropIfEmpty(x.args[1])
	if n > 0 {
		x.log()
	}
	x.w.Int(n)
}

func cmdHExists(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	if _, ok := h[x.args[2]]; ok {
		x.w.Int(1)
		return
	}
	x.w.Int(0)
}

func cmdHLen(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Int(int64(len(h)))
}

func cmdHGetAll(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Array(2 * len(h))
	for f, v := range h {
		x.w.Bulk(f)
		x.w.Bulk(v)
	}
}

func cmdHKeys(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Array(len(h))
	for f := range h {
		x.w.Bulk(f)
	}
}

func cmdHVals(x *call) {
	h, err := x.db().Hash(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Array(len(h))
	for _, v := range h {
		x.w.Bulk(v)
	}
}

func cmdHIncrBy(x *call) {
	delta, err := parseInt(x.args[3])
	if x.fail(err) {
		return
	}
	h, err := x.db().Hash(x.args[1], true)
	if x.fail(err) {
		return
	}
	defer x.db().DropIfEmpty(x.args[1])
	var cur int64
	if s, ok := h[x.args[2]]; ok {
		if cur, err = parseInt(s); err != nil {
			x.w.Error("ERR hash value is not an integer")
			return
		}
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		x.w.Error(errOverflow.Error())
		return
	}
	cur += delta
	h[x.args[2]] = strconv.FormatInt(cur, 10)
	x.propagate("HSET", x.args[1], x.args[2], h[x.args[2]])
	x.w.Int(cur)
}
