package server

import (
	"math"
	"strconv"
	"strings"
)

func init() {
	register(
		command{name: "get", arity: 2, fn: cmdGet},
		command{name: "set", arity: -3, fn: cmdSet},
		command{name: "setnx", arity: 3, fn: cmdSetNX},
		command{name: "setex", arity: 4, fn: cmdSetEx("EX")},
		command{name: "psetex", arity: 4, fn: cmdSetEx("PX")},
		command{name: "getset", arity: 3, fn: cmdGetSet},
		command{name: "getdel", arity: 2, fn: cmdGetDelete},
		command{name: "append", arity: 3, fn: cmdAppend},
		command{name: "strlen", arity: 2, fn: cmdStrlen},
		command{name: "incr", arity: 2, fn: func(x *call) { incrBy(x, 1) }},
		command{name: "decr", arity: 2, fn: func(x *call) { incrBy(x, -1) }},
		command{name: "incrby", arity: 3, fn: cmdIncrBy},
		command{name: "decrby", arity: 3, fn: cmdDecrBy},
		command{name: "mget", arity: -2, fn: cmdMGet},
		command{name: "mset", arity: -3, fn: cmdMSet},
		command{name: "msetnx", arity: -3, fn: cmdMSetNX},
	)
}

func cmdGet(x *call) {
	v, ok, err := x.db().Get(x.args[1])
	switch {
	case x.fail(err):
	case !ok:
		x.w.Null()
	default:
		x.w.Bulk(v)
	}
}

// expiryMillis turns an EX/PX/EXAT/PXAT value into an absolute unix
// millisecond time. Values that are not positive or overflow are refused.
func expiryMillis(option string, n, now int64) (int64, error) {
	if n <= 0 {
		return 0, errBadExpire
	}
	switch option {
	case "EX":
		if n > (math.MaxInt64-now)/1000 {
			return 0, errBadExpire
		}
		return now + n*1000, nil
	case "PX":
		if n > math.MaxInt64-now {
			return 0, errBadExpire
		}
		return now + n, nil
	case "EXAT":
		if n > math.MaxInt64/1000 {
			return 0, errBadExpire
		}
		return n * 1000, nil
	case "PXAT":
		return n, nil
	}
	return 0, errSyntax
}

func cmdSet(x *call) {
	key, val := x.args[1], x.args[2]
	var nx, xx, get, keepTTL, hasExpiry bool
	var expireAt int64
	for i := 3; i < len(x.args); i++ {
		switch opt := strings.ToUpper(x.args[i]); opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "GET":
			get = true
		case "KEEPTTL":
			if hasExpiry {
				x.w.Error(errSyntax.Error())
				return
			}
			keepTTL = true
		case "EX", "PX", "EXAT", "PXAT":
			if hasExpiry || keepTTL || i+1 >= len(x.args) {
				x.w.Error(errSyntax.Error())
				return
			}
			n, err := parseInt(x.args[i+1])
			if x.fail(err) {
				return
			}
			at, err := expiryMillis(opt, n, x.db().NowMillis())
			if x.fail(err) {
				return
			}
			expireAt, hasExpiry = at, true
			i++
		default:
			x.w.Error(errSyntax.Error())
			return
		}
	}
	if nx && xx {
		x.w.Error(errNXXXIncompat.Error())
		return
	}

	db := x.db()
	var old string
	if get {
		var err error
		old, _, err = db.Get(key)
		if x.fail(err) {
			return
		}
	}
	exists := db.Exists(key)
	if (nx && exists) || (xx && !exists) {
		replyOldOrNull(x, get && exists, old)
		return
	}
	db.Put(key, val, keepTTL)
	switch {
	case hasExpiry:
		db.SetExpireAt(key, expireAt)
		// Logged with an absolute time so replay does not depend on when it runs.
		x.propagate("SET", key, val, "PXAT", strconv.FormatInt(expireAt, 10))
	case keepTTL:
		x.propagate("SET", key, val, "KEEPTTL")
	default:
		x.propagate("SET", key, val)
	}
	if get {
		replyOldOrNull(x, exists, old)
		return
	}
	x.w.Simple("OK")
}

func replyOldOrNull(x *call, have bool, old string) {
	if have {
		x.w.Bulk(old)
	} else {
		x.w.Null()
	}
}

func cmdSetNX(x *call) {
	db := x.db()
	if db.Exists(x.args[1]) {
		x.w.Int(0)
		return
	}
	db.Put(x.args[1], x.args[2], false)
	x.log()
	x.w.Int(1)
}

// cmdSetEx serves SETEX (option "EX") and PSETEX (option "PX").
func cmdSetEx(option string) func(x *call) {
	return func(x *call) {
		n, err := parseInt(x.args[2])
		if x.fail(err) {
			return
		}
		db := x.db()
		at, err := expiryMillis(option, n, db.NowMillis())
		if x.fail(err) {
			return
		}
		db.Put(x.args[1], x.args[3], false)
		db.SetExpireAt(x.args[1], at)
		x.propagate("SET", x.args[1], x.args[3], "PXAT", strconv.FormatInt(at, 10))
		x.w.Simple("OK")
	}
}

func cmdGetSet(x *call) {
	db := x.db()
	old, ok, err := db.Get(x.args[1])
	if x.fail(err) {
		return
	}
	db.Put(x.args[1], x.args[2], false)
	x.log()
	replyOldOrNull(x, ok, old)
}

func cmdGetDelete(x *call) {
	db := x.db()
	v, ok, err := db.Get(x.args[1])
	if x.fail(err) {
		return
	}
	if ok {
		db.Remove(x.args[1])
		x.propagate("DEL", x.args[1])
	}
	replyOldOrNull(x, ok, v)
}

func cmdAppend(x *call) {
	db := x.db()
	cur, _, err := db.Get(x.args[1])
	if x.fail(err) {
		return
	}
	cur += x.args[2]
	db.Put(x.args[1], cur, true)
	x.log()
	x.w.Int(int64(len(cur)))
}

func cmdStrlen(x *call) {
	v, _, err := x.db().Get(x.args[1])
	if x.fail(err) {
		return
	}
	x.w.Int(int64(len(v)))
}

func cmdIncrBy(x *call) {
	delta, err := parseInt(x.args[2])
	if x.fail(err) {
		return
	}
	incrBy(x, delta)
}

func cmdDecrBy(x *call) {
	delta, err := parseInt(x.args[2])
	if x.fail(err) {
		return
	}
	if delta == math.MinInt64 { // its negation does not fit
		x.w.Error(errOverflow.Error())
		return
	}
	incrBy(x, -delta)
}

// incrBy adds delta to the integer at args[1], which is created as 0.
func incrBy(x *call, delta int64) {
	db := x.db()
	s, ok, err := db.Get(x.args[1])
	if x.fail(err) {
		return
	}
	var cur int64
	if ok {
		if cur, err = parseInt(s); x.fail(err) {
			return
		}
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		x.w.Error(errOverflow.Error())
		return
	}
	cur += delta
	db.Put(x.args[1], strconv.FormatInt(cur, 10), true)
	// Logged as the result: replaying INCR twice must not count twice, and an
	// INCRBY of a huge delta stays cheap to read.
	x.propagate("SET", x.args[1], strconv.FormatInt(cur, 10), "KEEPTTL")
	x.w.Int(cur)
}

func cmdMGet(x *call) {
	keys := x.args[1:]
	x.w.Array(len(keys))
	for _, k := range keys {
		// A key of another type reads as missing here, as in Redis.
		if v, ok, err := x.db().Get(k); err == nil && ok {
			x.w.Bulk(v)
		} else {
			x.w.Null()
		}
	}
}

func cmdMSet(x *call) {
	if len(x.args)%2 != 1 {
		x.w.Error("ERR wrong number of arguments for 'mset' command")
		return
	}
	for i := 1; i < len(x.args); i += 2 {
		x.db().Put(x.args[i], x.args[i+1], false)
	}
	x.log()
	x.w.Simple("OK")
}

func cmdMSetNX(x *call) {
	if len(x.args)%2 != 1 {
		x.w.Error("ERR wrong number of arguments for 'msetnx' command")
		return
	}
	db := x.db()
	for i := 1; i < len(x.args); i += 2 {
		if db.Exists(x.args[i]) {
			x.w.Int(0)
			return
		}
	}
	for i := 1; i < len(x.args); i += 2 {
		db.Put(x.args[i], x.args[i+1], false)
	}
	x.log()
	x.w.Int(1)
}
