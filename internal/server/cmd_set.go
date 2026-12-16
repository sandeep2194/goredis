package server

import (
	"github.com/sandeep2194/goredis/internal/store"
)

func init() {
	register(
		command{name: "sadd", arity: -3, fn: cmdSAdd},
		command{name: "srem", arity: -3, fn: cmdSRem},
		command{name: "sismember", arity: 3, fn: cmdSIsMember},
		command{name: "smembers", arity: 2, fn: cmdSMembers},
		command{name: "scard", arity: 2, fn: cmdSCard},
		command{name: "spop", arity: -2, fn: cmdSPop},
		command{name: "sunion", arity: -2, fn: cmdSetOp(setUnion)},
		command{name: "sinter", arity: -2, fn: cmdSetOp(setInter)},
		command{name: "sdiff", arity: -2, fn: cmdSetOp(setDiff)},
	)
}

func cmdSAdd(x *call) {
	s, err := x.db().Set(x.args[1], true)
	if x.fail(err) {
		return
	}
	var added int64
	for _, m := range x.args[2:] {
		if _, ok := s[m]; !ok {
			s[m] = struct{}{}
			added++
		}
	}
	if added > 0 {
		x.log()
	}
	x.w.Int(added)
}

func cmdSRem(x *call) {
	s, err := x.db().Set(x.args[1], false)
	if x.fail(err) {
		return
	}
	var removed int64
	for _, m := range x.args[2:] {
		if _, ok := s[m]; ok {
			delete(s, m)
			removed++
		}
	}
	x.db().DropIfEmpty(x.args[1])
	if removed > 0 {
		x.log()
	}
	x.w.Int(removed)
}

func cmdSIsMember(x *call) {
	s, err := x.db().Set(x.args[1], false)
	if x.fail(err) {
		return
	}
	if _, ok := s[x.args[2]]; ok {
		x.w.Int(1)
		return
	}
	x.w.Int(0)
}

func cmdSMembers(x *call) {
	s, err := x.db().Set(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Array(len(s))
	for m := range s {
		x.w.Bulk(m)
	}
}

func cmdSCard(x *call) {
	s, err := x.db().Set(x.args[1], false)
	if x.fail(err) {
		return
	}
	x.w.Int(int64(len(s)))
}

// cmdSPop removes random members. Go randomises where a map iteration starts,
// which is random enough for this; it is not uniform over the set.
func cmdSPop(x *call) {
	if len(x.args) > 3 {
		x.w.Error(errSyntax.Error())
		return
	}
	count, hasCount := int64(1), len(x.args) == 3
	if hasCount {
		n, err := parseInt(x.args[2])
		if x.fail(err) {
			return
		}
		if n < 0 {
			x.w.Error(errNegative.Error())
			return
		}
		count = n
	}
	s, err := x.db().Set(x.args[1], false)
	if x.fail(err) {
		return
	}
	var popped []string
	for m := range s {
		if int64(len(popped)) >= count {
			break
		}
		popped = append(popped, m)
	}
	for _, m := range popped {
		delete(s, m)
	}
	x.db().DropIfEmpty(x.args[1])
	if len(popped) > 0 {
		// Which members left is random: log which, not the command.
		x.propagate(append([]string{"SREM", x.args[1]}, popped...)...)
	}
	switch {
	case hasCount:
		x.w.Bulks(popped)
	case len(popped) == 0:
		x.w.Null()
	default:
		x.w.Bulk(popped[0])
	}
}

type setOp int

const (
	setUnion setOp = iota
	setInter
	setDiff
)

// cmdSetOp serves SUNION, SINTER and SDIFF over the sets named in the
// arguments; a missing key is an empty set.
func cmdSetOp(op setOp) func(x *call) {
	return func(x *call) {
		sets := make([]store.Set, 0, len(x.args)-1)
		for _, k := range x.args[1:] {
			s, err := x.db().Set(k, false)
			if x.fail(err) {
				return
			}
			sets = append(sets, s)
		}
		out := store.Set{}
		switch op {
		case setUnion:
			for _, s := range sets {
				for m := range s {
					out[m] = struct{}{}
				}
			}
		case setInter:
			for m := range sets[0] {
				if inAll(sets[1:], m) {
					out[m] = struct{}{}
				}
			}
		case setDiff:
			for m := range sets[0] {
				if !inAny(sets[1:], m) {
					out[m] = struct{}{}
				}
			}
		}
		x.w.Array(len(out))
		for m := range out {
			x.w.Bulk(m)
		}
	}
}

func inAll(sets []store.Set, m string) bool {
	for _, s := range sets {
		if _, ok := s[m]; !ok {
			return false
		}
	}
	return true
}

func inAny(sets []store.Set, m string) bool {
	for _, s := range sets {
		if _, ok := s[m]; ok {
			return true
		}
	}
	return false
}
