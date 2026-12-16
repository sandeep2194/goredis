package server

import (
	"math"
	"strings"

	"github.com/sandeep2194/goredis/internal/store"
)

func init() {
	register(
		command{name: "zadd", arity: -4, fn: cmdZAdd},
		command{name: "zincrby", arity: 4, fn: cmdZIncrBy},
		command{name: "zrem", arity: -3, fn: cmdZRem},
		command{name: "zscore", arity: 3, fn: cmdZScore},
		command{name: "zcard", arity: 2, fn: cmdZCard},
		command{name: "zrank", arity: 3, fn: cmdZRank(false)},
		command{name: "zrevrank", arity: 3, fn: cmdZRank(true)},
		command{name: "zrange", arity: -4, fn: cmdZRange(false)},
		command{name: "zrevrange", arity: -4, fn: cmdZRange(true)},
		command{name: "zrangebyscore", arity: -4, fn: cmdZRangeByScore(false)},
		command{name: "zrevrangebyscore", arity: -4, fn: cmdZRangeByScore(true)},
		command{name: "zcount", arity: 4, fn: cmdZCount},
	)
}

func cmdZAdd(x *call) {
	var nx, xx, ch bool
	i := 2
options:
	for ; i < len(x.args); i++ {
		switch strings.ToUpper(x.args[i]) {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "CH":
			ch = true
		case "GT", "LT", "INCR":
			x.w.Error(errNotImplmented.Error())
			return
		default:
			break options
		}
	}
	if nx && xx {
		x.w.Error(errNXXXIncompat.Error())
		return
	}
	pairs := x.args[i:]
	if len(pairs) == 0 || len(pairs)%2 != 0 {
		x.w.Error(errSyntax.Error())
		return
	}
	// Check every score before changing anything: ZADD is all or nothing.
	scores := make([]float64, len(pairs)/2)
	for j := range scores {
		s, err := parseFloat(pairs[2*j])
		if x.fail(err) {
			return
		}
		scores[j] = s
	}
	z, err := x.db().ZSet(x.args[1], !xx)
	if x.fail(err) {
		return
	}
	if z == nil { // XX on a missing key
		x.w.Int(0)
		return
	}
	var added, changed int64
	for j, score := range scores {
		name := pairs[2*j+1]
		_, exists := z.Score(name)
		if (nx && exists) || (xx && !exists) {
			continue
		}
		a, c := z.Add(name, score)
		if a {
			added++
		}
		if c {
			changed++
		}
	}
	x.db().DropIfEmpty(x.args[1])
	if changed > 0 {
		x.log()
	}
	if ch {
		x.w.Int(changed)
	} else {
		x.w.Int(added)
	}
}

func cmdZIncrBy(x *call) {
	incr, err := parseFloat(x.args[2])
	if x.fail(err) {
		return
	}
	z, err := x.db().ZSet(x.args[1], true)
	if x.fail(err) {
		return
	}
	score, _ := z.Score(x.args[3])
	score += incr
	if math.IsNaN(score) { // +inf plus -inf
		x.db().DropIfEmpty(x.args[1])
		x.w.Error(errNaN.Error())
		return
	}
	z.Add(x.args[3], score)
	// Logged as the result so replay does not add twice.
	x.propagate("ZADD", x.args[1], formatScore(score), x.args[3])
	x.w.Bulk(formatScore(score))
}

func cmdZRem(x *call) {
	z, err := x.db().ZSet(x.args[1], false)
	if x.fail(err) {
		return
	}
	if z == nil {
		x.w.Int(0)
		return
	}
	var n int64
	for _, m := range x.args[2:] {
		if z.Remove(m) {
			n++
		}
	}
	x.db().DropIfEmpty(x.args[1])
	if n > 0 {
		x.log()
	}
	x.w.Int(n)
}

func cmdZScore(x *call) {
	z, err := x.db().ZSet(x.args[1], false)
	if x.fail(err) {
		return
	}
	if z != nil {
		if s, ok := z.Score(x.args[2]); ok {
			x.w.Bulk(formatScore(s))
			return
		}
	}
	x.w.Null()
}

func cmdZCard(x *call) {
	z, err := x.db().ZSet(x.args[1], false)
	if x.fail(err) {
		return
	}
	if z == nil {
		x.w.Int(0)
		return
	}
	x.w.Int(int64(z.Len()))
}

func cmdZRank(reverse bool) func(x *call) {
	return func(x *call) {
		z, err := x.db().ZSet(x.args[1], false)
		if x.fail(err) {
			return
		}
		if z != nil {
			if r, ok := z.Rank(x.args[2], reverse); ok {
				x.w.Int(int64(r))
				return
			}
		}
		x.w.Null()
	}
}

func writeMembers(x *call, ms []store.Member, withScores bool) {
	if withScores {
		x.w.Array(2 * len(ms))
	} else {
		x.w.Array(len(ms))
	}
	for _, m := range ms {
		x.w.Bulk(m.Name)
		if withScores {
			x.w.Bulk(formatScore(m.Score))
		}
	}
}

func cmdZRange(reverse bool) func(x *call) {
	return func(x *call) {
		var withScores bool
		switch {
		case len(x.args) == 4:
		case len(x.args) == 5 && strings.EqualFold(x.args[4], "WITHSCORES"):
			withScores = true
		default:
			x.w.Error(errSyntax.Error())
			return
		}
		start, err1 := parseInt(x.args[2])
		stop, err2 := parseInt(x.args[3])
		if x.fail(err1) || x.fail(err2) {
			return
		}
		z, err := x.db().ZSet(x.args[1], false)
		if x.fail(err) {
			return
		}
		if z == nil {
			x.w.Array(0)
			return
		}
		lo, hi, ok := clampRange(start, stop, z.Len())
		if !ok {
			x.w.Array(0)
			return
		}
		writeMembers(x, z.RangeByRank(lo, hi, reverse), withScores)
	}
}

// parseBound parses one end of a score range: "(1.5" is exclusive.
func parseBound(s string) (v float64, exclusive bool, err error) {
	if strings.HasPrefix(s, "(") {
		exclusive, s = true, s[1:]
	}
	v, err = parseFloat(s)
	if err != nil {
		return 0, false, errMinMaxNotFlt
	}
	return v, exclusive, nil
}

func parseScoreRange(lowArg, highArg string) (store.ScoreRange, error) {
	lo, loEx, err := parseBound(lowArg)
	if err != nil {
		return store.ScoreRange{}, err
	}
	hi, hiEx, err := parseBound(highArg)
	if err != nil {
		return store.ScoreRange{}, err
	}
	return store.ScoreRange{Min: lo, Max: hi, MinEx: loEx, MaxEx: hiEx}, nil
}

// cmdZRangeByScore serves ZRANGEBYSCORE key min max and ZREVRANGEBYSCORE key
// max min, each with WITHSCORES and LIMIT offset count.
func cmdZRangeByScore(reverse bool) func(x *call) {
	return func(x *call) {
		low, high := x.args[2], x.args[3]
		if reverse {
			low, high = high, low
		}
		r, err := parseScoreRange(low, high)
		if x.fail(err) {
			return
		}
		var withScores bool
		offset, count := 0, -1
		for i := 4; i < len(x.args); i++ {
			switch {
			case strings.EqualFold(x.args[i], "WITHSCORES"):
				withScores = true
			case strings.EqualFold(x.args[i], "LIMIT") && i+2 < len(x.args):
				o, err1 := parseInt(x.args[i+1])
				c, err2 := parseInt(x.args[i+2])
				if x.fail(err1) || x.fail(err2) {
					return
				}
				if o < 0 || o > math.MaxInt32 { // a negative offset returns nothing in Redis
					x.w.Array(0)
					return
				}
				offset, count = int(o), int(max(min(c, math.MaxInt32), -1))
				i += 2
			default:
				x.w.Error(errSyntax.Error())
				return
			}
		}
		z, err := x.db().ZSet(x.args[1], false)
		if x.fail(err) {
			return
		}
		if z == nil {
			x.w.Array(0)
			return
		}
		writeMembers(x, z.RangeByScore(r, reverse, offset, count), withScores)
	}
}

func cmdZCount(x *call) {
	r, err := parseScoreRange(x.args[2], x.args[3])
	if x.fail(err) {
		return
	}
	z, err := x.db().ZSet(x.args[1], false)
	if x.fail(err) {
		return
	}
	if z == nil {
		x.w.Int(0)
		return
	}
	x.w.Int(int64(z.Count(r)))
}
