package server

func init() {
	register(
		command{name: "lpush", arity: -3, fn: cmdPush(true)},
		command{name: "rpush", arity: -3, fn: cmdPush(false)},
		command{name: "lpop", arity: -2, fn: cmdPop(true)},
		command{name: "rpop", arity: -2, fn: cmdPop(false)},
		command{name: "llen", arity: 2, fn: cmdLLen},
		command{name: "lrange", arity: 4, fn: cmdLRange},
		command{name: "lindex", arity: 3, fn: cmdLIndex},
		command{name: "lset", arity: 4, fn: cmdLSet},
		command{name: "ltrim", arity: 4, fn: cmdLTrim},
	)
}

// cmdPush serves LPUSH (front) and RPUSH. LPUSH a b c leaves c b a.
func cmdPush(front bool) func(x *call) {
	return func(x *call) {
		l, err := x.db().List(x.args[1], true)
		if x.fail(err) {
			return
		}
		for _, v := range x.args[2:] {
			if front {
				l.PushFront(v)
			} else {
				l.PushBack(v)
			}
		}
		x.log()
		x.w.Int(int64(l.Len()))
	}
}

func cmdPop(front bool) func(x *call) {
	return func(x *call) {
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
		l, err := x.db().List(x.args[1], false)
		if x.fail(err) {
			return
		}
		if l == nil {
			if hasCount {
				x.w.NullArray()
			} else {
				x.w.Null()
			}
			return
		}
		var popped []string
		for int64(len(popped)) < count {
			var v string
			var ok bool
			if front {
				v, ok = l.PopFront()
			} else {
				v, ok = l.PopBack()
			}
			if !ok {
				break
			}
			popped = append(popped, v)
		}
		x.db().DropIfEmpty(x.args[1])
		if len(popped) > 0 {
			x.log()
		}
		if hasCount {
			x.w.Bulks(popped)
		} else {
			x.w.Bulk(popped[0])
		}
	}
}

func cmdLLen(x *call) {
	l, err := x.db().List(x.args[1], false)
	if x.fail(err) {
		return
	}
	if l == nil {
		x.w.Int(0)
		return
	}
	x.w.Int(int64(l.Len()))
}

func cmdLRange(x *call) {
	start, err1 := parseInt(x.args[2])
	stop, err2 := parseInt(x.args[3])
	if x.fail(err1) || x.fail(err2) {
		return
	}
	l, err := x.db().List(x.args[1], false)
	if x.fail(err) {
		return
	}
	if l == nil {
		x.w.Array(0)
		return
	}
	lo, hi, ok := clampRange(start, stop, l.Len())
	if !ok {
		x.w.Array(0)
		return
	}
	x.w.Bulks(l.Slice(lo, hi))
}

// listIndex resolves a possibly negative index; ok is false when out of range.
func listIndex(i int64, n int) (int, bool) {
	if i < 0 {
		i += int64(n)
	}
	if i < 0 || i >= int64(n) {
		return 0, false
	}
	return int(i), true
}

func cmdLIndex(x *call) {
	i, err := parseInt(x.args[2])
	if x.fail(err) {
		return
	}
	l, err := x.db().List(x.args[1], false)
	if x.fail(err) {
		return
	}
	if l == nil {
		x.w.Null()
		return
	}
	if idx, ok := listIndex(i, l.Len()); ok {
		x.w.Bulk(l.At(idx))
		return
	}
	x.w.Null()
}

func cmdLSet(x *call) {
	i, err := parseInt(x.args[2])
	if x.fail(err) {
		return
	}
	l, err := x.db().List(x.args[1], false)
	if x.fail(err) {
		return
	}
	if l == nil {
		x.w.Error(errNoSuchKey.Error())
		return
	}
	idx, ok := listIndex(i, l.Len())
	if !ok {
		x.w.Error(errIndexRange.Error())
		return
	}
	l.Set(idx, x.args[3])
	x.log()
	x.w.Simple("OK")
}

func cmdLTrim(x *call) {
	start, err1 := parseInt(x.args[2])
	stop, err2 := parseInt(x.args[3])
	if x.fail(err1) || x.fail(err2) {
		return
	}
	l, err := x.db().List(x.args[1], false)
	if x.fail(err) {
		return
	}
	if l == nil {
		x.w.Simple("OK")
		return
	}
	if lo, hi, ok := clampRange(start, stop, l.Len()); ok {
		l.Trim(lo, hi)
	} else {
		l.Trim(1, 0) // an empty range removes everything
	}
	x.db().DropIfEmpty(x.args[1])
	x.log()
	x.w.Simple("OK")
}
