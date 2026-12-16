package server

import "slices"

func init() {
	register(
		command{name: "multi", arity: 1, fn: cmdMulti, noLock: true, txControl: true},
		command{name: "discard", arity: 1, fn: cmdDiscard, noLock: true, txControl: true},
		command{name: "exec", arity: 1, fn: cmdExec, txControl: true},
	)
}

func cmdMulti(x *call) {
	if x.c.tx != nil {
		x.w.Error("ERR MULTI calls can not be nested")
		return
	}
	x.c.tx = &txState{}
	x.w.Simple("OK")
}

func cmdDiscard(x *call) {
	if x.c.tx == nil {
		x.w.Error("ERR DISCARD without MULTI")
		return
	}
	x.c.tx = nil
	x.w.Simple("OK")
}

// cmdExec runs the queued commands one after another while the big lock is
// held, so no other client sees a half-applied transaction. There is no
// rollback: a command that fails (a wrong type, say) replies with its error
// and the rest still run, exactly as in Redis.
func cmdExec(x *call) {
	tx := x.c.tx
	if tx == nil {
		x.w.Error("ERR EXEC without MULTI")
		return
	}
	x.c.tx = nil
	if tx.failed {
		x.w.Error("EXECABORT Transaction discarded because of previous errors.")
		return
	}
	logged := len(x.s.pending)
	x.w.Array(len(tx.queue))
	for _, args := range tx.queue {
		cmd := commands[lower(args[0])]
		cmd.fn(&call{s: x.s, c: x.c, w: x.w, args: args})
	}
	// Logged inside MULTI/EXEC: on replay the block applies as a unit, and a
	// block cut short by a crash is dropped whole.
	if len(x.s.pending) > logged {
		block := slices.Concat([][]string{{"MULTI"}}, x.s.pending[logged:], [][]string{{"EXEC"}})
		x.s.pending = append(x.s.pending[:logged], block...)
	}
}
