package server

import (
	"errors"
	"math"
	"strconv"

	"github.com/sandeep2194/goredis/internal/resp"
	"github.com/sandeep2194/goredis/internal/store"
)

// command describes one command in the table.
type command struct {
	name string
	// arity is the exact argument count including the name; a negative value
	// means at least that many.
	arity int
	fn    func(x *call)

	// noLock commands do not touch the database and run without the big lock.
	noLock bool
	// txControl commands (MULTI, EXEC, DISCARD) run inside a transaction
	// instead of being queued.
	txControl bool
	// noTx commands may not be queued in a transaction.
	noTx bool
	// inSubscribeMode commands are allowed on a subscribed connection.
	inSubscribeMode bool
}

func (c *command) arityOK(n int) bool {
	if c.arity >= 0 {
		return n == c.arity
	}
	return n >= -c.arity
}

// commands is filled by init functions, one per command group, so a handler
// may call back into the table (EXEC does) without an initialisation cycle.
var commands = map[string]*command{}

func register(cmds ...command) {
	for i := range cmds {
		c := cmds[i]
		if _, dup := commands[c.name]; dup {
			panic("duplicate command " + c.name) // a programming error caught at startup
		}
		commands[c.name] = &c
	}
}

// call is one command being executed.
type call struct {
	s    *Server
	c    *client
	w    *resp.Writer
	args []string
}

func (x *call) db() *store.DB { return x.s.db }

// log records the command as written, for the append-only file. Use
// propagate instead when the command must be logged in another form.
func (x *call) log() { x.propagate(x.args...) }

// propagate records a command for the append-only file. Commands that depend
// on the clock or on chance are logged in a deterministic form.
func (x *call) propagate(args ...string) {
	if x.s.aof == nil { // nothing to log to (this includes replay)
		return
	}
	x.s.pending = append(x.s.pending, args)
}

// fail replies with err and reports true if err is not nil.
func (x *call) fail(err error) bool {
	if err == nil {
		return false
	}
	x.w.Error(err.Error())
	return true
}

// run executes a checked command. Commands that touch the database run under
// the big lock, and whatever they logged is appended before the lock is
// released.
func (s *Server) run(c *client, cmd *command, args []string) {
	s.totalCmds.Add(1)
	x := &call{s: s, c: c, w: c.w, args: args}
	if cmd.noLock {
		cmd.fn(x)
		return
	}
	s.mu.Lock()
	cmd.fn(x)
	seq := s.commitLocked()
	s.mu.Unlock()
	s.waitDurable(seq)
}

// Errors carry their full reply text, kind included.
var (
	errSyntax        = errors.New("ERR syntax error")
	errNotInt        = errors.New("ERR value is not an integer or out of range")
	errNotFloat      = errors.New("ERR value is not a valid float")
	errOverflow      = errors.New("ERR increment or decrement would overflow")
	errNoSuchKey     = errors.New("ERR no such key")
	errNegative      = errors.New("ERR value is out of range, must be positive")
	errBadExpire     = errors.New("ERR invalid expire time")
	errNaN           = errors.New("ERR resulting score is not a number (NaN)")
	errMinMaxNotFlt  = errors.New("ERR min or max is not a float")
	errIndexRange    = errors.New("ERR index out of range")
	errAOFOff        = errors.New("ERR the append-only file is not enabled")
	errNXXXIncompat  = errors.New("ERR XX and NX options at the same time are not compatible")
	errNotImplmented = errors.New("ERR this option is not supported by goredis")
)

// parseInt parses a decimal int64 the way Redis does: no '+' sign, no spaces.
func parseInt(s string) (int64, error) {
	if s == "" || s[0] == '+' {
		return 0, errNotInt
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, errNotInt
	}
	return n, nil
}

// parseFloat parses a score or increment. NaN is refused: it compares false
// with everything and would corrupt the sorted-set order.
func parseFloat(s string) (float64, error) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) {
		return 0, errNotFloat
	}
	return f, nil
}

// formatScore renders a float the way Redis replies: shortest exact form,
// "inf" and "-inf" for infinities.
func formatScore(f float64) string {
	switch {
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// clampRange turns Redis' inclusive start/stop (negative counts from the end)
// into indexes inside a collection of n elements. ok is false when the range
// is empty.
func clampRange(start, stop int64, n int) (lo, hi int, ok bool) {
	size := int64(n)
	if start < 0 {
		start += size
	}
	if stop < 0 {
		stop += size
	}
	start = max(start, 0)
	if start > stop || start >= size {
		return 0, 0, false
	}
	return int(start), int(min(stop, size-1)), true
}
