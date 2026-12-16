package server

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/sandeep2194/goredis/internal/resp"
)

const (
	// flushThreshold bounds how many replies a long pipeline may buffer
	// before they are sent.
	flushThreshold = 64 << 10
	// pushQueueLen is how many pub/sub messages may wait for a slow
	// subscriber before it is disconnected, like Redis' output buffer limit.
	pushQueueLen = 4096
)

// client is one connection. Its goroutine reads and executes commands; for a
// subscriber a second goroutine delivers published messages.
type client struct {
	s    *Server
	conn net.Conn // nil for the replay client
	id   int64
	r    *resp.Reader

	// wmu guards w. The command goroutine holds it while it runs a command
	// and the delivery goroutine while it sends a message, so replies and
	// pushed messages never interleave inside one message.
	wmu sync.Mutex
	w   *resp.Writer

	tx       *txState
	channels map[string]struct{} // only touched by the command goroutine
	patterns map[string]struct{}

	push     chan []byte
	pushOnce sync.Once
	done     chan struct{}
	quit     bool
}

type txState struct {
	queue  [][]string
	failed bool // a queued command was invalid: EXEC must refuse
}

func newClient(s *Server, conn net.Conn, out io.Writer) *client {
	c := &client{
		s:        s,
		conn:     conn,
		id:       s.nextID.Add(1),
		w:        resp.NewWriter(out),
		channels: map[string]struct{}{},
		patterns: map[string]struct{}{},
		done:     make(chan struct{}),
	}
	if conn != nil {
		c.r = resp.NewReader(flushBeforeBlocking{c})
	}
	return c
}

// flushBeforeBlocking sends buffered replies just before the connection is
// read, which is the moment the server would otherwise wait with replies
// unsent. A pipelined batch is therefore answered with one write, and a lone
// command is answered at once.
type flushBeforeBlocking struct{ c *client }

func (f flushBeforeBlocking) Read(p []byte) (int, error) {
	if err := f.c.flush(); err != nil {
		return 0, err
	}
	return f.c.conn.Read(p)
}

func (c *client) flush() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.w.Flush()
}

// interrupt makes a blocked read fail now and bounds how long replies may
// still take to send. Used at shutdown.
func (c *client) interrupt(writeDeadline time.Time) {
	if err := c.conn.SetReadDeadline(time.Now()); err != nil {
		c.s.log.Debug("set read deadline", "err", err)
	}
	if err := c.conn.SetWriteDeadline(writeDeadline); err != nil {
		c.s.log.Debug("set write deadline", "err", err)
	}
}

// serve runs the connection until the client leaves, misbehaves or the
// server shuts down.
func (c *client) serve() {
	defer c.close()
	for !c.quit {
		args, err := c.r.ReadCommand()
		if err != nil {
			c.readFailed(err)
			return
		}
		if len(args) == 0 {
			continue
		}
		c.wmu.Lock()
		c.dispatch(args)
		var werr error
		if c.w.Buffered() >= flushThreshold {
			werr = c.w.Flush()
		}
		c.wmu.Unlock()
		if werr != nil {
			return
		}
	}
	if err := c.flush(); err != nil {
		c.s.log.Debug("flush on quit", "err", err)
	}
}

func (c *client) readFailed(err error) {
	var pe *resp.ProtocolError
	if errors.As(err, &pe) {
		c.wmu.Lock()
		c.w.Error("ERR " + pe.Error())
		if ferr := c.w.Flush(); ferr != nil {
			c.s.log.Debug("flush protocol error", "err", ferr)
		}
		c.wmu.Unlock()
		return
	}
	var ne net.Error
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) &&
		!errors.Is(err, net.ErrClosed) && !(errors.As(err, &ne) && ne.Timeout()) {
		c.s.log.Debug("connection read failed", "err", err)
	}
}

func (c *client) close() {
	c.s.hub.drop(c)
	close(c.done)
	if err := c.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		c.s.log.Debug("close connection", "err", err)
	}
	c.s.unregister(c)
}

// dispatch checks and runs one command. The caller holds wmu.
func (c *client) dispatch(args []string) {
	name := lower(args[0])
	cmd := commands[name]
	switch {
	case cmd == nil:
		c.txFail()
		c.w.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
		return
	case !cmd.arityOK(len(args)):
		c.txFail()
		c.w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
		return
	case c.subscribed() && !cmd.inSubscribeMode:
		c.w.Error(fmt.Sprintf("ERR Can't execute '%s': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context", name))
		return
	case c.tx != nil && cmd.noTx:
		c.txFail()
		c.w.Error(fmt.Sprintf("ERR Command '%s' not allowed inside a transaction", name))
		return
	case c.tx != nil && !cmd.txControl:
		c.tx.queue = append(c.tx.queue, args)
		c.w.Simple("QUEUED")
		return
	}
	c.s.run(c, cmd, args)
}

func (c *client) txFail() {
	if c.tx != nil {
		c.tx.failed = true
	}
}

func (c *client) subscribed() bool { return len(c.channels)+len(c.patterns) > 0 }

// deliver queues a pub/sub message for the subscriber's goroutine. It never
// blocks the publisher: a subscriber that cannot keep up is disconnected.
func (c *client) deliver(msg []byte) {
	select {
	case c.push <- msg:
	default:
		c.s.log.Warn("subscriber too slow; closing", "client", c.id)
		if err := c.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			c.s.log.Debug("close slow subscriber", "err", err)
		}
	}
}

// startPush starts the delivery goroutine on the first subscription.
func (c *client) startPush() {
	c.pushOnce.Do(func() {
		c.push = make(chan []byte, pushQueueLen)
		go func() {
			for {
				select {
				case <-c.done:
					return
				case msg := <-c.push:
					c.wmu.Lock()
					c.w.Raw(msg)
					err := c.w.Flush()
					c.wmu.Unlock()
					if err != nil {
						return
					}
				}
			}
		}()
	})
}

func lower(s string) string { return strings.ToLower(s) }
