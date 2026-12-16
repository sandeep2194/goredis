// Package server speaks the Redis protocol over TCP on top of the store.
//
// Concurrency model: one goroutine per connection parses commands and writes
// replies, and one mutex serialises command execution, so every command (and
// every MULTI/EXEC block) is atomic, as in Redis' single-threaded core.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sandeep2194/goredis/internal/aof"
	"github.com/sandeep2194/goredis/internal/store"
)

// Config holds the server settings. Zero values mean the defaults.
type Config struct {
	// AOFPath enables persistence when not empty.
	AOFPath string
	// Fsync is the append-only file sync policy (default everysec).
	Fsync aof.Policy
	// SweepInterval is how often the active expiry sweeper runs (default 100ms).
	SweepInterval time.Duration
	// RewriteMinSize and RewritePercent trigger an automatic AOF rewrite when
	// the file is at least RewriteMinSize bytes and RewritePercent percent
	// bigger than after the last rewrite (defaults 64 MiB and 100). A negative
	// RewritePercent turns automatic rewrites off.
	RewriteMinSize int64
	RewritePercent int
	// Now is the clock; nil means time.Now. Tests inject their own.
	Now    func() time.Time
	Logger *slog.Logger
}

func (c *Config) setDefaults() {
	if c.Fsync == "" {
		c.Fsync = aof.EverySec
	}
	if c.SweepInterval <= 0 {
		c.SweepInterval = 100 * time.Millisecond
	}
	if c.RewriteMinSize == 0 {
		c.RewriteMinSize = 64 << 20
	}
	if c.RewritePercent == 0 {
		c.RewritePercent = 100
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
}

const (
	sweepSample = 20 // keys sampled per round, as in Redis
	sweepRounds = 16 // rounds per tick at most, so the lock is never held long
	// shutdownGrace is how long a connection with unsent replies gets to
	// receive them once shutdown starts.
	shutdownGrace = 5 * time.Second
)

// Server is a Redis-compatible server.
type Server struct {
	cfg Config
	log *slog.Logger

	// mu serialises command execution. It guards db, pending and the stats.
	mu      sync.Mutex
	db      *store.DB
	aof     *aof.Log
	pending [][]string // commands to append to the AOF once the current command finishes
	expired int64      // keys removed by expiry, for INFO

	hub *hub

	connsMu sync.Mutex
	conns   map[*client]struct{}
	closing bool

	started   time.Time
	nextID    atomic.Int64
	totalConn atomic.Int64
	totalCmds atomic.Int64
}

// New creates a server. With an AOFPath it opens the file and replays it, so
// the dataset is back before the first client connects.
func New(cfg Config) (*Server, error) {
	cfg.setDefaults()
	s := &Server{
		cfg:     cfg,
		log:     cfg.Logger,
		hub:     newHub(),
		conns:   make(map[*client]struct{}),
		started: time.Now(),
	}
	s.db = store.New(cfg.Now, s.onExpire)
	if cfg.AOFPath == "" {
		return s, nil
	}
	l, err := aof.Open(cfg.AOFPath, cfg.Fsync, cfg.Logger)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	n, err := s.replay(l)
	if err != nil {
		return nil, errors.Join(err, l.Close())
	}
	s.aof = l // only now: replayed commands must not be appended again
	s.log.Info("aof loaded", "commands", n, "keys", s.db.Len(), "took", time.Since(started).Round(time.Millisecond))
	return s, nil
}

func (s *Server) replay(l *aof.Log) (int, error) {
	rc := newClient(s, nil, io.Discard)
	n := 0
	var txStart int64
	err := l.Replay(func(args []string, offset int64) error {
		if commands[lower(args[0])] == nil {
			return fmt.Errorf("unknown command %q", args[0])
		}
		if rc.tx == nil {
			txStart = offset
		}
		rc.dispatch(args)
		rc.w.Discard()
		n++
		return nil
	})
	s.pending = nil
	if err == nil && rc.tx != nil {
		// The file ends inside a MULTI block: a crash cut the transaction.
		// It never committed, so it is dropped as a whole.
		s.log.Warn("aof ends inside a transaction; dropping it", "offset", txStart)
		err = l.Truncate(txStart)
	}
	return n, err
}

// onExpire runs under mu whenever a key is removed because it expired: the
// removal is logged as a DEL so replay does not depend on the clock.
func (s *Server) onExpire(key string) {
	s.expired++
	if s.aof == nil {
		return
	}
	s.pending = append(s.pending, []string{"DEL", key})
}

// commitLocked appends the commands a finished command asked to log and
// returns the log sequence number to wait for (0 if nothing was appended).
// The caller holds mu, which keeps the file in execution order.
func (s *Server) commitLocked() uint64 {
	if len(s.pending) == 0 {
		return 0
	}
	var seq uint64
	if s.aof != nil {
		var err error
		if seq, err = s.aof.Append(s.pending); err != nil {
			// The reply may already be written to the client; the write is
			// lost. Redis aborts the process here under fsync always.
			s.log.Error("aof append failed; recent writes are not durable", "err", err)
		}
	}
	clear(s.pending)
	s.pending = s.pending[:0]
	return seq
}

// waitDurable blocks, outside the big lock, until a write is on disk when the
// policy is fsync always. The reply is still only buffered at this point, so
// the client is not answered before its write is safe.
func (s *Server) waitDurable(seq uint64) {
	if seq == 0 || s.aof == nil || s.aof.Policy() != aof.Always {
		return
	}
	if err := s.aof.Sync(seq); err != nil {
		s.log.Error("aof fsync failed; recent writes are not durable", "err", err)
	}
}

// Serve accepts connections on l until ctx is cancelled or the listener
// fails. On cancellation it shuts down gracefully: it stops accepting,
// lets every command in progress finish and its reply be sent, stops the
// sweeper and syncs and closes the append-only file, then returns nil.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	sweepCtx, stopSweep := context.WithCancel(context.WithoutCancel(ctx))
	var sweeper sync.WaitGroup
	sweeper.Go(func() { s.sweepLoop(sweepCtx) })

	var clients sync.WaitGroup
	serveErr := s.acceptLoop(ctx, l, &clients)

	s.closeConnections()
	clients.Wait()
	stopSweep()
	sweeper.Wait()
	if s.aof != nil {
		if err := s.aof.Close(); err != nil {
			serveErr = errors.Join(serveErr, fmt.Errorf("closing aof: %w", err))
		}
	}
	return serveErr
}

func (s *Server) acceptLoop(ctx context.Context, l net.Listener, clients *sync.WaitGroup) error {
	stop := context.AfterFunc(ctx, func() {
		if err := l.Close(); err != nil {
			s.log.Debug("closing listener", "err", err)
		}
	})
	defer stop()
	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			// Out of file descriptors and similar: wait, do not spin or die.
			s.log.Error("accept", "err", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		c := newClient(s, conn, conn)
		if !s.register(c) {
			if err := conn.Close(); err != nil {
				s.log.Debug("closing refused connection", "err", err)
			}
			continue
		}
		clients.Go(c.serve)
	}
}

func (s *Server) register(c *client) bool {
	s.connsMu.Lock()
	defer s.connsMu.Unlock()
	if s.closing {
		return false
	}
	s.conns[c] = struct{}{}
	s.totalConn.Add(1)
	return true
}

func (s *Server) unregister(c *client) {
	s.connsMu.Lock()
	delete(s.conns, c)
	s.connsMu.Unlock()
}

// closeConnections makes every blocked read return now. A client in the middle
// of a command finishes it; the reply is flushed before its goroutine ends.
func (s *Server) closeConnections() {
	s.connsMu.Lock()
	s.closing = true
	for c := range s.conns {
		c.interrupt(time.Now().Add(shutdownGrace))
	}
	s.connsMu.Unlock()
}

func (s *Server) sweepLoop(ctx context.Context) {
	t := time.NewTicker(s.cfg.SweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.mu.Lock()
			s.db.ActiveExpire(sweepSample, sweepRounds)
			s.commitLocked()
			s.mu.Unlock()
			s.maybeRewrite()
		}
	}
}

// maybeRewrite compacts the append-only file once it has grown enough.
func (s *Server) maybeRewrite() {
	if s.aof == nil || s.cfg.RewritePercent < 0 {
		return
	}
	size, base := s.aof.Size(), s.aof.BaseSize()
	if size < s.cfg.RewriteMinSize || size < base+base*int64(s.cfg.RewritePercent)/100 {
		return
	}
	s.log.Info("rewriting aof", "size", size, "base", base)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.aof.Rewrite(s.snapshot); err != nil {
		s.log.Error("aof rewrite failed", "err", err)
	}
}

// snapshot writes the commands that rebuild the dataset. The caller holds mu.
func (s *Server) snapshot(e *aof.Emitter) {
	const batch = 64
	s.db.Each(func(key string, val any, expireAt int64) {
		switch v := val.(type) {
		case string:
			e.Command("SET", key, v)
		case *store.List:
			for i := 0; i < v.Len(); i += batch {
				e.Command(append([]string{"RPUSH", key}, v.Slice(i, min(i+batch, v.Len())-1)...)...)
			}
		case store.Hash:
			args := []string{"HSET", key}
			for f, fv := range v {
				args = append(args, f, fv)
				if len(args) >= 2+2*batch {
					e.Command(args...)
					args = args[:2]
				}
			}
			if len(args) > 2 {
				e.Command(args...)
			}
		case store.Set:
			args := []string{"SADD", key}
			for m := range v {
				args = append(args, m)
				if len(args) >= 2+batch {
					e.Command(args...)
					args = args[:2]
				}
			}
			if len(args) > 2 {
				e.Command(args...)
			}
		case *store.ZSet:
			for i := 0; i < v.Len(); i += batch {
				args := []string{"ZADD", key}
				for _, m := range v.RangeByRank(i, min(i+batch, v.Len())-1, false) {
					args = append(args, formatScore(m.Score), m.Name)
				}
				e.Command(args...)
			}
		}
		if expireAt != 0 {
			e.Command("PEXPIREAT", key, strconv.FormatInt(expireAt, 10))
		}
	})
}
