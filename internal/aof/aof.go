// Package aof is the append-only file: every write command is appended in the
// RESP form clients send, and replayed in order when the server starts.
package aof

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/sandeep2194/goredis/internal/resp"
)

// Policy says when appended data is forced to disk with fsync.
type Policy string

// The fsync policies, named as in Redis.
const (
	// Always syncs before Append returns: nothing acknowledged is ever lost,
	// at the price of one fsync per write batch.
	Always Policy = "always"
	// EverySec syncs once a second in the background: a crash loses at most
	// about a second of writes.
	EverySec Policy = "everysec"
	// Never leaves syncing to the operating system.
	Never Policy = "no"
)

// ParsePolicy converts a flag value to a Policy.
func ParsePolicy(s string) (Policy, error) {
	switch p := Policy(s); p {
	case Always, EverySec, Never:
		return p, nil
	}
	return "", fmt.Errorf("unknown fsync policy %q (want always, everysec or no)", s)
}

// Log is an open append-only file. It is safe for concurrent use.
type Log struct {
	path   string
	policy Policy
	log    *slog.Logger

	// syncMu serialises fsync calls and guards synced. It is taken before mu.
	syncMu sync.Mutex
	synced uint64 // every Append up to this sequence number is on disk

	mu       sync.Mutex
	seq      uint64 // sequence number of the last Append
	f        *os.File
	size     int64
	baseSize int64 // size after the last rewrite (or at open)
	dirty    bool  // written since the last fsync
	closed   bool

	stop chan struct{}
	done chan struct{}
}

// Open opens path for appending, creating it if needed. Call Replay before
// the first Append.
func Open(path string, policy Policy, logger *slog.Logger) (*Log, error) {
	if _, err := ParsePolicy(string(policy)); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open aof: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("stat aof: %w", err), f.Close())
	}
	l := &Log{
		path: path, policy: policy, log: logger, f: f,
		size: st.Size(), baseSize: st.Size(),
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	go l.syncLoop()
	return l, nil
}

// Size is the current file size in bytes.
func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

// BaseSize is the file size right after the last rewrite.
func (l *Log) BaseSize() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.baseSize
}

// Replay feeds every command in the file to apply, in order, with the offset
// where the command starts. A command cut
// off at the end of the file, which is what a crash during a write leaves, is
// dropped and the file is truncated before it so new writes append cleanly.
// Garbage in the middle of the file is an error: that is damage, not a crash.
func (l *Log) Replay(apply func(args []string, offset int64) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	f, err := os.Open(l.path)
	if err != nil {
		return fmt.Errorf("replay aof: %w", err)
	}
	defer f.Close()
	counter := &countingReader{r: f}
	rd := resp.NewReader(counter)
	var good int64 // offset just after the last complete command
	for {
		args, err := rd.ReadCommand()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			l.log.Warn("aof ends in a partial command; truncating", "offset", good, "size", l.size)
			return l.truncate(good)
		}
		if err != nil {
			return fmt.Errorf("aof damaged after offset %d: %w", good, err)
		}
		if len(args) > 0 {
			if err := apply(args, good); err != nil {
				return fmt.Errorf("aof command at offset %d: %w", good, err)
			}
		}
		good = counter.n - int64(rd.Buffered())
	}
}

// Truncate cuts the file to size bytes; the server uses it to drop a
// transaction that was never completed.
func (l *Log) Truncate(size int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncate(size)
}

func (l *Log) truncate(size int64) error {
	if err := l.f.Truncate(size); err != nil {
		return fmt.Errorf("truncate aof: %w", err)
	}
	l.size, l.baseSize = size, min(l.baseSize, size)
	return nil
}

// Policy returns the fsync policy.
func (l *Log) Policy() Policy { return l.policy }

// Append writes the commands as one block and returns its sequence number.
// It never waits for the disk: with the Always policy the caller releases
// whatever lock orders its writes and then calls Sync(seq), so that
// concurrent writers share one fsync (group commit).
func (l *Log) Append(cmds [][]string) (uint64, error) {
	var buf []byte
	for _, c := range cmds {
		buf = resp.AppendCommand(buf, c...)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, errors.New("aof is closed")
	}
	n, err := l.f.Write(buf)
	l.size += int64(n)
	if err != nil {
		return 0, fmt.Errorf("write aof: %w", err)
	}
	l.dirty = true
	l.seq++
	return l.seq, nil
}

// Sync returns once the Append with sequence number seq is on disk. One
// caller's fsync also covers everything appended before it started, so
// writers that arrive while an fsync is running are served by the next one
// together.
func (l *Log) Sync(seq uint64) error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	if l.synced >= seq {
		return nil
	}
	l.mu.Lock()
	target, f := l.seq, l.f
	l.dirty = false
	l.mu.Unlock()
	if err := f.Sync(); err != nil {
		return fmt.Errorf("fsync aof: %w", err)
	}
	l.synced = target
	return nil
}

func (l *Log) syncLocked() error {
	if !l.dirty {
		return nil
	}
	if err := l.f.Sync(); err != nil {
		return fmt.Errorf("fsync aof: %w", err)
	}
	l.dirty = false
	return nil
}

func (l *Log) syncLoop() {
	defer close(l.done)
	if l.policy != EverySec {
		<-l.stop
		return
	}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
			l.mu.Lock()
			if !l.closed {
				if err := l.syncLocked(); err != nil {
					l.log.Error("background fsync failed", "err", err)
				}
			}
			l.mu.Unlock()
		}
	}
}

// Rewrite replaces the file with a compact one: fn writes the commands that
// rebuild the current dataset. The new file is written beside the old one,
// synced, and renamed over it, so a crash at any point leaves one complete
// file. The caller must hold off every writer while Rewrite runs, otherwise
// commands appended in between are lost.
func (l *Log) Rewrite(fn func(e *Emitter)) error {
	l.syncMu.Lock() // no fsync may run on the file being replaced
	defer l.syncMu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return errors.New("aof is closed")
	}
	tmpPath := l.path + ".rewrite"
	tmp, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create rewrite file: %w", err)
	}
	em := &Emitter{w: bufio.NewWriterSize(tmp, 256<<10)}
	fn(em)
	err = em.err
	if err == nil {
		err = em.w.Flush()
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return errors.Join(fmt.Errorf("write rewrite file: %w", err), os.Remove(tmpPath))
	}
	if err = os.Rename(tmpPath, l.path); err != nil {
		return errors.Join(fmt.Errorf("install rewritten aof: %w", err), os.Remove(tmpPath))
	}
	// The old descriptor now points at the unlinked file: switch to the new one.
	nf, err := os.OpenFile(l.path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("reopen aof: %w", err)
	}
	if err = l.f.Close(); err != nil {
		l.log.Warn("closing the old aof", "err", err)
	}
	l.f, l.size, l.baseSize, l.dirty, l.synced = nf, em.n, em.n, false, l.seq
	return nil
}

// Close syncs and closes the file.
func (l *Log) Close() error {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.stop)
	err := errors.Join(l.f.Sync(), l.f.Close())
	l.mu.Unlock()
	<-l.done
	return err
}

// Emitter writes commands during a rewrite; the first error sticks.
type Emitter struct {
	w   *bufio.Writer
	buf []byte
	n   int64
	err error
}

// Command writes one command.
func (e *Emitter) Command(args ...string) {
	if e.err != nil {
		return
	}
	e.buf = resp.AppendCommand(e.buf[:0], args...)
	n, err := e.w.Write(e.buf)
	e.n += int64(n)
	e.err = err
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
