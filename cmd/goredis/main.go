// Command goredis runs a Redis-compatible server.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sandeep2194/goredis/internal/aof"
	"github.com/sandeep2194/goredis/internal/server"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "goredis:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("goredis", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:6379", "address to listen on")
	aofPath := fs.String("aof", "", "append-only file; persistence is off when empty")
	fsync := fs.String("fsync", "everysec", "AOF fsync policy: always, everysec or no")
	rewriteMin := fs.Int64("aof-rewrite-min-size", 64<<20, "smallest AOF size, in bytes, that triggers an automatic rewrite")
	rewritePct := fs.Int("aof-rewrite-percentage", 100, "growth since the last rewrite, in percent, that triggers one; negative turns it off")
	sweep := fs.Duration("sweep-interval", 100*time.Millisecond, "how often expired keys are sampled and removed")
	verbose := fs.Bool("v", false, "log debug messages")
	if err := fs.Parse(args); err != nil {
		return err
	}
	policy, err := aof.ParsePolicy(*fsync)
	if err != nil {
		return err
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	srv, err := server.New(server.Config{
		AOFPath:        *aofPath,
		Fsync:          policy,
		SweepInterval:  *sweep,
		RewriteMinSize: *rewriteMin,
		RewritePercent: *rewritePct,
		Logger:         logger,
	})
	if err != nil {
		return err
	}

	lc := net.ListenConfig{}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	l, err := lc.Listen(ctx, "tcp", *addr)
	if err != nil {
		return err
	}
	logger.Info("listening", "addr", l.Addr().String(), "aof", *aofPath, "fsync", string(policy))
	if err := srv.Serve(ctx, l); err != nil {
		return err
	}
	logger.Info("shut down cleanly")
	return nil
}
