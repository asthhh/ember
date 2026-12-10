// Command ember runs a Redis-compatible server.
//
//	ember -addr :6380 -appendonly=true -appendfsync everysec
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/yourname/ember/internal/aof"
	"github.com/yourname/ember/internal/server"
)

func main() {
	addr := flag.String("addr", ":6380", "address to listen on (6380, so it does not clash with a real Redis on 6379)")
	appendonly := flag.Bool("appendonly", true, "persist every write to an append-only file")
	aofPath := flag.String("aof", "appendonly.aof", "path of the append-only file")
	fsync := flag.String("appendfsync", "everysec", "when to fsync the AOF: always | everysec | no")
	version := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *version {
		fmt.Println("ember", server.Version)
		return
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	policy, err := aof.ParsePolicy(*fsync)
	if err != nil {
		log.Error("bad flag", "err", err)
		os.Exit(2)
	}

	cfg := server.Config{Addr: *addr, AppendFsync: policy, Logger: log}
	if *appendonly {
		cfg.AOFPath = *aofPath
	}
	srv, err := server.New(cfg)
	if err != nil {
		log.Error("startup failed", "err", err)
		os.Exit(1)
	}
	if err := srv.Listen(); err != nil {
		log.Error("cannot listen", "addr", *addr, "err", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, banner, server.Version, srv.Addr())
	log.Info("ready to accept connections", "addr", srv.Addr().String(),
		"aof", cfg.AOFPath, "appendfsync", policy.String())

	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		s := <-sig
		log.Info("shutting down", "signal", s.String())
		srv.Close()
	}()

	if err := srv.Serve(); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
	// Serve returns as soon as the listener closes; Close waits until clients
	// are gone and the AOF is flushed to disk.
	if err := srv.Close(); err != nil {
		log.Error("shutdown", "err", err)
		os.Exit(1)
	}
	log.Info("bye")
}

const banner = `
   ___  ____ ___  / /_  ___  _____
  / _ \/ __ ` + "`" + `__ \/ __ \/ _ \/ ___/   ember %s
 /  __/ / / / / / /_/ /  __/ /       a Redis-compatible server in Go
 \___/_/ /_/ /_/_.___/\___/_/        listening on %s

`
