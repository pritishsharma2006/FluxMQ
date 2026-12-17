package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

func main() {
	cfg := config.RegisterFlags(flag.CommandLine)
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "unexpected argument: %q\n", flag.Arg(0))
		os.Exit(2)
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "invalid configuration:", err)
		os.Exit(2)
	}
	if err := run(*cfg); err != nil {
		log.Fatal(err)
	}
}

func run(cfg config.Config) (result error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if cfg.Mode == "raft" {
		node, err := replication.Open(cfg)
		if err != nil {
			return fmt.Errorf("start experimental Raft: %w", err)
		}
		log.Printf("experimental Raft node %s started, persistent last index %d, client listener disabled", cfg.BrokerID, node.LastIndex())
		select {
		case <-ctx.Done():
		case <-node.Failed():
		}
		closeErr := node.Close()
		_, failure := node.Status()
		log.Printf("experimental Raft node %s stopped", cfg.BrokerID)
		return errors.Join(failure, closeErr)
	}
	manager, err := broker.OpenTopicManager(cfg)
	if err != nil {
		return fmt.Errorf("open standalone broker: %w", err)
	}
	defer func() {
		result = errors.Join(result, manager.Close())
		if result == nil {
			log.Print("FluxMQ standalone broker stopped")
		}
	}()
	s, err := server.New(cfg, manager.Handle)
	if err != nil {
		return err
	}
	defer s.Shutdown()
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("start TCP transport: %w", err)
	}
	log.Printf("FluxMQ standalone broker %s listening on %s (unauthenticated TCP, trusted networks only)", cfg.BrokerID, ln.Addr())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	select {
	case err = <-done:
	case <-ctx.Done():
		s.Shutdown()
		err = <-done
		if errors.Is(err, net.ErrClosed) {
			err = nil
		}
	}
	return err
}
