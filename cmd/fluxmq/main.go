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

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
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

func run(cfg config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s, err := server.New(cfg, func(context.Context, protocol.Request, func(int) ([]byte, error)) (protocol.Status, error) {
		return protocol.StatusUnsupportedOperation, nil
	})
	if err != nil {
		return err
	}
	defer s.Shutdown()
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("start TCP transport: %w", err)
	}
	log.Printf("FluxMQ %s listening on %s (TCP transport only, broker operations unsupported)", cfg.BrokerID, ln.Addr())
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
	if err == nil {
		log.Print("FluxMQ TCP transport stopped")
	}
	return err
}
