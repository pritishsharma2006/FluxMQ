package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/admin"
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
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("broker_id", cfg.BrokerID, "mode", cfg.Mode))
	if err := run(*cfg); err != nil {
		slog.Error("broker failed", "error", err)
		os.Exit(1)
	}
	slog.Info("broker stopped")
}

func run(cfg config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return serve(ctx, cfg)
}

func serve(ctx context.Context, cfg config.Config) (result error) {
	monitor := admin.New(cfg)
	if cfg.AdminAddr != "" {
		ln, err := net.Listen("tcp", cfg.AdminAddr)
		if err != nil {
			return fmt.Errorf("start admin HTTP: %w", err)
		}
		httpd := &http.Server{
			Handler: monitor, MaxHeaderBytes: 8192,
			ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
		}
		go func() {
			if err := httpd.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("admin listener failed", "error", err)
			}
		}()
		defer httpd.Close()
		slog.Info("admin listening", "address", ln.Addr().String(), "state", "recovering")
	}
	if cfg.Mode == "raft" {
		node, err := replication.Open(cfg)
		if err != nil {
			return fmt.Errorf("start experimental Raft: %w", err)
		}
		monitor.Replicated(node)
		slog.Info("broker listening", "address", cfg.ListenAddr, "last_index", node.LastIndex())
		select {
		case <-ctx.Done():
			monitor.Stop()
		case <-node.Done():
		}
		return node.Close()
	}
	manager, err := broker.OpenTopicManager(cfg)
	if err != nil {
		return fmt.Errorf("open standalone broker: %w", err)
	}
	defer func() {
		result = errors.Join(result, manager.Close())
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
	monitor.Standalone(manager)
	slog.Info("broker listening", "address", ln.Addr().String())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	select {
	case err = <-done:
		monitor.Stop()
	case <-ctx.Done():
		monitor.Stop()
		s.Shutdown()
		err = <-done
		if errors.Is(err, net.ErrClosed) {
			err = nil
		}
	}
	return err
}
