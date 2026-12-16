package main

import (
	"flag"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

func TestStartupFailureClosesStorage(t *testing.T) {
	cfg := config.RegisterFlags(flag.NewFlagSet("startup", flag.ContinueOnError))
	cfg.DataDir = t.TempDir()
	m, err := broker.OpenTopicManager(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Create("a", 1); err != nil {
		m.Close()
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	// Force a bind failure after opening the published partition.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cfg.ListenAddr = ln.Addr().String()
	if err := run(*cfg); err == nil || !strings.Contains(err.Error(), "start TCP transport") {
		t.Fatalf("expected listener failure, got %v", err)
	}
	// On Windows a leaked log handle would prevent this rename.
	path := filepath.Join(cfg.DataDir, "topics", "a", "partition-000000", "00000000000000000000.log")
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := run(*cfg); err == nil || !strings.Contains(err.Error(), "open standalone broker") {
		t.Fatalf("expected storage validation before bind, got %v", err)
	}
}
