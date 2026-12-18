package replication

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

// Concurrent callers must see the same completed teardown, including its cause.
func closeTogether(t *testing.T, n *Node) error {
	t.Helper()
	const count = 8
	results := make(chan error, count)
	start := make(chan struct{})
	for range count {
		go func() { <-start; results <- n.Close() }()
	}
	close(start)
	deadline := time.After(8 * time.Second)
	var first error
	for i := range count {
		select {
		case err := <-results:
			if i == 0 {
				first = err
			} else if err != first {
				t.Fatalf("different Close results: %v / %v", first, err)
			}
		case <-deadline:
			t.Fatal("Close blocked")
		}
	}
	return first
}

func TestPartialClose(t *testing.T) {
	check(t, closeTogether(t, &Node{}))
	c := configs(t)[1]
	n := &Node{stopping: make(chan struct{}), done: make(chan struct{})}
	m, err := materialize(c, "partial", n)
	check(t, err)
	n.manager = m
	// Manager exists, but no FSM, consensus or serving goroutine yet.
	n.clients, err = server.New(c, m.Handle)
	check(t, err)
	check(t, closeTogether(t, n))
	if _, err := m.List(); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	select {
	case <-n.done:
	default:
		t.Fatal("cleanup incomplete")
	}
}

func TestProductionStartupCleanup(t *testing.T) {
	for _, stage := range []string{"directory", "store", "materialization", "bootstrap", "runtime", "client"} {
		t.Run(stage, func(t *testing.T) {
			cfg := configs(t)[0]
			rc := metadataConfig()
			var held net.Listener
			var want string
			switch stage {
			case "directory":
				check(t, os.WriteFile(filepath.Join(cfg.DataDir, "user"), nil, 0600))
				want = "unexpected raft root entry"
			case "store", "materialization":
				n, err := openNode(cfg, rc, io.Discard, nil)
				check(t, err)
				check(t, n.Close())
				cfg.Bootstrap = false
				if stage == "store" {
					check(t, os.Rename(filepath.Join(cfg.DataDir, "raft", "raft.db"), filepath.Join(cfg.DataDir, "raft", "saved")))
					want = "missing or unexpected consensus files"
				} else {
					check(t, os.WriteFile(filepath.Join(cfg.DataDir, "materialized", "fluxmq.mode"), nil, 0600))
					want = "incompatible mode or node identity"
				}
			case "bootstrap":
				// v2 emits a deprecated initial entry refused by our store.
				rc.ProtocolVersion = 2
				want = "invalid initial voter configuration"
			case "runtime":
				cfg.Bootstrap = false
				rc.ProtocolVersion = 2 // NewRaft requires address IDs with v2.
				want = "LocalID must be set to the network address"
			case "client":
				var err error
				held, err = net.Listen("tcp", cfg.ListenAddr)
				check(t, err)
				defer held.Close()
			}
			n, err := openNode(cfg, rc, io.Discard, nil)
			if n != nil {
				n.Close()
				t.Fatal("unexpected startup")
			}
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: %v", stage, err)
			}
			if held != nil {
				var op *net.OpError
				if !errors.As(err, &op) || op.Op != "listen" || op.Addr.String() != cfg.ListenAddr {
					t.Fatal(err)
				}
				check(t, held.Close())
			}
			voters, err := cfg.Voters()
			check(t, err)
			for _, address := range []string{voters[0].Address, cfg.ListenAddr} {
				ln, err := net.Listen("tcp", address)
				check(t, err)
				check(t, ln.Close())
			}
			if stage == "directory" || stage == "store" {
				return
			}
			// An exclusive reopen catches leaked Bolt handles on both platforms.
			path := filepath.Join(cfg.DataDir, "raft", "raft.db")
			if _, err := os.Stat(path); err != nil {
				t.Fatal(err)
			}
			reopened := make(chan error, 1)
			go func() {
				db, err := bolt.NewBoltStore(path)
				if err == nil {
					err = db.Close()
				}
				reopened <- err
			}()
			select {
			case err := <-reopened:
				check(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("database still locked")
			}
		})
	}
}

func TestShutdownWithoutQuorum(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	leader := c.leader(t)
	n := c.nodes[leader]
	_, err := c.dial(t, leader).ListTopics(t.Context())
	check(t, err)
	for i := range c.nodes {
		if i != leader {
			c.stop(t, i)
		}
	}
	before := n.LastIndex()
	result := make(chan error, 1)
	go func() {
		_, err := n.Execute(t.Context(), command.CreateTopic{Name: "isolated", Partitions: 1})
		result <- err
	}()
	until(t, "uncommitted proposal", func() bool { return n.LastIndex() > before })
	if n.raft().CommitIndex() > before || len(n.pending) == 0 {
		t.Fatal("proposal not pending")
	}
	check(t, closeTogether(t, n))
	select {
	case err := <-result:
		if !errors.Is(err, broker.ErrConsensusUncertain) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("caller still waiting")
	}
	if len(n.pending) != 0 || n.raft().State() != raft.Shutdown {
		t.Fatal("incomplete shutdown")
	}
}
