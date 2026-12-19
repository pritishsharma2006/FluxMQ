// Package testcluster provides loopback fixtures for three real Raft voters.
package testcluster

import (
	"flag"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
)

func Check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func Configs(t *testing.T) [3]config.Config {
	t.Helper()
	var addr [6]string
	for i := range addr {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		Check(t, err)
		defer ln.Close()
		addr[i] = ln.Addr().String()
	}
	var cfg [3]config.Config
	for i := range cfg {
		c := config.RegisterFlags(flag.NewFlagSet("voter", flag.ContinueOnError))
		c.Mode = "raft"
		c.BrokerID = fmt.Sprintf("n%d", i)
		c.ListenAddr = addr[i+3]
		c.RaftBind = addr[i]
		c.RaftMembers = fmt.Sprintf("n0=%s,n1=%s,n2=%s", addr[0], addr[1], addr[2])
		c.Bootstrap = i == 0
		c.DataDir = t.TempDir()
		cfg[i] = *c
	}
	return cfg
}

func Until(t *testing.T, what string, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-deadline.C:
			t.Fatalf("timeout waiting for %s", what)
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-tick.C:
		}
	}
}

// Leader requires agreement among the specified live voters.
func Leader(t *testing.T, nodes [3]*replication.Node, voters ...int) int {
	t.Helper()
	var leader int
	Until(t, "agreed leader", func() bool {
		id := nodes[voters[0]].Leader()
		for _, i := range voters {
			Healthy(t, nodes[i])
			if nodes[i].Leader() != id {
				return false
			}
		}
		for _, i := range voters {
			if id == fmt.Sprintf("n%d", i) {
				leader = i
				return true
			}
		}
		return false
	})
	return leader
}

func Healthy(t *testing.T, n *replication.Node) uint64 {
	t.Helper()
	select {
	case <-n.Done():
		t.Fatal("unexpected voter shutdown")
	default:
	}
	state, err := n.Status()
	Check(t, err)
	return state.Index
}

func Dial(t *testing.T, c config.Config) *client.Client {
	t.Helper()
	cfg := client.DefaultConfig()
	cfg.Address = c.ListenAddr
	cli, err := client.Dial(t.Context(), cfg)
	Check(t, err)
	t.Cleanup(func() { cli.Close() })
	return cli
}

func Fetch(t *testing.T, c *client.Client) client.FetchResult {
	t.Helper()
	got, err := c.Fetch(t.Context(), client.FetchRequest{Topic: "orders", MaxRecords: 16, MaxBytes: 4096})
	Check(t, err)
	return got
}

func Position(t *testing.T, c *client.Client, want uint64) {
	t.Helper()
	pos, found, err := c.GetCommittedOffset(t.Context(), "billing", "orders", 0)
	Check(t, err)
	if !found || pos != want {
		t.Fatalf("position %d found=%v, want %d", pos, found, want)
	}
}
