package replication

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

var entryCodec = command.Codec{MaxKeySize: 64 << 10, MaxValueSize: 1 << 20}

// Decode test commands before submitting through the normal admission path.
func (n *Node) propose(ctx context.Context, data []byte) (Result, error) {
	if uint64(len(data)) > n.fsm.codec.MaxEncodedSize() {
		return Result{}, ErrSize
	}
	cmd, err := n.fsm.codec.Decode(data)
	if err != nil {
		return Result{}, err
	}
	return n.submit(ctx, cmd)
}

func verification(cmd command.Command, l *raft.Log, state Result) (Result, error) {
	_, ok := cmd.(command.CreateTopic)
	state.Rejected = !ok
	state.Digest = sha256.Sum256(append(state.Digest[:], l.Data...))
	state.Count++
	return state, nil
}
func newVerifier() *machine { return newMachine(entryCodec, verification) }
func open(c config.Config, rc *raft.Config, out io.Writer) (*Node, error) {
	return openNode(c, rc, out, verification)
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func configs(t *testing.T) [3]config.Config {
	t.Helper()
	var cfg [3]config.Config
	var addr [6]string
	for i := range addr {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		check(t, err)
		defer ln.Close()
		addr[i] = ln.Addr().String()
	}
	for i := range cfg {
		c := config.RegisterFlags(flag.NewFlagSet("test", flag.ContinueOnError))
		c.Mode = "raft"
		c.ListenAddr = addr[i+3]
		c.BrokerID = fmt.Sprintf("n%d", i)
		c.DataDir = t.TempDir()
		c.RaftMembers = fmt.Sprintf("n0=%s,n1=%s,n2=%s", addr[0], addr[1], addr[2])
		c.Bootstrap = i == 0
		cfg[i] = *c
	}
	return cfg
}

func start(t *testing.T, c config.Config) *Node {
	t.Helper()
	rc := raft.DefaultConfig()
	rc.HeartbeatTimeout = 300 * time.Millisecond
	rc.ElectionTimeout = 400 * time.Millisecond
	rc.LeaderLeaseTimeout = 180 * time.Millisecond
	rc.CommitTimeout = 15 * time.Millisecond
	n, err := open(c, rc, io.Discard)
	check(t, err)
	t.Cleanup(func() {
		if err := n.Close(); err != nil {
			t.Error(err)
		}
	})
	return n
}

func until(t *testing.T, what string, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s", what)
		case <-ticker.C:
		}
	}
}

type cluster struct {
	cfg   [3]config.Config
	nodes [3]*Node
}

func (c *cluster) restart(t *testing.T, i int) {
	c.nodes[i] = start(t, c.cfg[i])
	c.cfg[i].Bootstrap = false
}

func (c *cluster) stop(t *testing.T, i int) {
	check(t, c.nodes[i].Close())
	c.nodes[i] = nil
}

func (c *cluster) leader(t *testing.T) int {
	t.Helper()
	leader := -1
	until(t, "converged leader", func() bool {
		leader = -1
		for i, n := range c.nodes {
			if n != nil && n.raft().State() == raft.Leader {
				if leader != -1 {
					return false
				}
				leader = i
			}
		}
		if leader < 0 {
			return false
		}
		for _, n := range c.nodes {
			if n != nil && n.Leader() != c.cfg[leader].BrokerID {
				return false
			}
		}
		return true
	})
	return leader
}

func (c *cluster) converge(t *testing.T, want Result) {
	t.Helper()
	until(t, "identical ordered verification state", func() bool {
		for _, n := range c.nodes {
			if n == nil {
				continue
			}
			got, err := n.Status()
			check(t, err)
			if got != want {
				return false
			}
		}
		return true
	})
}

func probe(t *testing.T, name string) []byte {
	b, err := entryCodec.Encode(command.CreateTopic{Name: name, Partitions: 1})
	check(t, err)
	return b
}

func TestTCPCluster(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.restart(t, i)
	}
	leader := c.leader(t)
	follower := (leader + 1) % 3
	_, err := c.nodes[follower].propose(t.Context(), probe(t, "follower"))
	if !errors.Is(err, raft.ErrNotLeader) {
		t.Fatal(err)
	}
	expected := newVerifier()
	propose := func(data []byte) Result {
		t.Helper()
		n := c.nodes[c.leader(t)]
		got, err := n.propose(t.Context(), data)
		check(t, err)
		want := expected.Apply(&raft.Log{Index: got.Index, Type: raft.LogCommand, Data: data})
		if got != want || n.raft().CommitIndex() < got.Index {
			t.Fatal(got, want)
		}
		c.converge(t, got)
		return got
	}
	first := propose(probe(t, "first"))
	if first.Count != 1 || first.Rejected {
		t.Fatal(first)
	}
	other, err := entryCodec.Encode(command.CommitOffset{Consumer: "pay", Topic: "x"})
	check(t, err)
	if !propose(other).Rejected {
		t.Fatal("expected logical rejection")
	}
	n := c.nodes[leader]
	// Raft formats the FSM error into a new snapshot error without wrapping.
	if err := n.raft().Snapshot().Error(); err == nil || !strings.Contains(err.Error(), ErrSnapshots.Error()) {
		t.Fatal(err)
	}
	i, err := n.db.FirstIndex()
	check(t, err)
	if i != 1 {
		t.Fatal("compacted history")
	}
	c.stop(t, follower)
	second := propose(probe(t, "majority"))
	c.restart(t, follower)
	c.converge(t, second)
	c.stop(t, leader)
	replacement := c.leader(t)
	if replacement == leader {
		t.Fatal("old leader")
	}
	third := propose(probe(t, "replacement"))
	t.Logf("leader n%d -> n%d, applied %d probes", leader, replacement, third.Count)
	remaining := 3 - leader - replacement
	c.stop(t, remaining)
	minority := c.nodes[replacement]
	// Submit immediately, including the interval before lease expiration.
	_, err = minority.propose(t.Context(), probe(t, "minority"))
	if err == nil || !(errors.Is(err, raft.ErrNotLeader) || errors.Is(err, ErrUncertain)) {
		t.Fatalf("minority: %v", err)
	}
	t.Logf("minority result: %v", err)
	until(t, "former leader step-down", func() bool { return minority.raft().State() != raft.Leader })
	if got, _ := minority.Status(); got != third {
		t.Fatal("minority applied without quorum")
	}
	// Restore the two voters that did not receive the uncertain proposal.
	// Only the surviving majority history is known until reconciliation.
	c.stop(t, replacement)
	c.restart(t, leader)
	c.restart(t, remaining)
	c.leader(t)
	c.converge(t, third)
	fourth := propose(probe(t, "restored"))
	c.restart(t, replacement)
	c.converge(t, fourth)
	var terms [3]uint64
	for i, n := range c.nodes {
		terms[i] = n.raft().CurrentTerm()
		c.stop(t, i)
	}
	for i := range c.nodes {
		c.restart(t, i)
		n := c.nodes[i]
		if n.LastIndex() < fourth.Index || n.raft().CurrentTerm() < terms[i] {
			t.Fatal("persistent log or term lost")
		}
	}
	c.leader(t)
	c.converge(t, fourth)
	final := propose(probe(t, "reopened"))
	t.Logf("restart count %d, last applied index %d", final.Count, final.Index)
}

func TestPendingShutdown(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.restart(t, i)
	}
	n := c.nodes[c.leader(t)]
	data := probe(t, "pending")
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if _, err := n.propose(canceled, data); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := n.propose(t.Context(), make([]byte, entryCodec.MaxEncodedSize()+1)); !errors.Is(err, ErrSize) {
		t.Fatal(err)
	}
	if _, err := n.propose(t.Context(), nil); !errors.Is(err, command.ErrInvalid) {
		t.Fatal(err)
	}
	// Pause application after admission. Timed-out requests keep their slots.
	n.fsm.mu.Lock()
	locked := true
	defer func() {
		if locked {
			n.fsm.mu.Unlock()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	_, err := n.propose(ctx, data)
	cancel()
	if !errors.Is(err, ErrUncertain) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	done := make(chan error, MaxPending)
	for range MaxPending - 1 {
		go func() { _, err := n.propose(t.Context(), data); done <- err }()
	}
	until(t, "bounded pending slots", func() bool { return len(n.pending) == MaxPending })
	if _, err := n.propose(t.Context(), data); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- n.Close() }()
	for range MaxPending - 1 {
		if err := <-done; !errors.Is(err, ErrUncertain) {
			t.Fatal(err)
		}
	}
	n.fsm.mu.Unlock()
	locked = false
	select {
	case err := <-closed:
		check(t, err)
	case <-time.After(8 * time.Second):
		t.Fatal("shutdown deadlock")
	}
	check(t, n.Close())
	if _, err := n.propose(t.Context(), data); !errors.Is(err, raft.ErrRaftShutdown) {
		t.Fatal(err)
	}
	if len(n.pending) != 0 {
		t.Fatal("leaked slots")
	}
}
