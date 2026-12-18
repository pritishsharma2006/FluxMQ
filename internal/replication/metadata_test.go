package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

func metadataConfig() *raft.Config {
	rc := raft.DefaultConfig()
	rc.HeartbeatTimeout = 500 * time.Millisecond
	rc.ElectionTimeout = 600 * time.Millisecond
	rc.LeaderLeaseTimeout = 350 * time.Millisecond
	rc.CommitTimeout = 15 * time.Millisecond
	return rc
}

func (c *cluster) boot(t *testing.T, i int) {
	t.Helper()
	n, err := openNode(c.cfg[i], metadataConfig(), io.Discard, nil)
	check(t, err)
	c.cfg[i].Bootstrap = false
	c.nodes[i] = n
	t.Cleanup(func() {
		if err := n.Close(); err != nil && !errors.Is(err, broker.ErrStopped) {
			t.Error(err)
		}
	})
}

func (c *cluster) dial(t *testing.T, i int) *client.Client {
	t.Helper()
	cc := client.DefaultConfig()
	cc.Address = c.cfg[i].ListenAddr
	cli, err := client.Dial(t.Context(), cc)
	check(t, err)
	t.Cleanup(func() { cli.Close() })
	return cli
}

func status(t *testing.T, err error, want client.Status) {
	t.Helper()
	var e *client.BrokerError
	if !errors.As(err, &e) || e.Status != want || errors.Is(err, client.ErrUncertain) {
		t.Fatalf("want status %d, got %v", want, err)
	}
}

func listing(t *testing.T, cli *client.Client, want ...client.Topic) {
	t.Helper()
	got, err := cli.ListTopics(t.Context())
	check(t, err)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func generation(t *testing.T, c config.Config) string {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(c.DataDir, "materialized", "run-*"))
	check(t, err)
	if len(dirs) != 1 {
		t.Fatal(dirs)
	}
	return dirs[0]
}

func TestMetadataCluster(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.cfg {
		c.cfg[i].MaxTopics = 4
		c.cfg[i].MaxTotalPartitions = 5
		c.boot(t, i)
	}
	ctx := t.Context()
	leader := c.leader(t)
	follower := (leader + 1) % 3
	cli := c.dial(t, leader)
	other := c.dial(t, follower)
	status(t, other.CreateTopic(ctx, "x", 1), client.StatusNotLeader)
	_, err := other.ListTopics(ctx)
	status(t, err, client.StatusNotLeader)
	_, err = other.Produce(ctx, "x", 0, nil, nil)
	status(t, err, client.StatusNotLeader)
	_, err = other.Fetch(ctx, client.FetchRequest{Topic: "x", MaxRecords: 1, MaxBytes: 512})
	status(t, err, client.StatusNotLeader)
	status(t, other.CommitOffset(ctx, "pay", "x", 0, 0), client.StatusNotLeader)
	_, _, err = other.GetCommittedOffset(ctx, "pay", "x", 0)
	status(t, err, client.StatusNotLeader)

	check(t, cli.CreateTopic(ctx, "orders", 2))
	n := c.nodes[leader]
	state, err := n.Status()
	check(t, err)
	if state.Index == 0 || n.raft().CommitIndex() < state.Index {
		t.Fatal(state)
	}
	c.converge(t, state)
	orders := client.Topic{Name: "orders", Partitions: 2}
	for i, node := range c.nodes {
		md, err := node.manager.Lookup("orders")
		check(t, err)
		if md.PartitionCount != 2 {
			t.Fatal(md)
		}
		for id := range 2 {
			path := filepath.Join(generation(t, c.cfg[i]), "topics", "orders", fmt.Sprintf("partition-%06d", id), "00000000000000000000.log")
			if _, err := os.Stat(path); err != nil {
				t.Fatal(err)
			}
		}
	}
	listing(t, cli, orders)
	fence, err := n.Status()
	check(t, err)
	var log raft.Log
	check(t, n.db.GetLog(fence.Index, &log))
	if fence.Index <= state.Index || n.raft().CommitIndex() < fence.Index || string(log.Data) != "\x00\x01\x00\x04" {
		t.Fatal(fence, log)
	}
	status(t, cli.CreateTopic(ctx, "orders", 2), client.StatusTopicExists)
	status(t, cli.CreateTopic(ctx, "too-many", 4), client.StatusResourceLimit)
	c.stop(t, follower)
	check(t, cli.CreateTopic(ctx, "audit", 1))
	audit := client.Topic{Name: "audit", Partitions: 1}
	c.boot(t, follower)
	state, err = n.Status()
	check(t, err)
	c.converge(t, state)
	c.stop(t, leader)
	next := c.leader(t)
	if next == leader {
		t.Fatal("failed election")
	}
	cli = c.dial(t, next)
	listing(t, cli, audit, orders)
	check(t, cli.CreateTopic(ctx, "sales", 1))
	sales := client.Topic{Name: "sales", Partitions: 1}
	state, err = c.nodes[next].Status()
	check(t, err)
	c.converge(t, state)

	// Use two SDK connections during the stale-leader lease. The former
	// leader has a local log, but cannot commit either request.
	reader := c.dial(t, next)
	remaining := 3 - next - leader
	c.stop(t, remaining)
	minority := c.nodes[next]
	before := minority.LastIndex()
	readDone := make(chan error, 1)
	go func() { _, err := reader.ListTopics(ctx); readDone <- err }()
	err = cli.CreateTopic(ctx, "ghost", 1)
	if !errors.Is(err, client.ErrUncertain) {
		t.Fatalf("expected leadership loss during submission, got %v", err)
	}
	if err := <-readDone; err == nil {
		t.Fatal("unfenced minority read")
	}
	var ghost uint64
	for i := before + 1; i <= minority.LastIndex(); i++ {
		var l raft.Log
		check(t, minority.db.GetLog(i, &l))
		if cmd, _ := entryCodec.Decode(l.Data); cmd == (command.CreateTopic{Name: "ghost", Partitions: 1}) {
			ghost = i
		}
	}
	if ghost == 0 || ghost <= minority.raft().CommitIndex() {
		t.Fatal("expected persisted uncommitted suffix", ghost)
	}
	t.Logf("uncommitted create at %d, commit index %d", ghost, minority.raft().CommitIndex())
	c.stop(t, next)
	// Elect from the two disks that never received the isolated suffix.
	c.boot(t, leader)
	c.boot(t, remaining)
	cli = c.dial(t, c.leader(t))
	listing(t, cli, audit, orders, sales)
	check(t, cli.CreateTopic(ctx, "users", 1))
	users := client.Topic{Name: "users", Partitions: 1}
	status(t, cli.CreateTopic(ctx, "extra", 1), client.StatusResourceLimit)
	c.boot(t, next)
	state, err = c.nodes[c.leader(t)].Status()
	check(t, err)
	c.converge(t, state)
	check(t, c.nodes[next].db.GetLog(ghost, &log))
	if cmd, _ := entryCodec.Decode(log.Data); cmd == (command.CreateTopic{Name: "ghost", Partitions: 1}) {
		t.Fatal("conflicting suffix survived")
	}
	for i, node := range c.nodes {
		if _, err := node.manager.Lookup("ghost"); !errors.Is(err, broker.ErrTopicNotFound) {
			t.Fatal(err)
		}
		c.stop(t, i)
	}
	// Simulate a damaged old generation, a missing generation and a crash
	// during generation construction. Preserve the old evidence.
	old, err := filepath.Glob(filepath.Join(c.cfg[0].DataDir, "materialized", "run-*", "topics", "orders", "metadata.json"))
	check(t, err)
	if len(old) == 0 {
		t.Fatal("no prior metadata")
	}
	check(t, os.WriteFile(old[0], []byte("damaged"), 0600))
	check(t, os.Rename(filepath.Join(c.cfg[1].DataDir, "materialized"), filepath.Join(t.TempDir(), "saved")))
	check(t, os.Mkdir(filepath.Join(c.cfg[2].DataDir, "materialized", "run-interrupted"), 0700))
	c.boot(t, 0)
	if got, err := c.nodes[0].manager.List(); err != nil || len(got) != 0 {
		t.Fatal("applied before committed replay", got, err)
	}
	c.boot(t, 1)
	c.boot(t, 2)
	leader = c.leader(t)
	cli = c.dial(t, leader)
	listing(t, cli, audit, orders, sales, users)
	state, err = c.nodes[leader].Status()
	check(t, err)
	c.converge(t, state)
	for _, node := range c.nodes {
		got, err := node.manager.List()
		check(t, err)
		if len(got) != 4 || got[1].PartitionCount != 2 {
			t.Fatal(got)
		}
	}
	if b, err := os.ReadFile(old[0]); err != nil || string(b) != "damaged" {
		t.Fatal("previous generation modified", err)
	}
}

func TestMaterializedOwnership(t *testing.T) {
	c := configs(t)[0]
	parent := t.TempDir()
	_, err := config.ClaimDirectory(parent, "standalone")
	check(t, err)
	original := c.DataDir
	blocked := func() {
		t.Helper()
		if n, err := Open(c); err == nil {
			n.Close()
			t.Fatal("accepted unsafe root", c.DataDir)
		}
	}
	c.DataDir = filepath.Join(parent, "topics", "new")
	blocked()
	if _, err := os.Stat(filepath.Join(parent, "topics")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	c.DataDir = original + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "other"
	blocked()
	c.DataDir = original
	n, err := Open(c)
	check(t, err)
	check(t, n.Close())
	c.Bootstrap = false
	path := filepath.Join(original, "materialized", "fluxmq.mode")
	marker, err := os.ReadFile(path)
	check(t, err)
	check(t, os.WriteFile(path, []byte("standalone"), 0600))
	blocked()
	check(t, os.WriteFile(path, marker, 0600))
	c.MaxConnections++
	n, err = Open(c)
	check(t, err)
	defer n.Close()
	if n.LastIndex() != 1 {
		t.Fatal("lost initial history")
	}
}

func TestPeerCompatibility(t *testing.T) {
	c := cluster{cfg: configs(t)}
	c.cfg[2].MaxRetainedBytes++
	for i := range c.nodes {
		c.boot(t, i)
	}
	until(t, "compatible majority", func() bool { return c.nodes[0].raft().State() == raft.Leader })
	check(t, c.dial(t, 0).CreateTopic(t.Context(), "a", 1))
	until(t, "second replica", func() bool { _, err := c.nodes[1].manager.Lookup("a"); return err == nil })
	// Exercise an actual direct handshake against the incompatible voter.
	peers, err := c.cfg[0].Voters()
	check(t, err)

	var vote raft.RequestVoteResponse
	req := raft.RequestVoteRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: 3, ID: []byte("n0"), Addr: []byte(peers[0].Address)}, Term: 99}
	err = c.nodes[0].transport.RequestVote("n2", raft.ServerAddress(peers[2].Address), &req, &vote)
	if err == nil || vote.Granted || c.nodes[2].LastIndex() != 0 || c.nodes[2].raft().CurrentTerm() != 0 {
		t.Fatal(err, vote)
	}
	_, err = c.dial(t, 2).ListTopics(t.Context())
	status(t, err, client.StatusNotLeader)
	c.stop(t, 2)
	c.cfg[2].MaxRetainedBytes--
	if n, err := Open(c.cfg[2]); err == nil {
		n.Close()
		t.Fatal("changed persisted limits")
	}
}

func TestReplicaIsolation(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	leader := c.leader(t)
	failed := (leader + 1) % 3
	n := c.nodes[failed]
	path := filepath.Join(generation(t, c.cfg[failed]), "topics", "orders")
	check(t, os.Mkdir(path, 0700))
	cli := c.dial(t, leader)
	check(t, cli.CreateTopic(t.Context(), "orders", 1))
	select {
	case <-n.Done():
	case <-time.After(8 * time.Second):
		t.Fatal("failed node remained active")
	}
	if err := closeTogether(t, n); !errors.Is(err, broker.ErrStopped) || !errors.Is(err, broker.ErrTopicExists) {
		t.Fatal(err)
	}
	for _, addr := range []string{c.cfg[failed].ListenAddr, string(n.transport.LocalAddr())} {
		ln, err := net.Listen("tcp", addr)
		check(t, err)
		check(t, ln.Close())
	}
	check(t, cli.CreateTopic(t.Context(), "more", 1))
	c.boot(t, failed)
	until(t, "clean rebuild after failure", func() bool { _, err := c.nodes[failed].manager.Lookup("more"); return err == nil })
}

func TestProductionTransition(t *testing.T) {
	cfg := configs(t)
	var machines []*machine
	var managers []*broker.TopicManager
	for _, c := range cfg[:2] {
		c.MaxTopics, c.MaxTotalPartitions = 2, 3
		c.MaxRetainedBytes = 2
		m, err := materialize(c, "test", &Node{})
		check(t, err)
		t.Cleanup(func() { check(t, m.Close()) })
		machines = append(machines, newMachine(proposalCodec(c), brokerTransition(m)))
		managers = append(managers, m)
	}
	for _, cmd := range []command.CreateTopic{{Name: "../", Partitions: 1}, {Name: "x"}, {Name: "x", Partitions: 65}} {
		if _, err := entryCodec.Encode(cmd); !errors.Is(err, command.ErrInvalid) {
			t.Fatal(cmd, err)
		}
	}
	for i, step := range []struct {
		cmd       command.Command
		rejection error
		count     int
	}{
		{command.CreateTopic{Name: "a", Partitions: 1}, nil, 1},
		{command.ReadFence{}, nil, 1},
		{command.CreateTopic{Name: "a", Partitions: 1}, broker.ErrTopicExists, 1},
		{command.CreateTopic{Name: "b", Partitions: 3}, broker.ErrResourceLimit, 1},
		{command.CreateTopic{Name: "b", Partitions: 1}, nil, 2},
		{command.CreateTopic{Name: "c", Partitions: 1}, broker.ErrResourceLimit, 2},
		{command.Produce{Topic: "a", TimestampMS: 42, Value: []byte{0, 255}}, nil, 2},
		{command.CommitOffset{Consumer: "pay", Topic: "a", NextOffset: 1}, nil, 2},
		{command.Produce{Topic: "b", Value: []byte{1}}, broker.ErrResourceLimit, 2},
		{command.ReadFence{}, nil, 2},
	} {
		data, err := entryCodec.Encode(step.cmd)
		check(t, err)
		entry := &raft.Log{Type: raft.LogCommand, Index: uint64(i + 1), Data: data}
		var first []broker.Topic
		for j, f := range machines {
			got := f.Apply(entry)
			if got != (Result{Index: entry.Index, Logical: broker.Result{Rejection: step.rejection}}) {
				t.Fatal(i, j, got)
			}
			topics, err := managers[j].List()
			check(t, err)
			if len(topics) != step.count || j > 0 && !reflect.DeepEqual(first, topics) {
				t.Fatal(i, j, topics)
			}
			first = topics
		}
	}
	for i, f := range machines {
		if managers[i].RetainedBytes() != 2 {
			t.Fatal("divergent payload count")
		}
		bad := probe(t, "x")
		if i == 0 {
			bad[5] = '/'
		} else {
			bad[len(bad)-1] = 0
		}
		failure, ok := f.Apply(&raft.Log{Index: 11, Data: bad}).(error)
		if !ok || !errors.Is(failure, command.ErrInvalid) || f.Apply(&raft.Log{Index: 12, Data: probe(t, "ok")}) != failure {
			t.Fatal(failure)
		}
		select {
		case <-f.failed:
		default:
			t.Fatal("missing failure signal")
		}
	}
}

func TestLostMetadataReply(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	leader := c.leader(t)
	cli, reader := c.dial(t, leader), c.dial(t, leader)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Hold the result after durable application until the SDK has lost its reply.
	release := make(chan struct{})
	defer close(release)
	n := c.nodes[leader]
	f := n.fsm
	f.mu.Lock()
	apply := f.apply
	f.apply = func(cmd command.Command, l *raft.Log, state Result) (Result, error) {
		result, err := apply(cmd, l, state)
		if _, ok := cmd.(command.CreateTopic); ok {
			cancel()
			select {
			case <-release:
			case <-time.After(8 * time.Second):
				return Result{}, errors.New("test release timeout")
			}
		}
		return result, err
	}
	f.mu.Unlock()
	if err := cli.CreateTopic(ctx, "lost", 1); !errors.Is(err, client.ErrUncertain) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(n.pending) == 0 {
		t.Fatal("future released before application returned")
	}
	done := make(chan error, 1)
	go func() {
		got, err := reader.ListTopics(t.Context())
		if err == nil && !reflect.DeepEqual(got, []client.Topic{{Name: "lost", Partitions: 1}}) {
			err = fmt.Errorf("list after lost reply: %v", got)
		}
		done <- err
	}()
	until(t, "concurrent read fence", func() bool { return len(n.pending) == 2 })
	release <- struct{}{}
	check(t, <-done)
	state, err := n.Status()
	check(t, err)
	c.converge(t, state)
}

func TestCanceledBeforeSubmission(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	n := c.nodes[c.leader(t)]
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := n.Execute(ctx, command.CreateTopic{Name: "never", Partitions: 1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := n.manager.Lookup("never"); !errors.Is(err, broker.ErrTopicNotFound) {
		t.Fatal(err)
	}
}
