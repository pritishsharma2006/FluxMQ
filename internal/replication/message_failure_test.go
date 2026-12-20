package replication

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
)

func TestMessageSuffix(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	leader := c.leader(t)
	ctx := t.Context()
	cli := c.dial(t, leader)
	check(t, cli.CreateTopic(ctx, "x", 1))
	_, err := cli.Produce(ctx, "x", 0, nil, []byte("kept"))
	check(t, err)
	check(t, cli.CommitOffset(ctx, "pay", "x", 0, 1))
	syncCluster(t, &c, leader)
	writer, reader, lookup := c.dial(t, leader), c.dial(t, leader), c.dial(t, leader)
	for i := range c.nodes {
		if i != leader {
			c.stop(t, i)
		}
	}
	n := c.nodes[leader]
	before := n.LastIndex()
	writes, reads := make(chan error, 2), make(chan error, 2)
	go func() { _, err := cli.Produce(ctx, "x", 0, nil, []byte("ghost")); writes <- err }()
	go func() { writes <- writer.CommitOffset(ctx, "pay", "x", 0, 0) }()
	go func() {
		_, err := reader.Fetch(ctx, client.FetchRequest{Topic: "x", MaxRecords: 1, MaxBytes: 256})
		reads <- err
	}()
	go func() { _, _, err := lookup.GetCommittedOffset(ctx, "pay", "x", 0); reads <- err }()
	for range 2 {
		if err := <-writes; !errors.Is(err, client.ErrUncertain) {
			t.Fatal("minority mutation", err)
		}
		if err := <-reads; err == nil {
			t.Fatal("unfenced minority read")
		}
	}
	var produced, committed bool
	for i := before + 1; i <= n.LastIndex(); i++ {
		var l raft.Log
		check(t, n.db.GetLog(i, &l))
		cmd, err := n.fsm.codec.Decode(l.Data)
		check(t, err)
		switch cmd.(type) {
		case command.Produce:
			produced = true
		case command.CommitOffset:
			committed = true
		}
	}
	if !produced || !committed || n.raft().CommitIndex() > before {
		t.Fatal("missing conflicting suffix")
	}
	c.stop(t, leader)
	for i := range c.nodes {
		if i != leader {
			c.boot(t, i)
		}
	}
	next := c.leader(t)
	cli = c.dial(t, next)
	position(t, cli, "x", 1, true)
	if got := fetchAll(t, cli, "x", 0); len(got.Records) != 1 || string(got.Records[0].Value) != "kept" {
		t.Fatal(got)
	}
	r, err := cli.Produce(ctx, "x", 0, nil, []byte("replacement"))
	check(t, err)
	if r.Offset != 1 {
		t.Fatal(r)
	}
	check(t, cli.CommitOffset(ctx, "pay", "x", 0, 2))
	c.boot(t, leader)
	syncCluster(t, &c, next)
	for _, node := range c.nodes {
		if node.manager.RetainedBytes() != 15 {
			t.Fatal(node.manager.RetainedBytes())
		}
		for i := before + 1; i <= node.LastIndex(); i++ {
			var l raft.Log
			check(t, node.db.GetLog(i, &l))
			if l.Type != raft.LogCommand {
				continue
			}
			cmd, err := node.fsm.codec.Decode(l.Data)
			check(t, err)
			switch v := cmd.(type) {
			case command.Produce:
				if string(v.Value) == "ghost" {
					t.Fatal("conflicting message survived")
				}
			case command.CommitOffset:
				if v.NextOffset == 0 {
					t.Fatal("conflicting rewind survived")
				}
			}
		}
	}
}

func TestMessageIsolation(t *testing.T) {
	for _, fault := range []string{"append", "offset", "read"} {
		t.Run(fault, func(t *testing.T) {
			c := cluster{cfg: configs(t)}
			for i := range c.nodes {
				c.cfg[i].MaxMessageSize = 4
				c.cfg[i].MaxKeySize = 1
				c.cfg[i].SegmentSize = 39
				c.boot(t, i)
			}
			leader := c.leader(t)
			n := c.nodes[leader]
			cli := c.dial(t, leader)
			ctx := t.Context()
			check(t, cli.CreateTopic(ctx, "x", 1))
			_, err := cli.Produce(ctx, "x", 0, nil, []byte("1234"))
			check(t, err)
			syncCluster(t, &c, leader)
			root := generation(t, c.cfg[leader])
			part := filepath.Join(root, "topics", "x", "partition-000000")
			switch fault {
			case "append":
				// Force the next rotation to hit an existing destination.
				check(t, os.Mkdir(filepath.Join(part, "00000000000000000001.log"), 0700))
				_, err = cli.Produce(ctx, "x", 0, nil, []byte("5678"))
			case "offset":
				check(t, os.Mkdir(filepath.Join(root, "offsets", "offsets.bin.tmp"), 0700))
				err = cli.CommitOffset(ctx, "pay", "x", 0, 1)
			case "read":
				f, e := os.OpenFile(filepath.Join(part, "00000000000000000000.log"), os.O_WRONLY, 0)
				check(t, e)
				_, e = f.WriteAt([]byte{0}, 34)
				check(t, e)
				check(t, f.Close())
				_, err = cli.Fetch(ctx, client.FetchRequest{Topic: "x", MaxBytes: 256, MaxRecords: 2})
			}
			if err == nil || fault != "read" && !errors.Is(err, client.ErrUncertain) {
				t.Fatal("unexpected reply", err)
			}
			select {
			case <-n.Done():
			case <-time.After(10 * time.Second):
				t.Fatal("failed node stayed active")
			}
			if err := n.Close(); !errors.Is(err, broker.ErrStopped) {
				t.Fatal("lost failure", err)
			}
			c.nodes[leader] = nil
			next := c.leader(t)
			cli = c.dial(t, next)
			got := fetchAll(t, cli, "x", 0)
			if string(got.Records[0].Value) != "1234" {
				t.Fatal(got)
			}
			if fault == "append" && (len(got.Records) != 2 || string(got.Records[1].Value) != "5678") {
				t.Fatal(got)
			}
			if fault == "offset" {
				position(t, cli, "x", 1, true)
			}
			c.boot(t, leader)
			syncCluster(t, &c, next)
			if c.nodes[leader].manager.RetainedBytes() != uint64(4*len(got.Records)) {
				t.Fatal("failed replay")
			}
		})
	}
}

func TestProposalReservation(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	leader := c.leader(t)
	n := c.nodes[leader]
	cli := c.dial(t, leader)
	check(t, cli.CreateTopic(t.Context(), "x", 1))
	rejected, e := n.Execute(t.Context(), command.Produce{Topic: "x", Partition: 64})
	check(t, e)
	if rejected.Rejection != broker.ErrInvalidPartitionID {
		t.Fatal(rejected)
	}
	bytesPending := func() int { n.mu.Lock(); defer n.mu.Unlock(); return n.pendingBytes }
	until(t, "empty admission", func() bool { return bytesPending() == 0 })
	// Model the remaining reservations without allocating 64 MiB per test.
	const size = 24 + 65537
	n.mu.Lock()
	n.pendingBytes = MaxPendingBytes - size
	n.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	f := n.fsm
	f.mu.Lock()
	apply := f.apply
	f.apply = func(cmd command.Command, l *raft.Log, state Result) (Result, error) {
		r, err := apply(cmd, l, state)
		if _, ok := cmd.(command.Produce); ok {
			cancel()
			select {
			case <-release:
			case <-time.After(8 * time.Second):
				return Result{}, errors.New("test release timeout")
			}
		}
		return r, err
	}
	f.mu.Unlock()
	value := bytes.Repeat([]byte{9}, 65537)
	_, err := cli.Produce(ctx, "x", 0, nil, value)
	if !errors.Is(err, client.ErrUncertain) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if bytesPending() != MaxPendingBytes || len(n.pending) != 1 {
		t.Fatal("early release")
	}
	other := c.dial(t, leader)
	_, err = other.Produce(t.Context(), "x", 0, nil, nil)
	status(t, err, client.StatusNotReady)
	release <- struct{}{}
	until(t, "proposal reservation returned", func() bool { return bytesPending() == MaxPendingBytes-size && len(n.pending) == 0 })
	n.mu.Lock()
	n.pendingBytes -= MaxPendingBytes - size
	n.mu.Unlock()
	got := fetchAll(t, other, "x", 0)
	if len(got.Records) != 1 || !bytes.Equal(got.Records[0].Value, value) {
		t.Fatal("lost committed produce")
	}
	until(t, "all credits returned", func() bool { return bytesPending() == 0 })
}

func TestProposalCompatibility(t *testing.T) {
	cfg := configs(t)[0]
	old := []byte("raft-v2\nn0\n" + strings.Repeat("a", 64) + "\n")
	marker := filepath.Join(cfg.DataDir, "fluxmq.mode")
	check(t, os.WriteFile(marker, old, 0600))
	if n, err := Open(cfg); err == nil || !strings.Contains(err.Error(), "raft-v2") {
		if n != nil {
			n.Close()
		}
		t.Fatal(err)
	}
	got, err := os.ReadFile(marker)
	check(t, err)
	if !bytes.Equal(got, old) {
		t.Fatal("rewrote incompatible raft-v2 marker")
	}
	cfg.DataDir = t.TempDir()
	cfg.MaxMessageSize = MaxPendingBytes
	cfg.SegmentSize = MaxPendingBytes * 2
	cfg.MaxRequestSize = cfg.SegmentSize
	cfg.MaxResponseSize = cfg.SegmentSize
	if n, err := Open(cfg); !errors.Is(err, ErrSize) {
		if n != nil {
			n.Close()
		}
		t.Fatal(err)
	}
}
