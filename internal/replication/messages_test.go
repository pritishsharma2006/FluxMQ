package replication

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

func fetchAll(t *testing.T, cli *client.Client, topic string, id uint16) client.FetchResult {
	t.Helper()
	got, err := cli.Fetch(t.Context(), client.FetchRequest{Topic: topic, Partition: id, MaxRecords: 100, MaxBytes: 4 << 20})
	check(t, err)
	return got
}

func position(t *testing.T, cli *client.Client, topic string, want uint64, exists bool) {
	t.Helper()
	got, found, err := cli.GetCommittedOffset(t.Context(), "pay", topic, 0)
	check(t, err)
	if got != want || found != exists {
		t.Fatal(got, found)
	}
}

func committedFence(t *testing.T, n *Node, after uint64) uint64 {
	t.Helper()
	state, err := n.Status()
	check(t, err)
	var l raft.Log
	check(t, n.db.GetLog(state.Index, &l))
	if state.Index <= after || state.Index > n.raft().CommitIndex() || !bytes.Equal(l.Data, []byte{0, 1, 0, 4}) {
		t.Fatal("missing fresh committed fence")
	}
	return state.Index
}

func syncCluster(t *testing.T, c *cluster, leader int) {
	t.Helper()
	state, err := c.nodes[leader].Status()
	check(t, err)
	c.converge(t, state)
}

func TestMessagingCluster(t *testing.T) {
	c := cluster{cfg: configs(t)}
	ctx := t.Context()
	const full = 1<<20 + 64<<10
	const writers = 8
	const limit = full + writers + 3
	topic := strings.Repeat("t", 64)
	for i := range c.nodes {
		c.cfg[i].MaxRetainedBytes = limit
		c.cfg[i].MaxOffsetEntries = 1
		c.cfg[i].SegmentSize = full + storage.RecordOverhead
		c.boot(t, i)
	}
	leader := c.leader(t)
	n := c.nodes[leader]
	cli := c.dial(t, leader)
	check(t, cli.CreateTopic(ctx, topic, 2))
	key := bytes.Repeat([]byte{0, 255}, 32<<10)
	value := bytes.Repeat([]byte{128, 0}, 512<<10)
	r, err := cli.Produce(ctx, topic, 0, key, value)
	check(t, err)
	if r != (client.ProduceResult{}) {
		t.Fatal(r)
	}
	state, err := n.Status()
	check(t, err)
	var l raft.Log
	check(t, n.db.GetLog(state.Index, &l))
	if len(l.Data) != full+87 || uint64(len(l.Data)) != n.fsm.codec.MaxEncodedSize() {
		t.Fatal(len(l.Data))
	}
	r, err = cli.Produce(ctx, topic, client.AutoPartition, nil, []byte{0, 255})
	check(t, err)
	if r != (client.ProduceResult{Offset: 1}) {
		t.Fatal(r)
	}
	r, err = cli.Produce(ctx, topic, client.AutoPartition, []byte{}, nil)
	check(t, err)
	if r != (client.ProduceResult{Partition: 1}) {
		t.Fatal(r)
	}
	end := n.LastIndex()
	position(t, cli, topic, 0, false)
	end = committedFence(t, n, end)
	got := fetchAll(t, cli, topic, 0)
	committedFence(t, n, end)
	if got.NextOffset != 2 || len(got.Records) != 2 || !bytes.Equal(got.Records[0].Key, key) || !bytes.Equal(got.Records[0].Value, value) || got.Records[1].Key != nil || got.Records[0].TimestampMS == 0 {
		t.Fatal("binary round trip")
	}
	empty := fetchAll(t, cli, topic, 1)
	if len(empty.Records) != 1 || empty.Records[0].Key == nil || len(empty.Records[0].Key) != 0 || len(empty.Records[0].Value) != 0 {
		t.Fatal(empty)
	}
	req := client.FetchRequest{Topic: topic, MaxRecords: 1, MaxBytes: 512}
	_, err = cli.Fetch(ctx, req)
	status(t, err, client.StatusFetchTooSmall)
	req.Offset = 3
	_, err = cli.Fetch(ctx, req)
	status(t, err, client.StatusOffsetOutOfRange)
	req.Offset = 2
	tail, err := cli.Fetch(ctx, req)
	check(t, err)
	if tail.NextOffset != 2 || len(tail.Records) != 0 {
		t.Fatal(tail)
	}
	position(t, cli, topic, 0, false)
	check(t, cli.CommitOffset(ctx, "pay", topic, 0, 0))
	position(t, cli, topic, 0, true)
	status(t, cli.CommitOffset(ctx, "other", topic, 0, 0), client.StatusResourceLimit)
	status(t, cli.CommitOffset(ctx, "pay", topic, 0, 3), client.StatusOffsetOutOfRange)
	check(t, cli.CommitOffset(ctx, "pay", topic, 0, 2))
	check(t, cli.CommitOffset(ctx, "pay", topic, 0, 1))
	position(t, cli, topic, 1, true)

	type answer struct {
		result client.ProduceResult
		id     byte
		err    error
	}
	replies := make(chan answer, writers)
	for i := range writers {
		producer := c.dial(t, leader)
		go func() {
			r, err := producer.Produce(ctx, topic, 0, nil, []byte{byte(i)})
			replies <- answer{r, byte(i), err}
		}()
	}
	ids := map[uint64]byte{}
	for range writers {
		a := <-replies
		check(t, a.err)
		if a.result.Partition != 0 || a.result.Offset < 2 || a.result.Offset >= writers+2 {
			t.Fatal(a)
		}
		ids[a.result.Offset] = a.id
	}
	if len(ids) != writers {
		t.Fatal(ids)
	}
	syncCluster(t, &c, leader)
	// Save the first generation paths for fault injection after shutdown.
	want := fetchAll(t, cli, topic, 0)
	for i, id := range ids {
		if !bytes.Equal(want.Records[i].Value, []byte{id}) {
			t.Fatal(i, id)
		}
	}
	var dirs [3]string
	for i := range dirs {
		dirs[i] = filepath.Join(generation(t, c.cfg[i]), "topics", topic, "partition-000000")
		if c.nodes[i].manager.RetainedBytes() != limit-1 {
			t.Fatal("capacity diverged")
		}
	}
	follower := (leader + 1) % 3
	c.stop(t, follower)
	_, err = cli.Produce(ctx, topic, 0, nil, []byte{1, 2})
	status(t, err, client.StatusResourceLimit)
	r, err = cli.Produce(ctx, topic, 0, nil, []byte{99})
	check(t, err)
	if r.Offset != writers+2 {
		t.Fatal(r)
	}
	c.boot(t, follower)
	syncCluster(t, &c, leader)
	c.stop(t, leader)
	next := c.leader(t)
	cli = c.dial(t, next)
	after := fetchAll(t, cli, topic, 0)
	if len(after.Records) != writers+3 || !reflect.DeepEqual(after.Records[:writers+2], want.Records) || !bytes.Equal(after.Records[writers+2].Value, []byte{99}) {
		t.Fatal("failover mismatch")
	}
	position(t, cli, topic, 1, true)
	r, err = cli.Produce(ctx, topic, 0, nil, nil)
	check(t, err)
	if r.Offset != writers+3 {
		t.Fatal(r)
	}
	check(t, cli.CommitOffset(ctx, "pay", topic, 0, r.Offset+1))
	c.boot(t, leader)
	want = fetchAll(t, cli, topic, 0)
	syncCluster(t, &c, next)
	for i, node := range c.nodes {
		if node.manager.RetainedBytes() != limit {
			t.Fatal(i)
		}
		c.stop(t, i)
	}
	// Corrupt an old log, remove one derived tree and simulate an interrupted generation.
	check(t, os.WriteFile(filepath.Join(dirs[0], "00000000000000000000.log"), []byte("damaged"), 0600))
	check(t, os.Rename(filepath.Join(c.cfg[1].DataDir, "materialized"), filepath.Join(t.TempDir(), "saved")))
	check(t, os.Mkdir(filepath.Join(c.cfg[2].DataDir, "materialized", "run-interrupted"), 0700))
	var fresh [3]string
	for i := range c.nodes {
		root := filepath.Join(c.cfg[i].DataDir, "materialized")
		before, _ := filepath.Glob(filepath.Join(root, "run-*"))
		c.boot(t, i)
		runs, err := filepath.Glob(filepath.Join(root, "run-*"))
		check(t, err)
		for _, run := range runs {
			if !slices.Contains(before, run) {
				fresh[i] = run
			}
		}
	}
	next = c.leader(t)
	cli = c.dial(t, next)
	position(t, cli, topic, want.NextOffset, true)
	if !reflect.DeepEqual(fetchAll(t, cli, topic, 0), want) || !reflect.DeepEqual(fetchAll(t, cli, topic, 1), empty) {
		t.Fatal("restart changed records")
	}
	_, err = cli.Produce(ctx, topic, 0, nil, []byte{1})
	status(t, err, client.StatusResourceLimit)
	syncCluster(t, &c, next)
	for i, node := range c.nodes {
		if node.manager.RetainedBytes() != limit {
			t.Fatal("replay accounting")
		}
		c.stop(t, i)
		dir := filepath.Join(fresh[i], "topics", topic, "partition-000000")
		idx, err := os.Stat(filepath.Join(dir, "00000000000000000001.index"))
		check(t, err)
		if idx.Size() == 0 {
			t.Fatal("missing sparse index")
		}
		p, err := storage.OpenPartition(dir, storage.Codec{MaxKeySize: 64 << 10, MaxValueSize: 1 << 20}, c.cfg[i].SegmentSize)
		check(t, err)
		records, err := p.Fetch(0, 100, 4<<20)
		check(t, err)
		check(t, p.Close())
		if len(records) != len(want.Records) {
			t.Fatal(i, len(records))
		}
		for j, r := range records {
			if !reflect.DeepEqual(client.Record(r), want.Records[j]) {
				t.Fatal("replica mismatch", i, j)
			}
		}
	}
}
