package cluster

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

type voters struct {
	cfg   [3]config.Config
	nodes [3]*replication.Node
	net   network
}

func start(t *testing.T) *voters {
	t.Helper()
	v := &voters{cfg: tc.Configs(t)}
	v.net.peers = make(map[string]int)
	v.net.links = make(map[*link]struct{})
	for i, c := range v.cfg {
		v.net.peers[c.RaftBind] = i
	}
	for _, i := range []int{1, 2, 0} {
		n, e := replication.OpenWithDialer(v.cfg[i], v.net.dialer(i))
		tc.Check(t, e)
		v.nodes[i] = n
		t.Cleanup(func() {
			if e := n.Close(); e != nil {
				t.Error(e)
			}
		})
	}
	return v
}

func (v *voters) converge(t *testing.T, leader int) uint64 {
	t.Helper()
	want := tc.Healthy(t, v.nodes[leader])
	tc.Until(t, "identical applied and last indices", func() bool {
		for _, n := range v.nodes {
			if tc.Healthy(t, n) != want || n.LastIndex() != want {
				return false
			}
		}
		return true
	})
	return want
}

// Compare the actual materializations after closing the stores, including
// binary values, timestamps, record offsets, topic metadata and positions.
func (v *voters) checkFiles(t *testing.T) {
	t.Helper()
	for _, n := range v.nodes {
		tc.Check(t, n.Close())
	}
	for _, path := range []string{
		"topics/orders/metadata.json",
		"topics/orders/partition-000000/00000000000000000000.log",
		"offsets/offsets.bin",
	} {
		var want []byte
		for i, c := range v.cfg {
			matches, e := filepath.Glob(filepath.Join(c.DataDir, "materialized", "run-*", path))
			tc.Check(t, e)
			if len(matches) != 1 {
				t.Fatal(path, matches)
			}
			got, e := os.ReadFile(matches[0])
			tc.Check(t, e)
			if len(got) == 0 || i > 0 && !bytes.Equal(got, want) {
				t.Fatalf("n%d diverged at %s", i, path)
			}
			want = got
		}
	}
}

func rejected(t *testing.T, err error, allowed ...client.Status) {
	t.Helper()
	var reply *client.BrokerError
	if errors.As(err, &reply) {
		for _, s := range allowed {
			if reply.Status == s && errors.Is(err, client.ErrUncertain) == (s == client.StatusConsensusUncertain) {
				return
			}
		}
	}
	t.Fatalf("expected broker rejection %v, got %v", allowed, err)
}

func rejectMinority(t *testing.T, c *client.Client) {
	t.Helper()
	ctx := t.Context()
	_, e := c.Produce(ctx, "orders", 0, nil, []byte("minority"))
	rejected(t, e, client.StatusNotLeader)
	rejected(t, c.CommitOffset(ctx, "billing", "orders", 0, 0), client.StatusNotLeader)
	rejected(t, c.CreateTopic(ctx, "minority", 1), client.StatusNotLeader)
	_, e = c.Fetch(ctx, client.FetchRequest{Topic: "orders", MaxRecords: 8, MaxBytes: 1024})
	rejected(t, e, client.StatusNotLeader)
	_, _, e = c.GetCommittedOffset(ctx, "billing", "orders", 0)
	rejected(t, e, client.StatusNotLeader)
	_, e = c.ListTopics(ctx)
	rejected(t, e, client.StatusNotLeader)
}

func seed(t *testing.T, c *client.Client) client.FetchResult {
	t.Helper()
	ctx := t.Context()
	tc.Check(t, c.CreateTopic(ctx, "orders", 1))
	r, e := c.Produce(ctx, "orders", 0, []byte{0, 255}, []byte("acknowledged"))
	tc.Check(t, e)
	tc.Check(t, c.CommitOffset(ctx, "billing", "orders", 0, 1))
	got := tc.Fetch(t, c)
	if r.Offset != 0 || len(got.Records) != 1 || got.NextOffset != 1 ||
		!bytes.Equal(got.Records[0].Key, []byte{0, 255}) || string(got.Records[0].Value) != "acknowledged" {
		t.Fatal(r, got)
	}
	return got
}

func TestIsolatedLeader(t *testing.T) {
	v := start(t)
	old := tc.Leader(t, v.nodes, 0, 1, 2)
	writer := tc.Dial(t, v.cfg[old])
	reader := tc.Dial(t, v.cfg[old])
	before := seed(t, writer)
	cut := v.converge(t, old)
	var groups [3]int
	groups[old] = 1
	if v.net.split(groups) == 0 {
		t.Fatal("no established connections cut")
	}
	// Race the leader lease with a write and read over separate, already
	// connected sockets. A timeout or dial error cannot satisfy these checks.
	ctx := t.Context()
	read := make(chan error, 1)
	go func() {
		_, e := reader.Fetch(ctx, client.FetchRequest{Topic: "orders", MaxRecords: 8, MaxBytes: 1024})
		read <- e
	}()
	_, e := writer.Produce(ctx, "orders", 0, nil, []byte("uncommitted"))
	readErr := <-read
	rejected(t, e, client.StatusConsensusUncertain)
	rejected(t, readErr, client.StatusNotReady, client.StatusNotLeader)
	if v.nodes[old].LastIndex() <= cut {
		t.Fatal("minority never received a proposal")
	}
	next := tc.Leader(t, v.nodes, (old+1)%3, (old+2)%3)
	majority := tc.Dial(t, v.cfg[next])
	if got := tc.Fetch(t, majority); !reflect.DeepEqual(got, before) {
		t.Fatal("lost acknowledged records", got)
	}
	tc.Position(t, majority, 1)
	r, e := majority.Produce(ctx, "orders", 0, nil, []byte("majority"))
	tc.Check(t, e)
	if r.Offset != 1 {
		t.Fatal(r)
	}
	tc.Check(t, majority.CommitOffset(ctx, "billing", "orders", 0, 2))
	want := tc.Fetch(t, majority)
	if len(want.Records) != 2 || want.NextOffset != 2 || string(want.Records[1].Value) != "majority" {
		t.Fatal(want)
	}
	rejectMinority(t, writer)
	if tc.Healthy(t, v.nodes[old]) != cut {
		t.Fatal("minority advanced")
	}
	v.net.split([3]int{})
	healed := tc.Leader(t, v.nodes, 0, 1, 2)
	cli := tc.Dial(t, v.cfg[healed])
	if got := tc.Fetch(t, cli); !reflect.DeepEqual(got, want) {
		t.Fatal("unexpected record after healing", got)
	}
	tc.Position(t, cli, 2)
	checkTopics(t, cli)
	end := v.converge(t, healed)
	t.Logf("isolated n%d at %d, majority n%d, all applied through %d", old, cut, next, end)
	v.checkFiles(t)
}

func TestQuorumUnavailable(t *testing.T) {
	v := start(t)
	old := tc.Leader(t, v.nodes, 0, 1, 2)
	initial := seed(t, tc.Dial(t, v.cfg[old]))
	cut := v.converge(t, old)
	v.net.split([3]int{0, 1, 2})
	tc.Until(t, "all voters to lose leadership", func() bool {
		for _, n := range v.nodes {
			if n.Leader() != "" {
				return false
			}
		}
		return true
	})
	for i, n := range v.nodes {
		rejectMinority(t, tc.Dial(t, v.cfg[i]))
		if tc.Healthy(t, n) != cut {
			t.Fatalf("n%d advanced without quorum", i)
		}
	}
	v.net.split([3]int{})
	leader := tc.Leader(t, v.nodes, 0, 1, 2)
	cli := tc.Dial(t, v.cfg[leader])
	if got := tc.Fetch(t, cli); !reflect.DeepEqual(got, initial) {
		t.Fatal(got)
	}
	tc.Position(t, cli, 1)
	checkTopics(t, cli)
	r, e := cli.Produce(t.Context(), "orders", 0, nil, nil)
	tc.Check(t, e)
	if r.Offset != 1 {
		t.Fatal(r)
	}
	end := v.converge(t, leader)
	t.Logf("all voters rejected reads and writes at %d, recovered to %d", cut, end)
	v.checkFiles(t)
}

func checkTopics(t *testing.T, cli *client.Client) {
	t.Helper()
	got, err := cli.ListTopics(t.Context())
	tc.Check(t, err)
	if len(got) != 1 || got[0] != (client.Topic{Name: "orders", Partitions: 1}) {
		t.Fatalf("unexpected catalog after healing: %v", got)
	}
}
