package fault

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

// Ignore abandoned generations without moving or deleting crash evidence.
func freshFiles(t *testing.T, root string) func() [3][]byte {
	t.Helper()
	runs := func() []string {
		paths, err := filepath.Glob(filepath.Join(root, "materialized", "run-*"))
		tc.Check(t, err)
		return paths
	}
	prior := map[string]bool{}
	for _, p := range runs() {
		prior[p] = true
	}
	return func() (out [3][]byte) {
		t.Helper()
		for _, p := range runs() {
			if prior[p] {
				continue
			}
			// Snapshot restore can also leave an empty initial generation.
			for i, path := range []string{"topics/orders/metadata.json", "topics/orders/partition-000000/00000000000000000000.log", "offsets/offsets.bin"} {
				b, err := os.ReadFile(filepath.Join(p, path))
				if i == 0 && errors.Is(err, os.ErrNotExist) {
					break
				}
				tc.Check(t, err)
				if len(b) == 0 || out[i] != nil {
					t.Fatal("empty or ambiguous rebuilt state", p, path)
				}
				out[i] = b
			}
		}
		if out[2] == nil {
			t.Fatal("missing fresh materialization", root)
		}
		return
	}
}

func TestRecoverySnapshotReplay(t *testing.T) {
	cfg := tc.Configs(t)
	cfg[0].SnapshotThreshold, cfg[0].TrailingLogs, cfg[0].SnapshotInterval = 12, 2, time.Second
	var nodes [3]*replication.Node
	var files [3]func() [3][]byte
	boot := func(i int) {
		files[i] = freshFiles(t, cfg[i].DataDir)
		n, err := replication.Open(cfg[i])
		tc.Check(t, err)
		nodes[i] = n
		t.Cleanup(func() {
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	boot(1)
	boot(2)
	root := cfg[0].DataDir
	original := freshFiles(t, root)
	child := startBroker(t, cfg[0], false)
	cfg[0].Bootstrap = false
	tc.Until(t, "bootstrap leader", func() bool { return nodes[1].Leader() == "n0" && nodes[2].Leader() == "n0" })
	ctx := t.Context()
	cli := tc.Dial(t, cfg[0])
	tc.Check(t, cli.CreateTopic(ctx, "orders", 1))
	var h history
	h.produce(t, cli, nil, []byte{0, 255})
	h.produce(t, cli, []byte{}, nil)
	h.commit(t, cli, 1)
	h.verify(t, cli)
	seed := original()
	// Read fences drive automatic compaction without changing application data.
	for range 4 {
		_, err := cli.ListTopics(ctx)
		tc.Check(t, err)
	}
	var path string
	tc.Until(t, "published snapshot", func() bool {
		paths, err := filepath.Glob(filepath.Join(root, "raft", "snapshots", "*.snap"))
		tc.Check(t, err)
		if len(paths) != 1 {
			return false
		}
		path = paths[0]
		return true
	})
	// Two distinct committed commands may legitimately have identical payloads.
	for range 2 {
		h.produce(t, cli, nil, []byte("suffix"))
	}
	h.commit(t, cli, 4)
	h.verify(t, cli)
	tc.Until(t, "durable suffix on both peers", func() bool {
		end := nodes[1].LastIndex()
		return tc.Healthy(t, nodes[1]) == end && tc.Healthy(t, nodes[2]) == end
	})
	committed := nodes[1].LastIndex()
	before := original()
	tc.Check(t, nodes[1].Close())
	tc.Check(t, nodes[2].Close())
	_, err := cli.Produce(ctx, "orders", 0, nil, []byte("ghost"))
	if !errors.Is(err, client.ErrUncertain) {
		t.Fatal("minority write", err)
	}
	killBroker(t, child)
	// The snapshot name can become visible before the publisher releases it.
	image, err := os.ReadFile(path)
	tc.Check(t, err)
	if len(image) <= 100 || string(image[:4]) != "FMR1" {
		t.Fatal("missing snapshot header")
	}
	pin := binary.BigEndian.Uint64(image[4:])
	if pin > committed || committed-pin < 6 {
		t.Fatal("missing post-snapshot commands", pin, committed)
	}
	db, err := bolt.NewBoltStore(filepath.Join(root, "raft", "raft.db"))
	tc.Check(t, err)
	first, e1 := db.FirstIndex()
	last, e2 := db.LastIndex()
	var tail raft.Log
	tc.Check(t, errors.Join(e1, e2, db.GetLog(last, &tail), db.Close()))
	if first <= 1 || last != committed+1 || tail.Type != raft.LogCommand || !bytes.HasSuffix(tail.Data, []byte("ghost")) || !reflect.DeepEqual(original(), before) {
		t.Fatal("expected compacted log and unapplied minority command", first, pin, committed, last)
	}
	t.Logf("snapshot %d, retained log [%d,%d], committed through %d", pin, first, last, committed)

	// A partial staged image is harmless. A truncated required image must fail closed.
	tc.Check(t, os.WriteFile(filepath.Join(filepath.Dir(path), "stage-42"), image[:len(image)/2], 0600))
	tc.Check(t, os.WriteFile(path, image[:len(image)-1], 0600))
	if n, err := replication.Open(cfg[0]); err == nil {
		n.Close()
		t.Fatal("opened with incomplete pinned image")
	}
	tc.Check(t, os.WriteFile(path, image, 0600))
	boot(0)
	if tc.Healthy(t, nodes[0]) != pin || nodes[0].LastIndex() != last || !reflect.DeepEqual(files[0](), seed) {
		t.Fatal("isolated restart did not reconstruct exactly the pinned state")
	}
	tc.Check(t, nodes[0].Close())

	// Elect from the intact majority first so the uncertain entry really diverges.
	boot(1)
	boot(2)
	leader := tc.Leader(t, nodes, 1, 2)
	cli = tc.Dial(t, cfg[leader])
	h.verify(t, cli)
	if !reflect.DeepEqual(files[leader](), before) {
		t.Fatal("full replay changed committed files")
	}
	h.produce(t, cli, []byte("key"), []byte("replacement"))
	h.commit(t, cli, 5)
	boot(0)
	tc.Leader(t, nodes, 0, 1, 2)
	h.verify(t, cli)
	end := tc.Healthy(t, nodes[leader])
	tc.Until(t, "replacement applied on every voter", func() bool {
		for _, n := range nodes {
			if tc.Healthy(t, n) != end {
				return false
			}
		}
		return true
	})
	for _, n := range nodes {
		tc.Check(t, n.Close())
	}
	want := files[leader]()
	for i, read := range files {
		if !reflect.DeepEqual(read(), want) {
			t.Fatalf("n%d persisted different metadata, messages or offsets", i)
		}
	}
}
