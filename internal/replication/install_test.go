package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
)

func installBytes(t *testing.T, f *machine, index, term uint64) (header, []byte) {
	payload := imageBytes(t, f)
	var h header
	copy(h[:], "FMR1")
	binary.BigEndian.PutUint64(h[4:], index)
	binary.BigEndian.PutUint64(h[12:], term)
	binary.BigEndian.PutUint64(h[20:], 1)
	binary.BigEndian.PutUint64(h[28:], uint64(len(payload)))
	copy(h[36:], f.manifest[:])
	sum := sha256.Sum256(payload)
	h = h.seal(sum[:])
	return h, append(h[:], payload...)
}

// Seed the two durable crash windows without process timing or live Bolt edits.
func TestInstallResetCrash(t *testing.T) {
	for _, stage := range []string{"pinned", "deleted", "bad-marker", "matching-term"} {
		t.Run(stage, func(t *testing.T) {
			c := cluster{cfg: configs(t)}
			c.boot(t, 0)
			d := c.nodes[0].db.images
			c.stop(t, 0)
			f := snapshotMachine(t, c.cfg[0])
			applyImage(t, f, 3, command.CreateTopic{Name: "real", Partitions: 1})
			h, data := installBytes(t, f, 3, 3)
			check(t, os.WriteFile(filepath.Join(d.dir, h.id()), data, 0600))
			path := filepath.Join(c.cfg[0].DataDir, "raft", "raft.db")
			db, e := bolt.NewBoltStore(path)
			check(t, e)
			s := &store{BoltStore: db, codec: f.codec}
			check(t, s.SetUint64([]byte("CurrentTerm"), 3))
			term := uint64(2)
			if stage == "matching-term" {
				term = 3
			}
			check(t, s.StoreLogs([]*raft.Log{{Index: 2, Term: 2, Type: raft.LogNoop}, {Index: 3, Term: term, Data: probe(t, "ghost")}, {Index: 4, Term: term, Data: probe(t, "tail")}}))
			guard := snapshotGuard(h, header{}, 4)
			if stage == "bad-marker" {
				guard[len(guard)-1] ^= 1
			}
			check(t, s.Set(prefixKey, guard))
			if stage == "deleted" {
				check(t, s.BoltStore.DeleteRange(1, 4))
			}
			check(t, s.Close())
			if stage == "bad-marker" || stage == "matching-term" {
				n, e := openNode(c.cfg[0], metadataConfig(), io.Discard, nil)
				if n != nil {
					n.Close()
					t.Fatal("unsafe reset accepted")
				}
				if e == nil {
					t.Fatal("expected startup error")
				}
				db, e = bolt.NewBoltStore(path)
				check(t, e)
				last, e := db.LastIndex()
				check(t, e)
				check(t, db.Close())
				if last != 4 {
					t.Fatal("deleted protected history")
				}
				return
			}
			c.boot(t, 0)
			n := c.nodes[0]
			last, e := n.db.LastIndex()
			check(t, e)
			got, e := n.db.Get(prefixKey)
			check(t, e)
			if last != 0 || !bytes.Equal(got, snapshotGuard(h, header{}, 0)) || !bytes.Equal(imageBytes(t, f), imageBytes(t, n.fsm)) {
				t.Fatal("incomplete reset")
			}
		})
	}
}

// Queue a real tail during the isolated leader's lease. No other voter
// receives it, and the former leader must never apply the ghost topic.
func divergentLeader(t *testing.T) (*cluster, int, uint64) {
	c := compactCluster(t)
	i := c.leader(t)
	n := c.nodes[i]
	check(t, c.dial(t, i).CreateTopic(t.Context(), "base", 1))
	syncCluster(t, c, i)
	cut := n.LastIndex()
	c.stop(t, (i+1)%3)
	c.stop(t, (i+2)%3)
	input := probe(t, "ghost")
	var futures []raft.ApplyFuture
	for range 10 {
		futures = append(futures, n.raft().Apply(input, time.Second))
	}
	for _, f := range futures {
		if !errors.Is(f.Error(), raft.ErrLeadershipLost) {
			t.Fatal("expected isolated proposal to lose leadership")
		}
	}
	if n.LastIndex() != cut+10 || n.raft().CommitIndex() != cut {
		t.Fatal("expected ten uncommitted entries", cut, n.LastIndex(), n.raft().CommitIndex())
	}
	return c, i, cut
}

func TestInstallCommittedConflict(t *testing.T) {
	c := compactCluster(t)
	l := c.leader(t)
	check(t, c.dial(t, l).CreateTopic(t.Context(), "base", 1))
	syncCluster(t, c, l)
	i := (l + 1) % 3
	n := c.nodes[i]
	d := n.db.images
	at := n.raft().CommitIndex()
	var original raft.Log
	check(t, n.db.GetLog(at, &original))
	f := snapshotMachine(t, c.cfg[i])
	applyImage(t, f, at, command.CreateTopic{Name: "ghost", Partitions: 1})
	h, data := installBytes(t, f, at, original.Term-1)
	sink, e := d.Create(1, at, h.term(), d.peers, 1, nil)
	check(t, e)
	_, e = sink.Write(data)
	check(t, e)
	if sink.Close() == nil {
		t.Fatal("accepted committed conflict")
	}
	var after raft.Log
	check(t, n.db.GetLog(at, &after))
	if d.current.index() != 0 || !bytes.Equal(checksum(&original), checksum(&after)) {
		t.Fatal("committed history changed")
	}
	check(t, c.dial(t, l).CreateTopic(t.Context(), "next", 1))
	syncCluster(t, c, l)
}

func TestInstallDivergentTail(t *testing.T) {
	c, i, cut := divergentLeader(t)
	old := c.nodes[i]
	last := old.LastIndex()
	term := old.raft().CurrentTerm()
	c.stop(t, i)
	c.boot(t, (i+1)%3)
	c.boot(t, (i+2)%3)
	l := c.leader(t)
	leader := c.nodes[l]
	cli := c.dial(t, l)
	check(t, cli.CreateTopic(t.Context(), "real", 1))
	check(t, leader.raft().Snapshot().Error())
	h := leader.db.images.current
	first, e := leader.db.FirstIndex()
	check(t, e)
	if first <= cut+1 || h.index() >= last || h.term() <= term {
		t.Fatal("missing conflicting boundary", first, h.index(), last)
	}
	t.Logf("old uncommitted %d..%d term %d, leader retained from %d, snapshot %d term %d", cut+1, last, term, first, h.index(), h.term())
	_, e = cli.Produce(t.Context(), "real", 0, nil, []byte("suffix"))
	check(t, e)
	c.boot(t, i)
	syncCluster(t, c, l)
	verify := func() {
		follower := c.nodes[i]
		if follower.db.images.current != h || follower.LastIndex() != leader.LastIndex() {
			t.Fatal("stale pin or tail", follower.LastIndex(), leader.LastIndex())
		}
		if _, e := follower.manager.Lookup("ghost"); !errors.Is(e, broker.ErrTopicNotFound) {
			t.Fatal("divergent state survived", e)
		}
		if !bytes.Equal(imageBytes(t, leader.fsm), imageBytes(t, follower.fsm)) {
			t.Fatal("different state")
		}
	}
	verify()
	// Even an identical, checksummed pin must not roll back the applied suffix.
	d := c.nodes[i].db.images
	b, e := os.ReadFile(filepath.Join(d.dir, h.id()))
	check(t, e)
	sink, e := d.Create(1, h.index(), h.term(), d.peers, 1, nil)
	check(t, e)
	_, e = sink.Write(b)
	check(t, e)
	if sink.Close() == nil {
		t.Fatal("backward installation allowed")
	}
	verify()
	c.stop(t, i)
	c.boot(t, i)
	listing(t, cli, client.Topic{Name: "base", Partitions: 1}, client.Topic{Name: "real", Partitions: 1})
	syncCluster(t, c, l)
	verify()
}

func TestInstallPinnedWithoutBoundary(t *testing.T) {
	c, i, cut := divergentLeader(t)
	n := c.nodes[i]
	check(t, n.raft().Snapshot().Error())
	d := n.db.images
	h := d.current
	first, e := n.db.FirstIndex()
	check(t, e)
	if h.index() != cut || first != cut+1 || n.LastIndex() <= cut {
		t.Fatal("expected compacted boundary and retained tail", cut, first, n.LastIndex())
	}
	raw, e := os.ReadFile(filepath.Join(d.dir, h.id()))
	check(t, e)
	receive := func(data []byte) error {
		sink, e := d.Create(1, cut, h.term(), d.peers, 1, nil)
		check(t, e)
		_, e = sink.Write(data)
		check(t, e)
		return sink.Close()
	}
	// A different valid image at the same index must not replace the pin.
	other := snapshotMachine(t, c.cfg[i])
	applyImage(t, other, cut, command.CreateTopic{Name: "other", Partitions: 1})
	_, conflict := installBytes(t, other, cut, h.term())
	if receive(conflict) == nil {
		t.Fatal("conflicting image accepted")
	}
	if _, e := d.Create(1, cut-1, h.term(), d.peers, 1, nil); e == nil {
		t.Fatal("stale image accepted")
	}
	bad := bytes.Clone(raw)
	bad[len(bad)-1] ^= 1
	if receive(bad) == nil {
		t.Fatal("checksum mismatch accepted")
	}
	check(t, receive(raw))
	live := liveFSM{n.fsm, n, d}
	check(t, live.Restore(io.NopCloser(bytes.NewReader(raw))))
	check(t, receive(raw))
	check(t, live.Restore(io.NopCloser(bytes.NewReader(raw))))
	if _, err := n.Status(); err != nil || d.current != h || n.LastIndex() != cut+10 {
		t.Fatal("pin or tail changed", err)
	}
}
