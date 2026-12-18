package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
)

func compactCluster(t *testing.T) *cluster {
	c := &cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.cfg[i].TrailingLogs = 2
		c.boot(t, i)
	}
	return c
}

func TestCompactionRecovery(t *testing.T) {
	c := compactCluster(t)
	lead := c.leader(t)
	lag := (lead + 1) % 3
	leader := c.nodes[lead]
	ctx := t.Context()
	cli, err := client.NewFailover(client.DefaultConfig(), c.cfg[lag].ListenAddr, c.cfg[lead].ListenAddr, c.cfg[(lag+1)%3].ListenAddr)
	check(t, err)
	defer cli.Close()
	check(t, cli.CreateTopic(ctx, "items", 2))
	syncCluster(t, c, lead)
	old := c.nodes[lag].LastIndex()
	c.stop(t, lag)
	key := bytes.Repeat([]byte{0, 255}, 32<<10)
	value := bytes.Repeat([]byte{128, 0}, 512<<10)
	put := func(part uint16, k, v []byte, want uint64) {
		r, e := cli.Produce(ctx, "items", part, k, v)
		check(t, e)
		if r.Offset != want {
			t.Fatal(r, want)
		}
	}
	put(0, key, value, 0)
	put(1, nil, nil, 0)
	check(t, cli.CommitOffset(ctx, "pay", "items", 0, 0))
	check(t, cli.CommitOffset(ctx, "other", "items", 1, 1))
	for i := range 3 {
		put(0, []byte{}, []byte{byte(i)}, uint64(1+i))
		check(t, leader.raft().Snapshot().Error())
		first, e := leader.db.FirstIndex()
		check(t, e)
		last, e := leader.db.LastIndex()
		check(t, e)
		if first <= old || last-first+1 != 2 {
			t.Fatal(old, first, last)
		}
		t.Logf("snapshot %d retained [%d,%d], stopped follower at %d", i, first, last, old)
	}
	d := leader.db.images
	files, err := filepath.Glob(filepath.Join(d.dir, "*.snap"))
	check(t, err)
	if len(files) != 2 {
		t.Fatal(files)
	}
	check(t, d.verifyCurrent())
	pin := d.current
	put(0, nil, []byte("suffix"), 4)
	before := leader.LastIndex()
	want := fetchAll(t, cli, "items", 0)
	committedFence(t, leader, before)
	empty := fetchAll(t, cli, "items", 1)
	c.boot(t, lag)
	stable := c.nodes[lag].manager
	done := make(chan error, 1)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-ctx.Done():
				done <- ctx.Err()
				return
			default:
				if _, e := stable.List(); e != nil {
					done <- e
					return
				}
				time.Sleep(time.Millisecond)
			}
		}
	}()
	compare := func() {
		position(t, cli, "items", 0, true)
		pos, found, e := cli.GetCommittedOffset(ctx, "other", "items", 1)
		check(t, e)
		if !found || pos != 1 {
			t.Fatal(pos, found)
		}
		if !reflect.DeepEqual(want, fetchAll(t, cli, "items", 0)) || !reflect.DeepEqual(empty, fetchAll(t, cli, "items", 1)) {
			t.Fatal("restored messages differ")
		}
		l := c.leader(t)
		syncCluster(t, c, l)
		image := imageBytes(t, c.nodes[l].fsm)
		for _, n := range c.nodes {
			if n != nil && (!bytes.Equal(imageBytes(t, n.fsm), image) || n.manager.RetainedBytes() != uint64(len(key)+len(value)+9)) {
				t.Fatal("different full state")
			}
		}
	}
	compare()
	close(stop)
	check(t, <-done)
	if stable != c.nodes[lag].manager || c.nodes[lag].db.images.current != pin {
		t.Fatal("expected live installation")
	}
	c.stop(t, lead)
	c.leader(t)
	compare()
	c.boot(t, lead)
	compare()
	for i := range c.nodes {
		c.stop(t, i)
	}
	check(t, os.Rename(filepath.Join(c.cfg[lead].DataDir, "materialized"), filepath.Join(t.TempDir(), "removed")))
	for i := range c.nodes {
		c.boot(t, i)
	}
	c.leader(t)
	compare()
	put(0, nil, nil, 5)
}

// Block a real manual snapshot between capture and sink creation. Shutdown
// must join Raft's snapshot goroutine before releasing Bolt or the manager.
func TestCompactionShutdown(t *testing.T) {
	c := compactCluster(t)
	leader := c.leader(t)
	n := c.nodes[leader]
	check(t, c.dial(t, leader).CreateTopic(t.Context(), "a", 1))
	d := n.db.images
	func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		future := n.raft().Snapshot()
		until(t, "admitted snapshot", n.fsm.capturing.Load)
		go n.Close()
		select {
		case <-n.stopping:
		case <-time.After(4 * time.Second):
			t.Fatal("shutdown blocked")
		}
		go future.Error()
	}()
	select {
	case <-n.Done():
	case <-time.After(8 * time.Second):
		t.Fatal("shutdown failed to drain")
	}
	check(t, n.Close())
	if n.fsm.capturing.Load() || d.writing {
		t.Fatal("snapshot resources leaked")
	}
	c.boot(t, leader)
	listing(t, c.dial(t, c.leader(t)), client.Topic{Name: "a", Partitions: 1})
}

func TestCompactionInstallLifecycle(t *testing.T) {
	c := compactCluster(t)
	l := c.leader(t)
	lag := (l + 1) % 3
	cli := c.dial(t, l)
	check(t, cli.CreateTopic(t.Context(), "a", 1))
	syncCluster(t, c, l)
	c.stop(t, lag)
	leader := c.nodes[l]
	for _, failBuild := range []bool{false, true} {
		for range 5 {
			listing(t, cli, client.Topic{Name: "a", Partitions: 1})
		}
		check(t, leader.raft().Snapshot().Error())
		// Hold back transfer until the follower is open. Its old materialized
		// generations are intentionally left in place throughout both attempts.
		d := leader.db.images
		root := filepath.Join(c.cfg[lag].DataDir, "materialized")
		var follower *Node
		var before int
		func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			c.boot(t, lag)
			follower = c.nodes[lag]
			if failBuild {
				check(t, os.WriteFile(filepath.Join(root, "unexpected"), nil, 0600))
			} else {
				dirs, e := filepath.Glob(filepath.Join(root, "run-*"))
				check(t, e)
				before = len(dirs)
				follower.fsm.mu.Lock()
			}
		}()
		if !failBuild {
			func() {
				defer follower.fsm.mu.Unlock()
				until(t, "private install generation", func() bool {
					dirs, e := filepath.Glob(filepath.Join(root, "run-*"))
					check(t, e)
					return len(dirs) > before
				})
				go follower.Close()
				select {
				case <-follower.stopping:
				case <-time.After(4 * time.Second):
					t.Fatal("shutdown blocked")
				}
			}()
		}
		select {
		case <-follower.Done():
		case <-time.After(10 * time.Second):
			t.Fatal("install shutdown stalled")
		}
		err := follower.Close()
		if failBuild {
			if !errors.Is(err, broker.ErrStopped) || !strings.Contains(err.Error(), "unexpected materialized entry") {
				t.Fatal(err)
			}
			check(t, os.Remove(filepath.Join(root, "unexpected")))
		} else {
			check(t, err)
		}
		c.nodes[lag] = nil
		listing(t, cli, client.Topic{Name: "a", Partitions: 1})
	}
	c.boot(t, lag)
	syncCluster(t, c, l)
}

func TestCompactionFailures(t *testing.T) {
	c := compactCluster(t)
	lead := c.leader(t)
	n := c.nodes[lead]
	cli := c.dial(t, lead)
	check(t, cli.CreateTopic(t.Context(), "a", 1))
	d := n.db.images
	// Fail the real sink before it can create a staging file.
	check(t, os.Rename(d.dir, d.dir+".aside"))
	if n.raft().Snapshot().Error() == nil {
		t.Fatal("missing directory accepted")
	}
	check(t, os.Rename(d.dir+".aside", d.dir))
	if n.db.DeleteRange(1, 1) == nil {
		t.Fatal("failed persistence allowed compaction")
	}
	first, err := n.db.FirstIndex()
	check(t, err)
	if first != 1 {
		t.Fatal(first)
	}
	listing(t, cli, client.Topic{Name: "a", Partitions: 1})
	check(t, n.raft().Snapshot().Error())
	pin := d.current
	path := filepath.Join(d.dir, pin.id())
	raw, err := os.ReadFile(path)
	check(t, err)
	// Fail final publication after a complete valid capture and sync.
	listing(t, cli, client.Topic{Name: "a", Partitions: 1})
	captured, e := n.fsm.capture()
	check(t, e)
	defer captured.Release()
	state, e := n.Status()
	check(t, e)
	sink, e := d.Create(1, state.Index, pin.term(), d.peers, 1, nil)
	check(t, e)
	target := sink.(*diskSink)
	h := target.h
	binary.BigEndian.PutUint64(h[28:], uint64(captured.size))
	conflict := filepath.Join(d.dir, h.seal(captured.digest[:]).id())
	check(t, os.Mkdir(conflict, 0700))
	if (liveSnapshot{captured}).Persist(sink) == nil || d.current != pin {
		t.Fatal("publication failure moved pin")
	}
	check(t, os.Remove(conflict))
	captured.Release()
	// A forged outer index with valid FMQS or a truncated transfer must fail.
	for _, b := range [][]byte{raw, raw[:55]} {
		sink, e := d.Create(1, pin.index()+1, pin.term(), d.peers, 1, nil)
		check(t, e)
		_, e = sink.Write(b)
		check(t, e)
		if sink.Close() == nil || sink.Close() == nil {
			t.Fatal("invalid installation")
		}
		check(t, sink.Cancel())
		if d.current != pin {
			t.Fatal("pin advanced")
		}
	}
	if _, err = d.Create(1, pin.index()+1, pin.term(), raft.Configuration{}, 1, nil); err == nil {
		t.Fatal("invalid voters")
	}
	listing(t, cli, client.Topic{Name: "a", Partitions: 1})
	first, err = n.db.FirstIndex()
	check(t, err)
	if n.db.DeleteRange(first, pin.index()+1) == nil || n.db.DeleteRange(first+1, first+1) == nil {
		t.Fatal("invalid deletion")
	}
	c.stop(t, lead)
	badStart := func() {
		t.Helper()
		node, e := openNode(c.cfg[lead], metadataConfig(), io.Discard, nil)
		if node != nil {
			node.Close()
			t.Fatal("accepted corrupt state")
		}
		if e == nil {
			t.Fatal("missing error")
		}
		t.Log(e)
	}
	check(t, os.Rename(path, filepath.Join(d.dir, "stage-99")))
	badStart()
	for _, i := range []int{4, 12, 36, len(raw) - 1} {
		b := bytes.Clone(raw)
		b[i] ^= 1
		check(t, os.WriteFile(path, b, 0600))
		badStart()
	}
	check(t, os.WriteFile(path, raw[:100], 0600))
	badStart()
	check(t, os.WriteFile(path, raw, 0600))
	extra := filepath.Join(d.dir, "foreign")
	check(t, os.WriteFile(extra, nil, 0600))
	badStart()
	check(t, os.Remove(extra))
	c.boot(t, lead)
	n = c.nodes[lead]
	d = n.db.images
	// An irreversible restore error signals the existing supervisor.
	live := liveFSM{n.fsm, n, d}
	cause := errors.New("restore stream close")
	if err := live.Restore(failingInput{bytes.NewReader(raw), cause}); !errors.Is(err, cause) {
		t.Fatal(err)
	}
	select {
	case <-n.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("replica did not stop")
	}
	if !errors.Is(n.Close(), cause) {
		t.Fatal(n.Close())
	}
	c.nodes[lead] = nil
	listing(t, c.dial(t, c.leader(t)), client.Topic{Name: "a", Partitions: 1})
}
