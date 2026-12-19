package replication

import (
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
)

type liveFSM struct {
	*machine
	node   *Node
	images *snapshotStore
}

func (f *liveFSM) Snapshot() (raft.FSMSnapshot, error) {
	s, err := f.capture()
	if err != nil {
		return nil, err
	}
	return liveSnapshot{s}, nil
}

// Raft wraps Open's reader and does not pass metadata to Restore. Bind
// the bytes to the current pin, then reconstruct from its immutable file.
// Lock order is snapshot store -> FSM -> manager -> partition -> segment.
// No proposal or Raft future is awaited under these locks.
func (f *liveFSM) Restore(input io.ReadCloser) (err error) {
	f.node.restoring.Store(true)
	defer f.node.restoring.Store(false)
	d := f.images
	d.mu.Lock()
	defer d.mu.Unlock()
	defer func() {
		if err != nil {
			d.fail(err)
		}
	}()
	h := d.current
	var got header
	_, err = io.ReadFull(input, got[:])
	hash := sha256.New()
	if err == nil && h == got && h.valid(d.manifest) {
		var n int64
		n, err = io.Copy(hash, io.LimitReader(input, h.size()+1))
		if err == nil && (n != h.size() || h.seal(hash.Sum(nil)) != h) {
			err = errors.New("invalid restore payload")
		}
	} else if err == nil {
		err = errors.New("unpinned snapshot")
	}
	if err = errors.Join(err, input.Close()); err != nil {
		return err
	}
	// An identical retransmission after a lost acknowledgement has already
	// passed both store verification and stream binding. No generation swap
	// or second application is needed.
	// Only Restore changes through, under both the store and FSM locks.
	if f.through == h.index() {
		state, e := f.status()
		if e != nil {
			return e
		}
		if state.Index != h.index() {
			return errors.New("stale restore retry")
		}
		return nil
	}
	file, err := d.open()
	if err != nil {
		return err
	}
	c := d.cfg
	c.DataDir, err = newGeneration(c, d.identity)
	if err != nil {
		return errors.Join(err, file.Close())
	}
	fresh, index, err := broker.RestoreState(io.NewSectionReader(file, int64(len(h)), h.size()), c, d.manifest, h.index(), f.node)
	if err = errors.Join(err, file.Close()); err != nil {
		if fresh != nil {
			err = errors.Join(err, fresh.Close())
		}
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failure != nil || index != h.index() || index < max(f.state.Index, f.through) {
		return errors.Join(errors.New("invalid restore boundary"), f.failure, fresh.Close())
	}
	// A lagging follower may have no entry at the installation boundary.
	// Its old tail cannot be retained across a gap. All of it is covered.
	last, err := d.db.LastIndex()
	if err == nil && last != 0 && last < h.index() {
		err = d.db.BoltStore.DeleteRange(1, last)
	}
	if err != nil {
		return errors.Join(err, fresh.Close())
	}
	f.node.readyTerm.Store(0)
	if err = f.source.ReplaceState(fresh); err != nil {
		return err
	}
	f.state = Result{Index: index}
	f.through = h.index()
	slog.Info("restored snapshot", "index", index, "term", h.term(), "retained_bytes", f.source.RetainedBytes())
	return nil
}
