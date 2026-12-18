package replication

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/hashicorp/raft"
)

// The ordinary guard stays byte-for-byte compatible. A pending fork
// replacement binds the old high index to both pins in the same Bolt
// transaction as publication. This marker never travels over the wire.
func snapshotGuard(current, previous header, resetThrough uint64) []byte {
	guard := append(current[:], previous[:]...)
	if resetThrough != 0 {
		guard = binary.BigEndian.AppendUint64(guard, resetThrough)
		sum := sha256.Sum256(guard)
		guard = append(guard, sum[:]...)
	}
	return guard
}

// Called with no running Raft instance. Once the verified leader snapshot
// conflicts at an uncommitted index, no entry beyond it shares its prefix.
// Delete covered history and the whole divergent tail in one transaction.
// A crash before clearing the marker leaves either the old range or no logs.
func (d *snapshotStore) finishReset() error {
	if d.resetThrough == 0 {
		return nil
	}
	if err := d.verifyCurrent(); err != nil {
		return err
	}
	if d.resetThrough < d.current.index() {
		return errors.New("invalid snapshot reset range")
	}
	last, err := d.db.LastIndex()
	if err != nil {
		return err
	}
	if last != 0 {
		if last != d.resetThrough {
			return errors.New("log changed during snapshot reset")
		}
		var l raft.Log
		if err = d.db.GetLog(d.current.index(), &l); err != nil {
			return err
		}
		if l.Term == d.current.term() {
			return errors.New("snapshot reset lacks conflicting term")
		}
		if err = d.db.BoltStore.DeleteRange(1, last); err != nil {
			return err
		}
	}
	if err = d.db.Set(prefixKey, snapshotGuard(d.current, d.previous, 0)); err != nil {
		return err
	}
	d.resetThrough = 0
	return nil
}

// Raft v1.8 installSnapshot updates lastSnapshot but not lastLog. Simply
// deleting the divergent tail would leave stale election and AppendEntries
// state. Stop this follower synchronously inside the RPC, then join it
// outside the callback. Node.Close also waits for this worker. The leader
// must retry, so no success is acknowledged before verified restoration.
// Both the snapshot store and node admission locks are held at entry.
func (d *snapshotStore) restartFollower(r *raft.Raft) {
	n := d.node
	n.workers.Add(1)
	n.transport.SetHeartbeatHandler(nil)
	stopped := r.Shutdown()
	go func() {
		defer n.workers.Done()
		err := stopped.Error()
		d.mu.Lock()
		if err == nil {
			err = d.finishReset()
		}
		d.mu.Unlock()
		if err == nil {
			select {
			case <-n.stopping:
				return
			default:
			}
			err = n.startRaft(&liveFSM{n.fsm, n, d}, d)
		}
		if err != nil {
			d.fail(fmt.Errorf("restart follower after snapshot conflict: %w", err))
		}
	}()
}
