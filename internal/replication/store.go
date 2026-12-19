package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

var identityKey = []byte("FluxMQ/identity/v1")
var prefixKey = []byte("FluxMQ/has-prefix/v1")

// The static configuration at index one is the only supported membership
// entry. Extensions are reserved for a local checksum over logical log fields.
type store struct {
	*bolt.BoltStore
	images  *snapshotStore
	runtime atomic.Pointer[raft.Raft]
	codec   command.Codec
	config  []byte
}

func checksum(l *raft.Log) []byte {
	h := sha256.New()
	h.Write(binary.BigEndian.AppendUint64(nil, l.Index))
	h.Write(binary.BigEndian.AppendUint64(nil, l.Term))
	h.Write([]byte{byte(l.Type)})
	h.Write(l.Data)
	return h.Sum(nil)
}

func (s *store) check(l *raft.Log) error {
	if l.Term == 0 || l.Index == 0 {
		return errors.New("zero term or index")
	}
	switch {
	case l.Index == 1:
		if l.Term != 1 || l.Type != raft.LogConfiguration || !bytes.Equal(l.Data, s.config) {
			return errors.New("invalid initial voter configuration")
		}
	case l.Type == raft.LogCommand:
		if _, err := s.codec.Decode(l.Data); err != nil {
			return err
		}
	case l.Type == raft.LogNoop && len(l.Data) == 0:
	default:
		return fmt.Errorf("unsupported Raft log type %v", l.Type)
	}
	return nil
}

func (s *store) StoreLog(l *raft.Log) error { return s.StoreLogs([]*raft.Log{l}) }
func (s *store) StoreLogs(logs []*raft.Log) error {
	batch := make([]*raft.Log, len(logs))
	for i, l := range logs {
		if err := s.check(l); err != nil {
			return fmt.Errorf("refusing entry %d: %w", l.Index, err)
		}
		copyLog := *l
		copyLog.Extensions = checksum(l)
		batch[i] = &copyLog
	}
	// Persist a guard before first publication. An interrupted first append
	// must never make a formerly initialized voter look like an empty peer.
	if len(batch) > 0 && batch[0].Index == 1 {
		if d := s.images; d != nil {
			d.mu.Lock()
			defer d.mu.Unlock()
			if d.current.index() != 0 {
				return errors.New("cannot replace pinned snapshot guard")
			}
		}
		if err := s.Set(prefixKey, []byte{1}); err != nil {
			return err
		}
	}
	return s.BoltStore.StoreLogs(batch)
}

func (s *store) GetLog(i uint64, l *raft.Log) error {
	*l = raft.Log{}
	if err := s.BoltStore.GetLog(i, l); err != nil {
		return err
	}
	if l.Index != i || !bytes.Equal(l.Extensions, checksum(l)) {
		return fmt.Errorf("invalid consensus entry %d", i)
	}
	l.Extensions = nil
	return nil
}

// Raft deletes either an uncommitted conflicting tail or a covered prefix.
// A snapshot installation may already have discarded a disconnected prefix.
func (s *store) DeleteRange(first, last uint64) error {
	var boundary uint64
	if d := s.images; d != nil {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.resetThrough != 0 {
			return errSnapshotBusy
		}
		boundary = d.current.index()
	}
	low, err := s.FirstIndex()
	if err != nil {
		return err
	}
	high, err := s.LastIndex()
	if err != nil {
		return err
	}
	if first == 0 && high == 0 && last <= boundary && boundary != 0 {
		return nil
	}
	if first == 0 || first < low || last < first || last > high {
		return errors.New("invalid consensus deletion range")
	}
	if r := s.runtime.Load(); r != nil && last == high && first > max(1, boundary, r.CommitIndex(), r.AppliedIndex()) {
		return s.BoltStore.DeleteRange(first, last)
	}
	d := s.images
	if d == nil || first != low || last > boundary || high-last < d.cfg.TrailingLogs {
		return errors.New("unverified consensus prefix removal")
	}
	if err := d.verifyCurrent(); err != nil {
		return d.fail(err)
	}
	if err := s.BoltStore.DeleteRange(first, last); err != nil {
		return err
	}
	slog.Info("compacted consensus entries", "first", first, "last", last, "snapshot_index", boundary)
	return nil
}

func (s *store) number(key string) (uint64, error) {
	b, err := s.Get([]byte(key))
	if errors.Is(err, bolt.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(b) != 8 {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return binary.BigEndian.Uint64(b), nil
}

// Inspect retained history before NewRaft scans it. Never apply entries
// here: a persisted suffix may still be uncommitted.
func (s *store) validate(identity string, peers raft.Configuration) error {
	got, err := s.Get(identityKey)
	if err != nil {
		return fmt.Errorf("read consensus identity: %w", err)
	}
	if string(got) != identity {
		return errors.New("consensus identity mismatch")
	}
	term, err := s.number("CurrentTerm")
	if err != nil {
		return err
	}
	vote, err := s.number("LastVoteTerm")
	if err != nil {
		return err
	}
	candidate, err := s.Get([]byte("LastVoteCand"))
	if err != nil && !errors.Is(err, bolt.ErrKeyNotFound) {
		return err
	}
	validVote := vote == 0 && errors.Is(err, bolt.ErrKeyNotFound)
	for _, peer := range peers.Servers {
		if vote > 0 && string(candidate) == string(peer.Address) {
			validVote = true
		}
	}
	if !validVote || vote > term || term == math.MaxUint64 {
		return errors.New("invalid persisted term or vote")
	}
	first, err := s.FirstIndex()
	if err != nil {
		return err
	}
	last, err := s.LastIndex()
	if err != nil {
		return err
	}
	guard, err := s.Get(prefixKey)
	if err != nil && !errors.Is(err, bolt.ErrKeyNotFound) {
		return err
	}
	// A new follower can vote before receiving the first entry.
	if last == 0 && first == 0 && errors.Is(err, bolt.ErrKeyNotFound) {
		return nil
	}
	var pin header
	if s.images != nil {
		pin = s.images.current
	}
	if pin.index() == 0 && (!bytes.Equal(guard, []byte{1}) || first != 1) ||
		pin.index() != 0 && (pin.term() > term || first > pin.index()+1) ||
		(first == 0) != (last == 0) || first > last || last == math.MaxUint64 {
		return errors.New("missing or invalid consensus prefix")
	}
	// A pending installation still has the old log (or an empty log
	// after the atomic range deletion). Validate against the previous pin.
	if s.images != nil && s.images.resetThrough != 0 && last != 0 {
		pin = s.images.previous
		if first > pin.index()+1 {
			return errors.New("gap before conflicting suffix")
		}
	}
	var prev uint64
	for i := first; i != 0 && i <= last; i++ {
		var l raft.Log
		if err := s.GetLog(i, &l); err != nil {
			return fmt.Errorf("read log %d: %w", i, err)
		}
		if err := s.check(&l); err != nil {
			return fmt.Errorf("validate log %d: %w", i, err)
		}
		if l.Term < prev || l.Term > term ||
			i <= pin.index() && l.Term > pin.term() ||
			i >= pin.index() && l.Term < pin.term() ||
			i == pin.index() && l.Type != raft.LogCommand {
			return fmt.Errorf("invalid term at index %d", i)
		}
		prev = l.Term
	}
	return nil
}

func openStore(cfg config.Config, identity string, fresh bool, peers raft.Configuration, codec command.Codec, manifest [32]byte, production bool) (*store, error) {
	dir := filepath.Join(cfg.DataDir, "raft")
	path := filepath.Join(dir, "raft.db")
	if fresh {
		if err := os.Mkdir(dir, 0700); err != nil {
			return nil, err
		}
	} else {
		info, err := os.Lstat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, errors.New("expected raft directory")
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		if len(entries) < 1 || entries[0].Name() != "raft.db" ||
			len(entries) > 1 && (!production || len(entries) != 2 || entries[1].Name() != "snapshots" ||
				!entries[1].IsDir() || entries[1].Type()&os.ModeSymlink != 0) {
			return nil, errors.New("missing or unexpected consensus files")
		}
		info, err = os.Lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() < 4096 {
			return nil, errors.New("invalid consensus database")
		}
	}
	db, err := bolt.NewBoltStore(path)
	if err != nil {
		return nil, fmt.Errorf("open consensus database: %w", err)
	}
	s := &store{BoltStore: db, codec: codec, config: raft.EncodeConfiguration(peers)}
	if production {
		d := &snapshotStore{db: s, dir: filepath.Join(dir, "snapshots"), cfg: cfg, identity: identity, peers: peers, manifest: manifest}
		s.images = d
		if err := d.init(); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}
	if !fresh {
		if err := s.validate(identity, peers); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}
	if production {
		if err := s.images.finishReset(); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}
	return s, nil
}
