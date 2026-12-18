package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
)

var identityKey = []byte("FluxMQ/identity/v1")
var prefixKey = []byte("FluxMQ/has-prefix/v1")

// The static configuration at index one is the only supported membership
// entry. Extensions are reserved for a local checksum over logical log fields.
type store struct {
	*bolt.BoltStore
	codec  command.Codec
	config []byte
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

// Only Raft's normal conflicting suffix repair is allowed.
func (s *store) DeleteRange(first, last uint64) error {
	if first <= 1 {
		return errors.New("consensus prefix removal disabled")
	}
	return s.BoltStore.DeleteRange(first, last)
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
	if !bytes.Equal(guard, []byte{1}) || first != 1 || last == math.MaxUint64 {
		return errors.New("missing or invalid consensus prefix")
	}
	var prev uint64
	for i := uint64(1); i <= last; i++ {
		var l raft.Log
		if err := s.GetLog(i, &l); err != nil {
			return fmt.Errorf("read log %d: %w", i, err)
		}
		if err := s.check(&l); err != nil {
			return fmt.Errorf("validate log %d: %w", i, err)
		}
		if l.Term < prev || l.Term > term {
			return fmt.Errorf("invalid term at index %d", i)
		}
		prev = l.Term
	}
	return nil
}

func openStore(root, identity string, fresh bool, peers raft.Configuration, codec command.Codec) (*store, error) {
	dir := filepath.Join(root, "raft")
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
		if len(entries) != 1 || entries[0].Name() != "raft.db" {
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
	s := &store{db, codec, raft.EncodeConfiguration(peers)}
	if !fresh {
		if err := s.validate(identity, peers); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}
	return s, nil
}
