package broker

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

const snapshotName = "offsets.bin"
const snapshotVersion = 1

var offsetCRC = crc32.MakeTable(crc32.Castagnoli)
var errSnapshot = errors.New("invalid consumer offset snapshot")

type offsetMap map[protocol.OffsetKey]uint64

type offsetStore struct {
	mu      sync.Mutex
	path    string
	limit   int
	entries offsetMap
	failed  error
	persist func(string, []byte) error
}

func compareKeys(a, b protocol.OffsetKey) int {
	return cmp.Or(cmp.Compare(a.Consumer, b.Consumer), cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
}

func encodeSnapshot(entries offsetMap) ([]byte, error) {
	be := binary.BigEndian
	b := be.AppendUint16([]byte("FMOF"), snapshotVersion)
	b = be.AppendUint16(b, uint16(len(entries)))
	for _, k := range slices.SortedFunc(maps.Keys(entries), compareKeys) {
		entry, err := protocol.EncodeCommitOffset(k, entries[k])
		if err != nil {
			return nil, err
		}
		b = be.AppendUint16(b, uint16(len(entry)))
		b = append(b, entry...)
	}
	return be.AppendUint32(b, crc32.Checksum(b, offsetCRC)), nil
}

func decodeSnapshot(b []byte, limit int) (offsetMap, error) {
	be := binary.BigEndian
	if len(b) < 12 || string(b[:4]) != "FMOF" || crc32.Checksum(b[:len(b)-4], offsetCRC) != be.Uint32(b[len(b)-4:]) {
		return nil, errSnapshot
	}
	if version := be.Uint16(b[4:]); version != snapshotVersion {
		return nil, fmt.Errorf("unsupported offset version %d", version)
	}
	count := int(be.Uint16(b[6:]))
	if count > limit {
		return nil, fmt.Errorf("%w: %d offsets exceed max-offset-entries %d", ErrResourceLimit, count, limit)
	}
	b = b[8 : len(b)-4]
	entries := make(offsetMap)
	var prev protocol.OffsetKey
	for i := 0; i < count; i++ {
		if len(b) < 2 {
			return nil, errSnapshot
		}
		n := int(be.Uint16(b))
		b = b[2:]
		if n > len(b) {
			return nil, errSnapshot
		}
		k, next, err := protocol.DecodeCommitOffset(b[:n])
		if err != nil || k.Partition >= protocol.MaxPartitions || compareKeys(prev, k) >= 0 {
			return nil, errSnapshot
		}
		entries[k] = next
		prev = k
		b = b[n:]
	}
	if len(b) != 0 {
		return nil, errSnapshot
	}
	return entries, nil
}

func readSnapshot(path string, limit int) (offsetMap, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errSnapshot
	}
	maxSize := int64(12 + limit*(2+protocol.MaxCommitSize))
	if info.Size() > maxSize {
		return nil, fmt.Errorf("%w: offset snapshot exceeds byte bound for max-offset-entries %d", ErrResourceLimit, limit)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if int64(len(b)) != info.Size() {
		return nil, errSnapshot
	}
	return decodeSnapshot(b, limit)
}

// Publish a complete directory on first use. An established directory
// without its authoritative snapshot is never treated as an empty store.
func openOffsets(data string, limit int, m *TopicManager) (*offsetStore, error) {
	dir := filepath.Join(data, "offsets")
	path := filepath.Join(dir, snapshotName)
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		stage, err := os.MkdirTemp(data, ".offsets-")
		if err != nil {
			return nil, err
		}
		empty, err := encodeSnapshot(nil)
		if err != nil {
			return nil, err
		}
		if err := persistSnapshot(filepath.Join(stage, snapshotName), empty); err != nil {
			return nil, err
		}
		if err := os.Rename(stage, dir); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else if !info.IsDir() {
		return nil, errSnapshot
	}

	entries, err := readSnapshot(path, limit)
	if err != nil {
		return nil, err
	}
	for k, next := range entries {
		if err := m.validateOffset(k, next); err != nil {
			return nil, fmt.Errorf("committed offset %q/%s/%d at %d: %w", k.Consumer, k.Topic, k.Partition, next, err)
		}
	}
	// Only a validated live snapshot authorizes discarding an unpublished temp.
	tmp := path + ".tmp"
	if info, err := os.Lstat(tmp); err == nil {
		if !info.Mode().IsRegular() {
			return nil, errSnapshot
		}
		if err := os.Remove(tmp); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return &offsetStore{path: path, limit: limit, entries: entries, persist: persistSnapshot}, nil
}

func persistSnapshot(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	return publishSnapshot(f, tmp, path, data)
}

type snapshotFile interface {
	io.WriteCloser
	Sync() error
}

func publishSnapshot(f snapshotFile, tmp, path string, data []byte) error {
	n, err := f.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	// Close before replace on Windows. Never unlink the old snapshot first.
	return os.Rename(tmp, path)
}

// Called during startup or under the manager read lock. Log ends only grow.
// Release partition locks before taking the offset lock.
func (m *TopicManager) validateOffset(k protocol.OffsetKey, next uint64) error {
	p, err := m.partition(k.Topic, int(k.Partition))
	if err != nil {
		return err
	}
	end, err := p.NextOffset()
	if err != nil {
		return err
	}
	if next > end {
		return storage.ErrOffsetOutOfRange
	}
	return nil
}

func (m *TopicManager) commitOffset(ctx context.Context, k protocol.OffsetKey, next uint64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.validateOffset(k, next); err != nil {
		return err
	}
	s := m.offsets
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := s.entries[k]; !ok && len(s.entries) >= s.limit {
		return ErrResourceLimit
	}
	candidate := maps.Clone(s.entries)
	candidate[k] = next
	data, err := encodeSnapshot(candidate)
	if err != nil {
		return err
	}
	if err := s.persist(s.path, data); err != nil {
		s.failed = fmt.Errorf("offset persistence uncertain, reopen broker: %w", err)
		return s.failed
	}
	s.entries = candidate
	return nil
}

func (m *TopicManager) getCommittedOffset(k protocol.OffsetKey) (uint64, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, err := m.partition(k.Topic, int(k.Partition)); err != nil {
		return 0, false, err
	}
	s := m.offsets
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return 0, false, s.failed
	}
	next, found := s.entries[k]
	return next, found, nil
}
