package replication

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sync"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

var snapshotActivation = []byte("FluxMQ/snapshot-activated/v1")

// FMR1 travels unchanged through InstallSnapshot. The Bolt prefix guard
// pins the entire header so List never guesses from directory ordering.
type header [100]byte

func (h header) index() uint64 { return binary.BigEndian.Uint64(h[4:]) }
func (h header) term() uint64  { return binary.BigEndian.Uint64(h[12:]) }
func (h header) size() int64   { return int64(binary.BigEndian.Uint64(h[28:])) }
func (h header) id() string    { return fmt.Sprintf("%x.snap", h[68:]) }
func (h header) seal(digest []byte) header {
	sum := sha256.Sum256(append(h[:68:68], digest...))
	copy(h[68:], sum[:])
	return h
}
func (h header) valid(manifest [32]byte) bool {
	return string(h[:4]) == "FMR1" && h.index() > 1 && h.index() < math.MaxUint64 && h.term() > 0 && binary.BigEndian.Uint64(h[20:]) == 1 && h.size() > 0 && h.size() <= broker.MaxStateBytes && bytes.Equal(h[36:68], manifest[:])
}

type snapshotStore struct {
	db                *store
	dir, identity     string
	cfg               config.Config
	manifest          [32]byte
	peers             raft.Configuration
	fsm               *machine
	node              *Node
	resetThrough      uint64
	mu                sync.Mutex
	current, previous header
	writing           bool
}

func (d *snapshotStore) init() error {
	guard, err := d.db.Get(prefixKey)
	if err != nil && !errors.Is(err, bolt.ErrKeyNotFound) {
		return err
	}
	// An activated voter must never be mistaken for a fresh logless peer
	// if the prefix guard goes missing.
	activated, e := d.db.Get(snapshotActivation)
	if e != nil && !errors.Is(e, bolt.ErrKeyNotFound) {
		return e
	}
	if e == nil && (!bytes.Equal(activated, []byte{1}) || len(guard) <= 1) {
		return errors.New("missing snapshot guard")
	}
	if len(guard) > 1 {
		const pair = 2 * len(header{})
		if len(guard) == pair+8+sha256.Size {
			d.resetThrough = binary.BigEndian.Uint64(guard[pair:])
			if d.resetThrough == 0 {
				return errors.New("invalid snapshot reset")
			}
		} else if len(guard) != pair {
			return errors.New("invalid snapshot guard")
		}
		copy(d.current[:], guard)
		copy(d.previous[:], guard[len(header{}):])
		if !d.current.valid(d.manifest) || d.previous != (header{}) && (!d.previous.valid(d.manifest) || d.previous.index() >= d.current.index() || d.previous.term() > d.current.term()) {
			return errors.New("invalid pinned snapshot metadata")
		}
		if _, err := os.Lstat(filepath.Join(d.dir, "fluxmq.mode")); err != nil {
			return err
		}
	}
	if _, err := config.ClaimDirectory(d.dir, "snapshots-v1\n"+d.identity); err != nil {
		return err
	}
	if err := syncParent(d.dir); err != nil {
		return err
	}
	if d.current.index() != 0 {
		if err := d.verifyCurrent(); err != nil {
			return err
		}
		if e != nil {
			return d.db.Set(snapshotActivation, []byte{1})
		}
	}
	return nil
}

// Only the pinned image is eligible. An older retained file may lack a
// continuous suffix, even if its own checksum passes.
func (d *snapshotStore) meta() *raft.SnapshotMeta {
	h := d.current
	return &raft.SnapshotMeta{Version: 1, ID: h.id(), Index: h.index(), Term: h.term(), Configuration: d.peers, ConfigurationIndex: 1, Size: h.size() + int64(len(h))}
}
func (d *snapshotStore) List() ([]*raft.SnapshotMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.current.index() == 0 {
		return nil, nil
	}
	return []*raft.SnapshotMeta{d.meta()}, nil
}

func (d *snapshotStore) fail(err error) error {
	if d.fsm != nil {
		f := d.fsm
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.failure == nil {
			f.failure = fmt.Errorf("%w: authoritative snapshot: %w", broker.ErrStopped, err)
			close(f.failed)
		}
	}
	return err
}

func (d *snapshotStore) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.current.index() == 0 || id != d.current.id() {
		return nil, nil, os.ErrNotExist
	}
	f, err := d.open()
	if err != nil {
		return nil, nil, d.fail(err)
	}
	return d.meta(), f, nil
}

func (d *snapshotStore) verifyCurrent() error {
	guard, err := d.db.Get(prefixKey)
	if err != nil {
		return err
	}
	if !bytes.Equal(guard, snapshotGuard(d.current, d.previous, d.resetThrough)) {
		return errors.New("snapshot guard changed")
	}
	f, err := d.open()
	if err != nil {
		return err
	}
	return f.Close()
}

func (d *snapshotStore) open() (*os.File, error) {
	path := filepath.Join(d.dir, d.current.id())
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("unsafe snapshot file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	actual, err := f.Stat()
	if err == nil && !os.SameFile(info, actual) {
		err = errors.New("snapshot identity changed")
	}
	if err == nil {
		err = d.verify(f, d.current)
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// ReadAt leaves the file positioned at zero for Raft.
func (d *snapshotStore) verify(f *os.File, h header) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	var got header
	if _, err = f.ReadAt(got[:], 0); err != nil {
		return err
	}
	if got != h || !h.valid(d.manifest) || info.Size() != h.size()+int64(len(h)) {
		return errors.New("snapshot metadata mismatch")
	}
	image := io.NewSectionReader(f, int64(len(h)), h.size())
	hash := sha256.New()
	if _, err = io.Copy(hash, image); err != nil {
		return err
	}
	if h.seal(hash.Sum(nil)) != h {
		return errors.New("snapshot envelope checksum mismatch")
	}
	index, err := broker.ValidateState(io.NewSectionReader(f, int64(len(h)), h.size()), d.cfg, d.manifest, h.index())
	if err != nil {
		return err
	}
	// With static configuration and no barriers, v1.8 dispatches only
	// commands to this FSM. No-ops advance the log but never this boundary.
	if index != h.index() {
		return errors.New("snapshot application boundary mismatch")
	}
	return nil
}

func (d *snapshotStore) Create(version raft.SnapshotVersion, index, term uint64, peers raft.Configuration, ci uint64, _ raft.Transport) (raft.SnapshotSink, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.writing || d.resetThrough != 0 {
		return nil, errSnapshotBusy
	}
	if version != 1 || ci != 1 || index <= 1 || index < d.current.index() || index == math.MaxUint64 || term == 0 || term < d.current.term() || !bytes.Equal(raft.EncodeConfiguration(peers), d.db.config) {
		return nil, errors.New("invalid or stale snapshot metadata")
	}
	file, err := os.CreateTemp(d.dir, "stage-")
	if err != nil {
		return nil, err
	}
	d.writing = true
	s := &diskSink{store: d, file: file}
	copy(s.h[:], "FMR1")
	binary.BigEndian.PutUint64(s.h[4:], index)
	binary.BigEndian.PutUint64(s.h[12:], term)
	binary.BigEndian.PutUint64(s.h[20:], ci)
	copy(s.h[36:], d.manifest[:])
	s.writer = limitedStage{file, broker.MaxStateBytes + int64(len(s.h))}
	return s, nil
}

type diskSink struct {
	store       *snapshotStore
	file        *os.File
	writer      limitedStage
	h           header
	local, done bool
	err         error
}

func (s *diskSink) ID() string { return s.h.id() }
func (s *diskSink) Write(p []byte) (int, error) {
	if s.done {
		return 0, os.ErrClosed
	}
	if s.err != nil {
		return 0, s.err
	}
	n, err := s.writer.Write(p)
	s.err = err
	return n, err
}
func (s *diskSink) Cancel() error {
	if s.done {
		return nil
	}
	s.done = true
	d := s.store
	d.mu.Lock()
	defer d.mu.Unlock()
	d.writing = false
	s.err = os.ErrClosed
	return errors.Join(s.file.Close(), os.Remove(s.file.Name()))
}
func (s *diskSink) Close() error {
	if !s.done {
		s.done = true
		s.err = s.publish()
	}
	return s.err
}
func (s *diskSink) publish() (err error) {
	d := s.store
	d.mu.Lock()
	defer d.mu.Unlock()
	defer func() { d.writing = false }()
	path := s.file.Name()
	defer func() {
		if path != "" {
			err = errors.Join(err, os.Remove(path))
		}
	}()
	err = errors.Join(s.err, s.file.Sync())
	if err == nil {
		var h header
		_, err = s.file.ReadAt(h[:], 0)
		if err == nil && (!bytes.Equal(h[:28], s.h[:28]) || s.local && h != s.h) {
			err = errors.New("Raft snapshot metadata mismatch")
		}
		if err == nil {
			s.h = h
			err = d.verify(s.file, h)
		}
	}
	if err = errors.Join(err, s.file.Close()); err != nil {
		return err
	}
	h := s.h
	term, err := d.db.number("CurrentTerm")
	if err != nil {
		return err
	}
	if h.term() > term {
		return errors.New("snapshot from future term")
	}
	r := d.db.runtime.Load()
	var committed uint64
	if !s.local {
		if r == nil || r.State() == raft.Shutdown {
			return errSnapshotBusy
		}
		committed = max(r.AppliedIndex(), r.CommitIndex())
		if h.index() < committed {
			return errors.New("backward snapshot installation")
		}
		if committed > d.current.index() {
			var floor raft.Log
			if err = d.db.GetLog(committed, &floor); err != nil {
				return d.fail(err)
			}
			if h.term() < floor.Term {
				return errors.New("snapshot predates committed term")
			}
		}
	}
	// The follower may have persisted and restored this exact snapshot
	// before the leader received an acknowledgement. Raft needs a successful
	// InstallSnapshot to advance nextIndex. Never rotate the pin on retry.
	if h.index() == d.current.index() {
		if s.local || h != d.current {
			return errors.New("duplicate or conflicting snapshot")
		}
		if err = d.verifyCurrent(); err != nil {
			return d.fail(err)
		}
		return nil
	}
	// The current pin can outlive its physical log entry. Only a new
	// boundary requires overlap checks.
	last, err := d.db.LastIndex()
	if err != nil {
		return err
	}
	var resetThrough uint64
	if s.local || last >= h.index() {
		var l raft.Log
		if err = d.db.GetLog(h.index(), &l); err != nil {
			return d.fail(err)
		}
		if l.Term != h.term() || l.Type != raft.LogCommand {
			// Same index and term implies the same command under Raft's log
			// matching property. A type mismatch alone is not evidence of a fork.
			if s.local || l.Term == h.term() || h.index() <= committed || r.State() != raft.Follower {
				return errors.New("snapshot conflicts with protected log")
			}
			n := d.node
			n.mu.Lock()
			defer n.mu.Unlock()
			select {
			case <-n.stopping:
				return raft.ErrRaftShutdown
			default:
			}
			if len(n.pending) != 0 {
				return errSnapshotBusy
			}
			resetThrough = last
		}
	}
	// Interrupted publication can leave an unpinned regular file here.
	dest := filepath.Join(d.dir, h.id())
	if info, e := os.Lstat(dest); e == nil && !info.Mode().IsRegular() {
		return errors.New("unsafe snapshot destination")
	} else if e != nil && !errors.Is(e, os.ErrNotExist) {
		return e
	}
	if err = publishFile(path, dest); err != nil {
		return err
	}
	path = ""
	// This synchronous Bolt write is the publication point. An ambiguous
	// database failure requires shutdown, never further log deletion.
	if err = d.db.Set(prefixKey, snapshotGuard(h, d.current, resetThrough)); err != nil {
		return d.fail(err)
	}
	if d.current.index() == 0 {
		if err = d.db.Set(snapshotActivation, []byte{1}); err != nil {
			return d.fail(err)
		}
	}
	old := d.previous
	d.previous, d.current = d.current, h
	d.resetThrough = resetThrough
	if old.index() != 0 {
		if e := os.Remove(filepath.Join(d.dir, old.id())); e != nil && !errors.Is(e, os.ErrNotExist) {
			slog.Warn("retire snapshot", "error", e)
		}
	}
	if resetThrough != 0 {
		d.restartFollower(r)
		return errors.New("snapshot pinned, retry installation after follower log reset")
	}
	return nil
}

type liveSnapshot struct{ *stateSnapshot }

func (s liveSnapshot) Persist(sink raft.SnapshotSink) error {
	target, ok := sink.(*diskSink)
	if !ok {
		return errors.Join(errors.New("expected durable snapshot sink"), sink.Cancel())
	}
	target.local = true
	binary.BigEndian.PutUint64(target.h[28:], uint64(s.size))
	target.h = target.h.seal(s.digest[:])
	if _, err := target.Write(target.h[:]); err != nil {
		return errors.Join(err, target.Cancel())
	}
	return s.stateSnapshot.Persist(sink)
}
