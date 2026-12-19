package replication

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

var errSnapshotBusy = errors.New("snapshot resources in use")
var restoring atomic.Bool

func newBrokerMachine(codec command.Codec, manifest [32]byte, m *broker.TopicManager) *machine {
	f := newMachine(codec, brokerTransition(m))
	f.capturing = new(atomic.Bool)
	f.source = m
	f.manifest = manifest
	return f
}

type limitedStage struct {
	w         io.Writer
	remaining int64
}

func (s *limitedStage) Write(p []byte) (int, error) {
	if int64(len(p)) > s.remaining {
		return 0, broker.ErrStateBudget
	}
	n, err := s.w.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	s.remaining -= int64(n)
	return n, err
}

// A capture owns only its private staging file and admission token.
// No manager or partition is consulted during Persist or Release.
type stateSnapshot struct {
	mu     sync.Mutex
	file   *os.File
	path   string
	size   int64
	digest [32]byte
	busy   *atomic.Bool
}

var _ raft.FSMSnapshot = (*stateSnapshot)(nil)

// capture is intentionally separate from the production Raft callback.
func (f *machine) capture() (*stateSnapshot, error) {
	return f.stage("", broker.MaxStateBytes)
}

func (f *machine) stage(dir string, limit int64) (*stateSnapshot, error) {
	if f.source == nil {
		return nil, ErrSnapshots
	}
	if !f.capturing.CompareAndSwap(false, true) {
		return nil, errSnapshotBusy
	}
	file, err := os.CreateTemp(dir, "fluxmq-capture-*")
	if err != nil {
		f.capturing.Store(false)
		return nil, err
	}
	s := &stateSnapshot{file: file, path: file.Name(), busy: f.capturing}
	hash := sha256.New()
	buffered := bufio.NewWriterSize(io.MultiWriter(file, hash), 64<<10)
	limit = min(limit, broker.MaxStateBytes)
	out := &limitedStage{buffered, limit}
	f.mu.Lock()
	err = f.failure
	if err == nil {
		err = f.source.WriteState(out, f.manifest, f.state.Index)
	}
	f.mu.Unlock()
	if err == nil {
		err = buffered.Flush()
	}
	if err != nil {
		return nil, errors.Join(err, s.cleanup())
	}
	s.size = limit - out.remaining
	hash.Sum(s.digest[:0])
	return s, nil
}

func (s *stateSnapshot) Persist(sink raft.SnapshotSink) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.file == nil {
		err = os.ErrClosed
	} else {
		// Compare with the original capture even if a staged file was damaged.
		h := sha256.New()
		_, err = io.CopyN(io.MultiWriter(sink, h), io.NewSectionReader(s.file, 0, s.size), s.size)
		if err == nil && !bytes.Equal(h.Sum(nil), s.digest[:]) {
			err = errors.New("snapshot staging checksum mismatch")
		}
		if err == nil {
			err = sink.Close()
		}
	}
	if err != nil {
		return errors.Join(err, sink.Cancel())
	}
	return nil
}

func (s *stateSnapshot) cleanup() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.file != nil {
		err = s.file.Close()
		s.file = nil
	}
	if s.path != "" {
		if remove := os.Remove(s.path); remove != nil && !errors.Is(remove, os.ErrNotExist) {
			return errors.Join(err, remove)
		}
		s.path = ""
		s.busy.Store(false)
	}
	return err
}

func (s *stateSnapshot) Release() {
	// Raft's Release has no error return. A failed unlink can be retried and
	// keeps the slot charged so repeated failures cannot accumulate files.
	if err := s.cleanup(); err != nil {
		slog.Error("release snapshot", "error", err)
	}
}

// An isolated generation accepts subsequent committed Apply calls only.
// It cannot serve client traffic, propose, or replace a running manager.
type offlineExecutor struct{}

func (offlineExecutor) Prepare(context.Context) error { return broker.ErrNotReady }
func (offlineExecutor) Execute(context.Context, command.Command) (broker.Result, error) {
	return broker.Result{}, broker.ErrNotReady
}

type restoredState struct {
	*machine
	dir    string
	owner  os.FileInfo
	closed bool
}

// Close is called by the owner after it stops using the isolated state.
func (s *restoredState) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.source != nil && !s.closed {
		err = s.source.Close()
		s.closed = true
	}
	if s.dir == "" {
		return err
	}
	info, e := os.Lstat(s.dir)
	if e != nil {
		return errors.Join(err, e)
	}
	if !info.IsDir() || !os.SameFile(info, s.owner) {
		return errors.Join(err, errors.New("restore directory identity changed"))
	}
	if e = os.RemoveAll(s.dir); e != nil {
		return errors.Join(err, e)
	}
	s.dir = ""
	return err
}

// restoreSnapshot consumes and closes input. Never use the configured data
// directory for scratch space or publish this candidate to a live Node.
func restoreSnapshot(c config.Config, meta raft.SnapshotMeta, input io.ReadCloser) (*restoredState, error) {
	if !restoring.CompareAndSwap(false, true) {
		return nil, errors.Join(errSnapshotBusy, input.Close())
	}
	defer restoring.Store(false)
	if c.Mode != "raft" || (meta.Index == 0) != (meta.Term == 0) {
		return nil, errors.Join(errors.New("invalid restore context"), input.Close())
	}
	if err := c.Validate(); err != nil {
		return nil, errors.Join(err, input.Close())
	}
	voters, err := c.Voters()
	if err != nil {
		return nil, errors.Join(err, input.Close())
	}
	codec := proposalCodec(c)
	if codec.MaxEncodedSize() > MaxPendingBytes {
		return nil, errors.Join(ErrSize, input.Close())
	}
	manifest := fingerprint(c, voters, "messaging-v1")
	file, err := os.CreateTemp("", "fluxmq-input-*")
	if err != nil {
		return nil, errors.Join(err, input.Close())
	}
	n, err := io.Copy(&limitedStage{file, broker.MaxStateBytes}, io.LimitReader(input, broker.MaxStateBytes+1))
	err = errors.Join(err, input.Close())
	var result *restoredState
	if err == nil {
		result, err = buildGeneration(c, manifest, meta.Index, io.NewSectionReader(file, 0, n))
	}
	err = errors.Join(err, file.Close(), os.Remove(file.Name()))
	if err != nil {
		if result != nil {
			err = errors.Join(err, result.Close())
		}
		return nil, err
	}
	return result, nil
}

func buildGeneration(c config.Config, manifest [32]byte, through uint64, src *io.SectionReader) (*restoredState, error) {
	dir, err := os.MkdirTemp("", "fluxmq-restore-*")
	if err != nil {
		return nil, err
	}
	owner, err := os.Lstat(dir)
	if err != nil {
		return nil, errors.Join(err, os.Remove(dir))
	}
	c.DataDir = dir
	m, index, err := broker.RestoreState(src, c, manifest, through, offlineExecutor{})
	f := newBrokerMachine(proposalCodec(c), manifest, m)
	candidate := &restoredState{machine: f, dir: dir, owner: owner}
	if err != nil {
		return nil, errors.Join(err, candidate.Close())
	}
	f.state.Index = index
	f.through = through
	return candidate, nil
}
