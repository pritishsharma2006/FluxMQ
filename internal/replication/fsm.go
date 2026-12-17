// Package replication runs an experimental, consensus-only FluxMQ node.
// No public broker operation is served or materialized here.
package replication

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
)

const MaxProposalBytes = 64 << 10

var (
	ErrSnapshots = errors.New("complete snapshots unavailable")
	ErrSize      = errors.New("verification proposal exceeds 64 KiB")
	verifyCodec  = command.Codec{MaxKeySize: MaxProposalBytes, MaxValueSize: MaxProposalBytes}
)

// Result records the ordered verification stream, never a broker acknowledgement.
// Only CreateTopic-shaped probes are accepted. Other valid commands demonstrate
// logical rejection and are still part of the committed stream.
type Result struct {
	Index, Count uint64
	Digest       [sha256.Size]byte
	Rejected     bool
}

type verifier struct {
	mu      sync.Mutex
	state   Result
	failure error
	failed  chan struct{}
}

func newVerifier() *verifier { return &verifier{failed: make(chan struct{})} }

func (f *verifier) status() (Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, f.failure
}

func decode(data []byte) (command.Command, error) {
	if len(data) > MaxProposalBytes {
		return nil, ErrSize
	}
	return verifyCodec.Decode(data)
}

func (f *verifier) Apply(l *raft.Log) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failure != nil {
		return f.failure
	}
	cmd, err := decode(l.Data)
	if err == nil && (l.Type != raft.LogCommand || l.Index <= f.state.Index) {
		err = errors.New("invalid application order or entry type")
	}
	if err != nil {
		f.failure = fmt.Errorf("committed verification entry %d: %w", l.Index, err)
		close(f.failed)
		return f.failure
	}
	_, accepted := cmd.(command.CreateTopic)
	h := sha256.New()
	h.Write(f.state.Digest[:])
	h.Write(l.Data)
	h.Sum(f.state.Digest[:0])
	f.state.Count++
	f.state.Index = l.Index
	f.state.Rejected = !accepted
	return f.state
}

func (*verifier) Snapshot() (raft.FSMSnapshot, error) { return nil, ErrSnapshots }
func (*verifier) Restore(r io.ReadCloser) error       { return errors.Join(ErrSnapshots, r.Close()) }

// Reject both local persistence and incoming InstallSnapshot. A discard sink
// that reports success could authorize unsafe compaction.
type noSnapshots struct{}

func (noSnapshots) List() ([]*raft.SnapshotMeta, error) { return nil, nil }
func (noSnapshots) Open(string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	return nil, nil, ErrSnapshots
}
func (noSnapshots) Create(raft.SnapshotVersion, uint64, uint64, raft.Configuration, uint64, raft.Transport) (raft.SnapshotSink, error) {
	return nil, ErrSnapshots
}
