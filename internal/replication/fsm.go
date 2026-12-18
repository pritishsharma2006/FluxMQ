// Package replication runs the Raft-backed metadata broker.
package replication

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
)

const MaxProposalBytes = 64 << 10

var (
	ErrSnapshots = errors.New("complete snapshots unavailable")
	ErrSize      = errors.New("encoded proposal exceeds 64 KiB")
	entryCodec   = command.Codec{MaxKeySize: MaxProposalBytes, MaxValueSize: MaxProposalBytes}
)

// Result associates a logical outcome with the exact committed entry.
type Result struct {
	Index   uint64
	Logical broker.Result
	// The isolated verification tests use these fields only.
	Count    uint64
	Digest   [32]byte
	Rejected bool
}

type transition func(command.Command, *raft.Log, Result) (Result, error)
type machine struct {
	apply   transition
	mu      sync.Mutex
	state   Result
	failure error
	failed  chan struct{}
}

func newMachine(apply transition) *machine {
	return &machine{apply: apply, failed: make(chan struct{})}
}

func (f *machine) status() (Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, f.failure
}

func decode(data []byte) (command.Command, error) {
	if len(data) > MaxProposalBytes {
		return nil, ErrSize
	}
	return entryCodec.Decode(data)
}

func (f *machine) Apply(l *raft.Log) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failure != nil {
		return f.failure
	}
	cmd, err := decode(l.Data)
	if err == nil && (l.Type != raft.LogCommand || l.Index <= f.state.Index) {
		err = errors.New("invalid application order or entry type")
	}
	var result Result
	if err == nil {
		result, err = f.apply(cmd, l, f.state)
	}
	if err != nil {
		f.failure = fmt.Errorf("committed entry %d: %w", l.Index, err)
		close(f.failed)
		return f.failure
	}
	result.Index = l.Index
	f.state = result
	return f.state
}

func (*machine) Snapshot() (raft.FSMSnapshot, error) { return nil, ErrSnapshots }
func (*machine) Restore(r io.ReadCloser) error       { return errors.Join(ErrSnapshots, r.Close()) }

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
