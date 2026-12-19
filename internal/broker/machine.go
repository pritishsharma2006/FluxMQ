package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"

	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

// Result contains only logical outcomes. Rejection is nil or a stable sentinel.
// Partition and Offset are the acknowledgement for a successful Produce.
type Result struct {
	Rejection error
	Partition uint16
	Offset    uint64
}

type Executor interface {
	Execute(context.Context, command.Command) (Result, error)
}

type DistributedExecutor interface {
	Executor
	Prepare(context.Context) error
}

type localExecutor struct {
	machine *TopicManager
	gate    chan struct{}
}

// A single admission slot lets waiting submitters withdraw without a worker
// goroutine. After the final cancellation check, persistence runs to completion.
func (e *localExecutor) Execute(ctx context.Context, cmd command.Command) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	select {
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case e.gate <- struct{}{}:
	}
	defer func() { <-e.gate }()
	m := e.machine
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	return m.applyLocked(cmd)
}

// Apply is the ordered application entry point for a committed command.
// The standalone executor uses the same transition under the same lock.
func (m *TopicManager) Apply(cmd command.Command) (Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applyLocked(cmd)
}

var ErrStopped = errors.New("authoritative state unavailable until recovery")

type failure struct{ err error }

// Concurrent Fetch calls can discover corruption under a shared lock.
// Preserve the first cause even if another partition fails simultaneously.
func (m *TopicManager) stop(err error) error {
	if m.failed.CompareAndSwap(nil, &failure{fmt.Errorf("%w: %w", ErrStopped, err)}) && m.stopped != nil {
		close(m.stopped)
		slog.Error("broker storage failed", "error", err)
	}
	return m.failed.Load().err
}

// Stopped also signals authoritative failures discovered by a fenced read.
func (m *TopicManager) Stopped() <-chan struct{} { return m.stopped }
func (m *TopicManager) Failure() error {
	if f := m.failed.Load(); f != nil {
		return f.err
	}
	return nil
}

func (m *TopicManager) RetainedBytes() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.retained
}

func (m *TopicManager) health() error {
	if m.topics == nil {
		return os.ErrClosed
	}
	return m.Failure()
}

func (m *TopicManager) applyLocked(cmd command.Command) (Result, error) {
	if err := m.health(); err != nil {
		return Result{}, err
	}
	codec := command.Codec{MaxKeySize: m.codec.MaxKeySize, MaxValueSize: m.codec.MaxValueSize}
	if err := codec.Validate(cmd); err != nil {
		if err == command.ErrPartition {
			return Result{Rejection: ErrInvalidPartitionID}, nil
		}
		if err == command.ErrTooLarge {
			return Result{Rejection: ErrResourceLimit}, nil
		}
		return Result{Rejection: err}, nil
	}
	switch v := cmd.(type) {
	case command.ReadFence:
		return Result{}, nil
	case command.CreateTopic:
		if _, exists := m.topics[v.Name]; exists {
			return Result{Rejection: ErrTopicExists}, nil
		}
		if m.published >= m.maxTopics || int(v.Partitions) > m.maxTotalPartitions-m.totalPartitions {
			return Result{Rejection: ErrResourceLimit}, nil
		}
		if err := m.create(v.Name, int(v.Partitions)); err != nil {
			return Result{}, m.stop(err)
		}
		return Result{}, nil
	case command.Produce:
		t, ok := m.topics[v.Topic]
		if !ok {
			return Result{Rejection: ErrTopicNotFound}, nil
		}
		id := v.Partition
		if id == command.AutoPartition {
			id = 0
			if v.Key != nil {
				h := fnv.New64a()
				h.Write(v.Key)
				id = uint16(h.Sum64() % uint64(len(t.parts)))
			}
		}
		if int(id) >= len(t.parts) {
			return Result{Rejection: ErrInvalidPartitionID}, nil
		}
		payload := uint64(len(v.Key)) + uint64(len(v.Value))
		// A legacy standalone catalog may already exceed a lowered limit.
		if m.retained > m.capacity || payload > m.capacity-m.retained {
			return Result{Rejection: ErrResourceLimit}, nil
		}
		off, err := t.parts[id].Append(storage.Record{TimestampMS: v.TimestampMS, Key: v.Key, Value: v.Value})
		if err == storage.ErrOffsetExhausted || err == storage.ErrRecordTooLarge {
			return Result{Rejection: ErrResourceLimit}, nil
		}
		if err != nil {
			return Result{}, m.stop(err)
		}
		m.retained += payload
		return Result{Partition: id, Offset: off}, nil
	case command.CommitOffset:
		k := protocol.OffsetKey{Consumer: v.Consumer, Topic: v.Topic, Partition: v.Partition}
		if err := m.validateOffset(k, v.NextOffset); err != nil {
			for _, logical := range []error{ErrTopicNotFound, ErrInvalidPartitionID, storage.ErrOffsetOutOfRange} {
				if errors.Is(err, logical) {
					return Result{Rejection: logical}, nil
				}
			}
			return Result{}, m.stop(err)
		}
		s := m.offsets
		if _, ok := s.entries[k]; !ok && len(s.entries) >= s.limit {
			return Result{Rejection: ErrResourceLimit}, nil
		}
		if err := s.commit(k, v.NextOffset); err != nil {
			return Result{}, m.stop(err)
		}
		return Result{}, nil
	default:
		return Result{Rejection: command.ErrType}, nil
	}
}

// submit adapts logical rejections to the existing standalone error API.
func (m *TopicManager) submit(ctx context.Context, cmd command.Command) (Result, error) {
	r, err := m.executor.Execute(ctx, cmd)
	if err != nil {
		return Result{}, err
	}
	return r, r.Rejection
}
