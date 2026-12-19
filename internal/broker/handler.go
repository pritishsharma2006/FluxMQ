package broker

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

var (
	ErrNotLeader          = errors.New("not leader")
	ErrNotReady           = errors.New("broker not ready")
	ErrConsensusUncertain = errors.New("consensus outcome uncertain")
)

func statusFor(err error) protocol.Status {
	switch {
	case err == nil:
		return protocol.StatusOK
	case errors.Is(err, ErrConsensusUncertain):
		return protocol.StatusConsensusUncertain
	case errors.Is(err, ErrNotReady):
		return protocol.StatusNotReady
	case errors.Is(err, ErrNotLeader):
		return protocol.StatusNotLeader
	case errors.Is(err, ErrStopped):
		return protocol.StatusStorageFailure
	case errors.Is(err, command.ErrInvalid), errors.Is(err, command.ErrType):
		return protocol.StatusInvalidRequest
	case errors.Is(err, protocol.ErrPayload), errors.Is(err, ErrInvalidName), errors.Is(err, ErrInvalidCount):
		return protocol.StatusInvalidRequest
	case errors.Is(err, ErrTopicNotFound):
		return protocol.StatusTopicNotFound
	case errors.Is(err, ErrTopicExists):
		return protocol.StatusTopicExists
	case errors.Is(err, ErrInvalidPartitionID):
		return protocol.StatusInvalidPartition
	case errors.Is(err, storage.ErrOffsetOutOfRange):
		return protocol.StatusOffsetOutOfRange
	case errors.Is(err, storage.ErrFetchTooSmall):
		return protocol.StatusFetchTooSmall
	case errors.Is(err, ErrResourceLimit), errors.Is(err, storage.ErrRecordTooLarge), errors.Is(err, storage.ErrOffsetExhausted):
		return protocol.StatusResourceLimit
	default:
		return protocol.StatusStorageFailure
	}
}

// Handle processes one validated frame. The server owns both payloads and
// closes on allocator failure. Return only public statuses for domain errors.
func (m *TopicManager) Handle(ctx context.Context, r protocol.Request, allocate func(int) ([]byte, error)) (protocol.Status, error) {
	status, err := m.handle(ctx, r, allocate)
	if r.Operation > 0 && int(r.Operation) < len(m.operations) {
		count := &m.operations[r.Operation]
		if status == protocol.StatusOK && err == nil {
			count.success.Add(1)
		} else {
			count.failure.Add(1)
		}
	}
	return status, err
}

func (m *TopicManager) handle(ctx context.Context, r protocol.Request, allocate func(int) ([]byte, error)) (protocol.Status, error) {
	if err := ctx.Err(); err != nil {
		return protocol.StatusInternalError, err
	}
	if m.failed.Load() != nil {
		return protocol.StatusStorageFailure, nil
	}
	switch r.Operation {
	case protocol.OpCommitOffset:
		k, next, err := protocol.DecodeCommitOffset(r.Payload)
		if err != nil {
			return protocol.StatusInvalidRequest, nil
		}
		// The transport has reserved the entire empty acknowledgement.
		return statusFor(m.commitOffset(ctx, k, next)), nil
	case protocol.OpGetCommittedOffset:
		k, err := protocol.DecodeGetCommittedOffset(r.Payload)
		if err != nil {
			return protocol.StatusInvalidRequest, nil
		}
		if err := m.fence(ctx); err != nil {
			return statusFor(err), nil
		}
		next, found, err := m.getCommittedOffset(k)
		if err != nil {
			return statusFor(err), nil
		}
		if m.maxResponse < protocol.ResponseHeaderSize+protocol.OffsetResultSize {
			return protocol.StatusResourceLimit, nil
		}
		b, err := allocate(protocol.OffsetResultSize)
		if err != nil {
			return protocol.StatusResourceLimit, err
		}
		return protocol.StatusOK, protocol.PutOffsetResult(b, next, found)
	case protocol.OpCreateTopic:
		t, err := protocol.DecodeCreate(r.Payload)
		if err != nil {
			return protocol.StatusInvalidRequest, nil
		}
		_, err = m.submit(ctx, command.CreateTopic(t))
		return statusFor(err), nil
	case protocol.OpListTopics:
		if protocol.DecodeEmpty(r.Payload) != nil {
			return protocol.StatusInvalidRequest, nil
		}
		if err := m.fence(ctx); err != nil {
			return statusFor(err), nil
		}
		topics, err := m.List()
		if err != nil {
			return statusFor(err), nil
		}
		items := make([]protocol.TopicInfo, len(topics))
		for i, t := range topics {
			items[i] = protocol.TopicInfo{Name: t.Name, Partitions: uint16(t.PartitionCount)}
		}
		n, err := protocol.ListSize(items)
		if err != nil {
			return protocol.StatusInternalError, err
		}
		if int64(n) > m.maxResponse-protocol.ResponseHeaderSize {
			return protocol.StatusResourceLimit, nil
		}
		b, err := allocate(n)
		if err != nil {
			return protocol.StatusResourceLimit, err
		}
		return protocol.StatusOK, protocol.PutList(b, items)
	case protocol.OpProduce:
		return m.produce(ctx, r.Payload, allocate)
	case protocol.OpFetch:
		return m.fetch(ctx, r.Payload, allocate)
	default:
		return protocol.StatusUnsupportedOperation, nil
	}
}

func (m *TopicManager) fence(ctx context.Context) error {
	if m.prepare == nil {
		return nil
	}
	_, err := m.submit(ctx, command.ReadFence{})
	return err
}

func (m *TopicManager) produce(ctx context.Context, b []byte, allocate func(int) ([]byte, error)) (protocol.Status, error) {
	p, err := protocol.DecodeProduce(b)
	if err != nil {
		return protocol.StatusInvalidRequest, nil
	}
	if int64(len(p.Key)) > int64(m.codec.MaxKeySize) || int64(len(p.Value)) > int64(m.codec.MaxValueSize) || m.maxResponse < protocol.ResponseHeaderSize+protocol.ProduceResultSize {
		return protocol.StatusResourceLimit, nil
	}
	if m.prepare != nil {
		if err := m.prepare(ctx); err != nil {
			return statusFor(err), nil
		}
	}
	// No known response allocation failure can occur after the durable append.
	out, err := allocate(protocol.ProduceResultSize)
	if err != nil {
		return protocol.StatusResourceLimit, err
	}
	if err := ctx.Err(); err != nil {
		return protocol.StatusInternalError, err
	}
	result, err := m.submit(ctx, command.Produce{Topic: p.Topic, Partition: p.Partition, TimestampMS: time.Now().UnixMilli(), Key: p.Key, Value: p.Value})
	if err != nil {
		return statusFor(err), nil
	}
	return protocol.StatusOK, protocol.PutProduceResult(out, result.Partition, result.Offset)
}

func (m *TopicManager) fetch(ctx context.Context, b []byte, allocate func(int) ([]byte, error)) (protocol.Status, error) {
	f, err := protocol.DecodeFetch(b)
	if err != nil {
		return protocol.StatusInvalidRequest, nil
	}
	if err := m.fence(ctx); err != nil {
		return statusFor(err), nil
	}
	room := min(int64(f.MaxBytes), m.maxResponse, int64(math.MaxInt)) - protocol.ResponseHeaderSize - protocol.FetchHeaderSize
	if room < 0 {
		return protocol.StatusFetchTooSmall, nil
	}
	// Bound storage work independently of transport reservations. Never wait
	// for a slot while holding request bytes.
	select {
	case m.fetchSlots <- struct{}{}:
		defer func() { <-m.fetchSlots }()
	default:
		return protocol.StatusResourceLimit, nil
	}
	// A disk record has ten more fixed bytes than a wire record. Allow that
	// difference per requested record, then trim to the exact wire boundary.
	diskBudget := room + int64(f.MaxRecords)*(storage.RecordOverhead-protocol.FetchRecordSize)
	records, err := m.fetchRecords(f, int(min(diskBudget, int64(math.MaxInt))))
	if err != nil {
		return statusFor(err), nil
	}
	if err := ctx.Err(); err != nil {
		return protocol.StatusInternalError, err
	}
	messages := make([]protocol.Message, 0, len(records))
	for _, r := range records {
		size := int64(protocol.FetchRecordSize) + int64(len(r.Key)) + int64(len(r.Value))
		if size > room {
			if len(messages) == 0 {
				return protocol.StatusFetchTooSmall, nil
			}
			break
		}
		room -= size
		messages = append(messages, protocol.Message{Offset: r.Offset, TimestampMS: r.TimestampMS, Key: r.Key, Value: r.Value})
	}
	// Storage supplies contiguous offsets strictly below MaxUint64.
	next := f.Offset + uint64(len(messages))
	n, err := protocol.FetchSize(next, messages)
	if err != nil {
		return protocol.StatusInternalError, err
	}
	out, err := allocate(n)
	if err != nil {
		return protocol.StatusResourceLimit, err
	}
	return protocol.StatusOK, protocol.PutFetch(out, next, messages)
}

// Fetch returns owned records, so response allocation needs no manager lock.
func (m *TopicManager) fetchRecords(f protocol.Fetch, budget int) ([]storage.Record, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	part, err := m.partition(f.Topic, int(f.Partition))
	if err != nil {
		return nil, err
	}
	records, err := part.Fetch(f.Offset, int(f.MaxRecords), budget)
	if err != nil && err != storage.ErrOffsetOutOfRange && err != storage.ErrFetchTooSmall {
		return nil, m.stop(err)
	}
	return records, err
}
