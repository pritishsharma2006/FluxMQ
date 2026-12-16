package client

import (
	"context"
	"errors"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// AutoPartition delegates Produce routing to the broker. Nil keys route
// to partition zero. Present keys (including empty) use FNV-1a 64 modulo count.
const AutoPartition uint16 = protocol.AutoPartition

// Topic describes a published topic.
type Topic struct {
	Name       string
	Partitions uint16
}

// ProduceResult identifies a durable broker acknowledgement.
type ProduceResult struct {
	Partition uint16
	Offset    uint64
}

// FetchRequest specifies an explicit starting offset. MaxRecords is 1..1024.
// MaxBytes includes the complete response frame and is capped at MaxResponseSize.
type FetchRequest struct {
	Topic      string
	Partition  uint16
	Offset     uint64
	MaxRecords uint16
	MaxBytes   uint32
}

// Record holds one fetched message. TimestampMS is Unix milliseconds. Key
// and Value are capacity-limited slices owned by this result. They remain
// valid after the next call and after Close. A nil key means absent.
type Record struct {
	Offset      uint64
	TimestampMS int64
	Key, Value  []byte
}

// FetchResult returns complete records and the next explicit offset.
type FetchResult struct {
	Records    []Record
	NextOffset uint64
}

// CreateTopic publishes a topic with 1..64 partitions. Check ErrUncertain
// before deciding how to handle a failed mutation.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions uint16) error {
	return c.exchange(ctx, protocol.OpCreateTopic, protocol.ResponseHeaderSize, func() ([]byte, error) {
		return protocol.EncodeCreate(protocol.TopicInfo{Name: name, Partitions: partitions})
	}, protocol.DecodeEmpty)
}

// ListTopics returns a snapshot ordered by topic name.
func (c *Client) ListTopics(ctx context.Context) ([]Topic, error) {
	var result []Topic
	err := c.exchange(ctx, protocol.OpListTopics, c.cfg.MaxResponseSize, func() ([]byte, error) { return nil, nil }, func(b []byte) error {
		topics, err := protocol.DecodeList(b)
		if err != nil {
			return err
		}
		result = make([]Topic, len(topics))
		for i, t := range topics {
			result[i] = Topic(t)
		}
		return nil
	})
	return result, err
}

// Produce appends one message. Do not modify key or value until return.
// Explicit IDs are zero-based. The SDK never retries an uncertain append.
func (c *Client) Produce(ctx context.Context, topic string, partition uint16, key, value []byte) (ProduceResult, error) {
	var result ProduceResult
	const replySize = protocol.ResponseHeaderSize + protocol.ProduceResultSize
	err := c.exchange(ctx, protocol.OpProduce, replySize, func() ([]byte, error) {
		if partition != AutoPartition && partition >= protocol.MaxPartitions {
			return nil, errors.New("invalid partition")
		}
		if !protocol.ValidTopicName(topic) {
			return nil, errors.New("invalid topic")
		}
		if int64(len(key)) > c.cfg.MaxKeySize || int64(len(value)) > c.cfg.MaxValueSize {
			return nil, errors.New("key or value exceeds configured limit")
		}
		// Check the complete request before allocating a potentially large payload.
		if int64(protocol.RequestHeaderSize+11+len(topic))+int64(len(key))+int64(len(value)) > c.cfg.MaxRequestSize || replySize > c.cfg.MaxResponseSize {
			return nil, protocol.ErrFrameTooLarge
		}
		return protocol.EncodeProduce(protocol.Produce{Topic: topic, Partition: partition, Key: key, Value: value})
	}, func(b []byte) error {
		id, off, err := protocol.DecodeProduceResult(b)
		if err != nil {
			return err
		}
		if partition != AutoPartition && id != partition || partition == AutoPartition && key == nil && id != 0 {
			return errors.New("unexpected acknowledged partition")
		}
		result = ProduceResult{id, off}
		return nil
	})
	return result, err
}

// Fetch reads immediately without committing offsets. At the log end it
// returns no records and the requested offset. A positive byte limit too
// small for a successful response permits a broker error header.
func (c *Client) Fetch(ctx context.Context, f FetchRequest) (FetchResult, error) {
	var result FetchResult
	f.MaxBytes = min(f.MaxBytes, uint32(c.cfg.MaxResponseSize))
	limit := max(int64(f.MaxBytes), int64(protocol.ResponseHeaderSize))
	err := c.exchange(ctx, protocol.OpFetch, limit, func() ([]byte, error) {
		if f.Partition >= protocol.MaxPartitions {
			return nil, errors.New("invalid partition")
		}
		return protocol.EncodeFetch(protocol.Fetch(f))
	}, func(b []byte) error {
		var err error
		result, err = decodeFetch(c.cfg, f, b)
		return err
	})
	return result, err
}

func decodeFetch(cfg Config, f FetchRequest, b []byte) (FetchResult, error) {
	next, messages, err := protocol.DecodeFetchResult(b)
	if err != nil {
		return FetchResult{}, err
	}
	// DecodeFetchResult already verified contiguity and next >= count.
	if len(messages) > int(f.MaxRecords) || next-uint64(len(messages)) != f.Offset {
		return FetchResult{}, errors.New("unexpected fetch range")
	}
	records := make([]Record, len(messages))
	for i, m := range messages {
		if int64(len(m.Key)) > cfg.MaxKeySize || int64(len(m.Value)) > cfg.MaxValueSize {
			return FetchResult{}, errors.New("record exceeds configured limits")
		}
		records[i] = Record(m)
	}
	return FetchResult{records, next}, nil
}
