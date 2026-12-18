// Package command defines the deterministic inputs to broker application.
// Version 1 reuses three frozen payload layouts, without TCP frame metadata.
package command

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

const (
	Version       uint16 = 1
	createTopic   uint16 = 1
	produce       uint16 = 2
	commitOffset  uint16 = 3
	readFence     uint16 = 4
	AutoPartition uint16 = 65535
)

var (
	ErrInvalid   = errors.New("invalid command")
	ErrPartition = errors.New("invalid command partition")
	ErrTooLarge  = errors.New("command exceeds size limit")
	ErrVersion   = errors.New("unsupported command version")
	ErrType      = errors.New("unsupported command type")
)

// Commands are values. Keep their buffers unchanged until Encode or Execute returns.
type Command interface{ command() }

type ReadFence struct{}

func (ReadFence) command() {}

type CreateTopic struct {
	Name       string
	Partitions uint16
}
type Produce struct {
	Topic       string
	Partition   uint16
	TimestampMS int64
	Key, Value  []byte
}
type CommitOffset struct {
	Consumer, Topic string
	Partition       uint16
	NextOffset      uint64
}

func (CreateTopic) command()  {}
func (Produce) command()      {}
func (CommitOffset) command() {}

type Codec struct{ MaxKeySize, MaxValueSize uint32 }

// Validate checks static constraints only. The state machine checks the catalog,
// available capacity and current log end at the command's position in the order.
func (c Codec) Validate(cmd Command) error {
	switch v := cmd.(type) {
	case ReadFence:
		return nil
	case CreateTopic:
		if !protocol.ValidTopicName(v.Name) || v.Partitions == 0 || v.Partitions > protocol.MaxPartitions {
			return ErrInvalid
		}
	case Produce:
		if !protocol.ValidTopicName(v.Topic) {
			return ErrInvalid
		}
		if v.Partition >= protocol.MaxPartitions && v.Partition != AutoPartition {
			return ErrPartition
		}
		k, n := uint64(len(v.Key)), uint64(len(v.Value))
		// The shared v1 payload encoder reserves room for a request header.
		size := uint64(protocol.RequestHeaderSize+11+len(v.Topic)) + k + n
		if k > uint64(c.MaxKeySize) || n > uint64(c.MaxValueSize) || k >= math.MaxUint32 || size > min(uint64(math.MaxUint32), uint64(math.MaxInt)) {
			return ErrTooLarge
		}
	case CommitOffset:
		if !protocol.ValidConsumerID(v.Consumer) || !protocol.ValidTopicName(v.Topic) {
			return ErrInvalid
		}
		if v.Partition >= protocol.MaxPartitions {
			return ErrPartition
		}
	default:
		return ErrType
	}
	return nil
}

// MaxEncodedSize includes the largest v1 offset commit (144 bytes).
// Widen both uint32 limits before addition, including on 32-bit hosts.
func (c Codec) MaxEncodedSize() uint64 {
	return max(144, 87+uint64(c.MaxKeySize)+uint64(c.MaxValueSize))
}

// EncodedSize validates before admission or allocation.
func (c Codec) EncodedSize(cmd Command) (int, error) {
	if err := c.Validate(cmd); err != nil {
		return 0, err
	}
	switch v := cmd.(type) {
	case ReadFence:
		return 4, nil
	case CreateTopic:
		return 7 + len(v.Name), nil
	case CommitOffset:
		return 16 + len(v.Consumer) + len(v.Topic), nil
	case Produce:
		return 23 + len(v.Topic) + len(v.Key) + len(v.Value), nil
	default:
		return 0, ErrType
	}
}

// Encode returns an independent canonical byte slice.
func (c Codec) Encode(cmd Command) ([]byte, error) {
	n, err := c.EncodedSize(cmd)
	if err != nil {
		return nil, err
	}
	be := binary.BigEndian
	header := be.AppendUint16(make([]byte, 0, n), Version)
	var payload []byte
	switch v := cmd.(type) {
	case ReadFence:
		return be.AppendUint16(header, readFence), nil
	case CreateTopic:
		header = be.AppendUint16(header, createTopic)
		payload, err = protocol.EncodeCreate(protocol.TopicInfo(v))
	case Produce:
		header = be.AppendUint16(header, produce)
		header = be.AppendUint64(header, uint64(v.TimestampMS))
		b := header[:n]
		err = protocol.PutProduce(b[len(header):], protocol.Produce{Topic: v.Topic, Partition: v.Partition, Key: v.Key, Value: v.Value})
		if err != nil {
			return nil, err
		}
		return b, nil
	case CommitOffset:
		header = be.AppendUint16(header, commitOffset)
		payload, err = protocol.EncodeCommitOffset(protocol.OffsetKey{Consumer: v.Consumer, Topic: v.Topic, Partition: v.Partition}, v.NextOffset)
	}
	if err != nil {
		return nil, err
	}
	return append(header, payload...), nil
}

// Decode consumes exactly one entry. Only key/value slices borrow the input.
// Their capacities are limited to their lengths. Retain the input unchanged
// through application, or clone it before decoding.
func (c Codec) Decode(b []byte) (Command, error) {
	if uint64(len(b)) > c.MaxEncodedSize() {
		return nil, ErrTooLarge
	}
	if len(b) < 4 {
		return nil, ErrInvalid
	}
	be := binary.BigEndian
	if be.Uint16(b) != Version {
		return nil, ErrVersion
	}
	var cmd Command
	switch be.Uint16(b[2:]) {
	case readFence:
		if len(b) != 4 {
			return nil, ErrInvalid
		}
		cmd = ReadFence{}
	case createTopic:
		t, err := protocol.DecodeCreate(b[4:])
		if err != nil {
			return nil, ErrInvalid
		}
		cmd = CreateTopic(t)
	case produce:
		if len(b) < 12 {
			return nil, ErrInvalid
		}
		if uint64(len(b)) > 87+uint64(c.MaxKeySize)+uint64(c.MaxValueSize) {
			return nil, ErrTooLarge
		}
		p, err := protocol.DecodeProduce(b[12:])
		if err != nil {
			return nil, ErrInvalid
		}
		cmd = Produce{p.Topic, p.Partition, int64(be.Uint64(b[4:])), p.Key, p.Value}
	case commitOffset:
		k, n, err := protocol.DecodeCommitOffset(b[4:])
		if err != nil {
			return nil, ErrInvalid
		}
		cmd = CommitOffset{k.Consumer, k.Topic, k.Partition, n}
	default:
		return nil, ErrType
	}
	if err := c.Validate(cmd); err != nil {
		return nil, err
	}
	return cmd, nil
}
