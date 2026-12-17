package protocol

import "regexp"

const OffsetResultSize = 9
const MaxCommitSize = 1 + 64 + 1 + 64 + 2 + 8

var consumerID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

type OffsetKey struct {
	Consumer, Topic string
	Partition       uint16
}

func ValidConsumerID(id string) bool { return consumerID.MatchString(id) }

func EncodeGetCommittedOffset(k OffsetKey) ([]byte, error) {
	if !ValidConsumerID(k.Consumer) || !ValidTopicName(k.Topic) || k.Partition >= MaxPartitions {
		return nil, ErrPayload
	}
	b := make([]byte, 4+len(k.Consumer)+len(k.Topic))
	be.PutUint16(putName(putName(b, k.Consumer), k.Topic), k.Partition)
	return b, nil
}

// Partition existence is checked against the topic by the broker.
func DecodeGetCommittedOffset(b []byte) (OffsetKey, error) {
	if len(b) < 6 || len(b) > MaxCommitSize-8 || b[0] > 64 || int(b[0]) >= len(b) {
		return OffsetKey{}, ErrPayload
	}
	end := 1 + int(b[0])
	if !consumerID.Match(b[1:end]) {
		return OffsetKey{}, ErrPayload
	}
	topic, tail, err := readName(b[end:])
	if err != nil || len(tail) != 2 {
		return OffsetKey{}, ErrPayload
	}
	return OffsetKey{string(b[1:end]), topic, be.Uint16(tail)}, nil
}

func EncodeCommitOffset(k OffsetKey, next uint64) ([]byte, error) {
	b, err := EncodeGetCommittedOffset(k)
	if err != nil {
		return nil, err
	}
	return be.AppendUint64(b, next), nil
}

func DecodeCommitOffset(b []byte) (OffsetKey, uint64, error) {
	if len(b) < 8 {
		return OffsetKey{}, 0, ErrPayload
	}
	n := len(b) - 8
	k, err := DecodeGetCommittedOffset(b[:n])
	if err != nil {
		return OffsetKey{}, 0, err
	}
	return k, be.Uint64(b[n:]), nil
}

func PutOffsetResult(b []byte, next uint64, found bool) error {
	if len(b) != OffsetResultSize || (!found && next != 0) {
		return ErrPayload
	}
	b[0] = 0
	if found {
		b[0] = 1
	}
	be.PutUint64(b[1:], next)
	return nil
}

func DecodeOffsetResult(b []byte) (uint64, bool, error) {
	if len(b) != OffsetResultSize || b[0] > 1 {
		return 0, false, ErrPayload
	}
	next := be.Uint64(b[1:])
	if b[0] == 0 && next != 0 {
		return 0, false, ErrPayload
	}
	return next, b[0] == 1, nil
}
