package protocol

import (
	"encoding/binary"
	"errors"
	"math"
	"regexp"
)

// Payload layouts are selected by the enclosing frame version and operation.
// See README.md for the byte offsets. Decoded binary fields borrow the frame
// with capacity limited to their length. A nil key alone means absent.
const (
	MaxPartitions            = 64
	AutoPartition     uint16 = math.MaxUint16
	MaxFetchRecords          = 1024
	ProduceResultSize        = 10
	FetchHeaderSize          = 10
	FetchRecordSize          = 24 // fixed overhead before key and value
)

var (
	ErrPayload = errors.New("invalid operation payload")
	topicName  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	deviceName = regexp.MustCompile(`^(con|prn|aux|nul|com[0-9]|lpt[0-9])$`)
	be         = binary.BigEndian
)

// ValidTopicName is shared by wire and persistent metadata validation.
func ValidTopicName(s string) bool { return topicName.MatchString(s) && !deviceName.MatchString(s) }

type TopicInfo struct {
	Name       string
	Partitions uint16
}
type Produce struct {
	Topic      string
	Partition  uint16
	Key, Value []byte
}
type Fetch struct {
	Topic      string
	Partition  uint16
	Offset     uint64
	MaxRecords uint16
	MaxBytes   uint32
}
type Message struct {
	Offset      uint64
	TimestampMS int64
	Key, Value  []byte
}

func readName(b []byte) (string, []byte, error) {
	if len(b) == 0 || b[0] > 64 || int(b[0]) >= len(b) {
		return "", nil, ErrPayload
	}
	end := 1 + int(b[0])
	name := string(b[1:end])
	if !ValidTopicName(name) {
		return "", nil, ErrPayload
	}
	return name, b[end:], nil
}

func putName(b []byte, name string) []byte {
	b[0] = byte(len(name))
	copy(b[1:], name)
	return b[1+len(name):]
}

func validTopic(t TopicInfo) bool {
	return ValidTopicName(t.Name) && t.Partitions > 0 && t.Partitions <= MaxPartitions
}

func EncodeCreate(t TopicInfo) ([]byte, error) {
	if !validTopic(t) {
		return nil, ErrPayload
	}
	b := make([]byte, len(t.Name)+3)
	be.PutUint16(putName(b, t.Name), t.Partitions)
	return b, nil
}

func readTopic(b []byte) (TopicInfo, []byte, error) {
	name, rest, err := readName(b)
	if err != nil || len(rest) < 2 {
		return TopicInfo{}, nil, ErrPayload
	}
	t := TopicInfo{name, be.Uint16(rest)}
	if !validTopic(t) {
		return TopicInfo{}, nil, ErrPayload
	}
	return t, rest[2:], nil
}

func DecodeCreate(b []byte) (TopicInfo, error) {
	t, rest, err := readTopic(b)
	if err != nil || len(rest) != 0 {
		return TopicInfo{}, ErrPayload
	}
	return t, nil
}

// List requests and successful Create responses are empty.
func DecodeEmpty(b []byte) error {
	if len(b) != 0 {
		return ErrPayload
	}
	return nil
}

func ListSize(topics []TopicInfo) (int, error) {
	if len(topics) > math.MaxUint16 {
		return 0, ErrPayload
	}
	n := 2
	for i, t := range topics {
		if !validTopic(t) || i > 0 && topics[i-1].Name >= t.Name {
			return 0, ErrPayload
		}
		n += 3 + len(t.Name)
	}
	return n, nil
}

func PutList(b []byte, topics []TopicInfo) error {
	n, err := ListSize(topics)
	if err != nil || len(b) != n {
		return ErrPayload
	}
	be.PutUint16(b, uint16(len(topics)))
	b = b[2:]
	for _, t := range topics {
		b = putName(b, t.Name)
		be.PutUint16(b, t.Partitions)
		b = b[2:]
	}
	return nil
}

func DecodeList(b []byte) ([]TopicInfo, error) {
	if len(b) < 2 {
		return nil, ErrPayload
	}
	count := int(be.Uint16(b))
	b = b[2:]
	if count > len(b)/4 {
		return nil, ErrPayload
	}
	var topics []TopicInfo
	for i := 0; i < count; i++ {
		t, rest, err := readTopic(b)
		if err != nil || i > 0 && t.Name <= topics[i-1].Name {
			return nil, ErrPayload
		}
		topics = append(topics, t)
		b = rest
	}
	if len(b) != 0 {
		return nil, ErrPayload
	}
	return topics, nil
}

// Lengths are widened before addition and narrowed only after a bounds check.
func readPair(b []byte) (key, value, rest []byte, err error) {
	if len(b) < 8 {
		return nil, nil, nil, ErrPayload
	}
	k, v := uint64(be.Uint32(b)), uint64(be.Uint32(b[4:]))
	b = b[8:]
	absent := k == math.MaxUint32
	if absent {
		k = 0
	}
	if k+v > uint64(len(b)) {
		return nil, nil, nil, ErrPayload
	}
	if !absent {
		key = b[:k:k]
	}
	return key, b[k : k+v : k+v], b[k+v:], nil
}

func putPair(b, key, value []byte) []byte {
	k := uint32(len(key))
	if key == nil {
		k = math.MaxUint32
	}
	be.PutUint32(b, k)
	be.PutUint32(b[4:], uint32(len(value)))
	n := 8 + copy(b[8:], key)
	n += copy(b[n:], value)
	return b[n:]
}

func EncodeProduce(p Produce) ([]byte, error) {
	if !ValidTopicName(p.Topic) {
		return nil, ErrPayload
	}
	if uint64(len(p.Key)) >= math.MaxUint32 || uint64(len(p.Value)) > math.MaxUint32 {
		return nil, ErrFrameTooLarge
	}
	n := uint64(11+len(p.Topic)) + uint64(len(p.Key)) + uint64(len(p.Value))
	if n > min(uint64(math.MaxUint32), uint64(math.MaxInt))-RequestHeaderSize {
		return nil, ErrFrameTooLarge
	}
	b := make([]byte, int(n))
	return b, PutProduce(b, p)
}

// PutProduce writes into the caller's exact-size payload buffer.
func PutProduce(b []byte, p Produce) error {
	if !ValidTopicName(p.Topic) || uint64(len(p.Key)) >= math.MaxUint32 || uint64(len(p.Value)) > math.MaxUint32 || uint64(len(b)) != uint64(11+len(p.Topic))+uint64(len(p.Key))+uint64(len(p.Value)) {
		return ErrPayload
	}
	rest := putName(b, p.Topic)
	be.PutUint16(rest, p.Partition)
	putPair(rest[2:], p.Key, p.Value)
	return nil
}

func DecodeProduce(b []byte) (Produce, error) {
	name, rest, err := readName(b)
	if err != nil || len(rest) < 2 {
		return Produce{}, ErrPayload
	}
	key, value, tail, err := readPair(rest[2:])
	if err != nil || len(tail) != 0 {
		return Produce{}, ErrPayload
	}
	return Produce{name, be.Uint16(rest), key, value}, nil
}

func PutProduceResult(b []byte, partition uint16, offset uint64) error {
	if len(b) != ProduceResultSize || partition >= MaxPartitions || offset == math.MaxUint64 {
		return ErrPayload
	}
	be.PutUint16(b, partition)
	be.PutUint64(b[2:], offset)
	return nil
}

func DecodeProduceResult(b []byte) (uint16, uint64, error) {
	if len(b) != ProduceResultSize || be.Uint16(b) >= MaxPartitions || be.Uint64(b[2:]) == math.MaxUint64 {
		return 0, 0, ErrPayload
	}
	return be.Uint16(b), be.Uint64(b[2:]), nil
}

func (f Fetch) valid() bool {
	return ValidTopicName(f.Topic) && f.MaxRecords > 0 && f.MaxRecords <= MaxFetchRecords && f.MaxBytes > 0
}

func EncodeFetch(f Fetch) ([]byte, error) {
	if !f.valid() {
		return nil, ErrPayload
	}
	b := make([]byte, 17+len(f.Topic))
	rest := putName(b, f.Topic)
	be.PutUint16(rest, f.Partition)
	be.PutUint64(rest[2:], f.Offset)
	be.PutUint16(rest[10:], f.MaxRecords)
	be.PutUint32(rest[12:], f.MaxBytes)
	return b, nil
}

func DecodeFetch(b []byte) (Fetch, error) {
	name, rest, err := readName(b)
	if err != nil || len(rest) != 16 {
		return Fetch{}, ErrPayload
	}
	f := Fetch{name, be.Uint16(rest), be.Uint64(rest[2:]), be.Uint16(rest[10:]), be.Uint32(rest[12:])}
	if !f.valid() {
		return Fetch{}, ErrPayload
	}
	return f, nil
}

func FetchSize(next uint64, records []Message) (int, error) {
	if len(records) > MaxFetchRecords || next < uint64(len(records)) {
		return 0, ErrPayload
	}
	n := uint64(FetchHeaderSize)
	for i, r := range records {
		if r.Offset != next-uint64(len(records)-i) {
			return 0, ErrPayload
		}
		if uint64(len(r.Key)) >= math.MaxUint32 || uint64(len(r.Value)) > math.MaxUint32 {
			return 0, ErrFrameTooLarge
		}
		n += FetchRecordSize + uint64(len(r.Key)) + uint64(len(r.Value))
		if n > min(uint64(math.MaxUint32), uint64(math.MaxInt))-ResponseHeaderSize {
			return 0, ErrFrameTooLarge
		}
	}
	return int(n), nil
}

func PutFetch(b []byte, next uint64, records []Message) error {
	n, err := FetchSize(next, records)
	if err != nil || n != len(b) {
		return ErrPayload
	}
	be.PutUint64(b, next)
	be.PutUint16(b[8:], uint16(len(records)))
	b = b[FetchHeaderSize:]
	for _, r := range records {
		be.PutUint64(b, r.Offset)
		be.PutUint64(b[8:], uint64(r.TimestampMS))
		b = putPair(b[16:], r.Key, r.Value)
	}
	return nil
}

func DecodeFetchResult(b []byte) (uint64, []Message, error) {
	if len(b) < FetchHeaderSize {
		return 0, nil, ErrPayload
	}
	next, count := be.Uint64(b), int(be.Uint16(b[8:]))
	b = b[FetchHeaderSize:]
	if count > MaxFetchRecords || count > len(b)/FetchRecordSize || next < uint64(count) {
		return 0, nil, ErrPayload
	}
	var records []Message
	for i := 0; i < count; i++ {
		if len(b) < FetchRecordSize || be.Uint64(b) != next-uint64(count-i) {
			return 0, nil, ErrPayload
		}
		k, v, tail, err := readPair(b[16:])
		if err != nil {
			return 0, nil, err
		}
		records = append(records, Message{be.Uint64(b), int64(be.Uint64(b[8:])), k, v})
		b = tail
	}
	if len(b) != 0 {
		return 0, nil, ErrPayload
	}
	return next, records, nil
}
