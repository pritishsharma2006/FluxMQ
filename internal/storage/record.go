// Package storage defines FluxMQ's binary log records.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

// Record format v1 uses big-endian integers. Byte ranges are half-open.
//
//	[0:4]   uint32  bytes after this prefix (30 + K + V)
//	[4:8]   uint32  CRC32C (Castagnoli) over [8:34+K+V)
//	[8:9]   uint8   version (1)
//	[9:10]  uint8   reserved attributes (zero)
//	[10:18] uint64  partition-local offset
//	[18:26] int64   Unix timestamp in milliseconds (two's complement)
//	[26:30] uint32  key length K, or 0xffffffff for no key (K = 0)
//	[30:34] uint32  value length V
//	[34:]   bytes   K key bytes followed by V value bytes, no padding
//
// A present empty key has length zero. Nil and empty values encode identically.
// CRC32C does not cover the length prefix. Decode checks it against K and V
// once the complete header is available.
const (
	RecordOverhead = 34
	prefixSize     = 4
	recordVersion  = 1
	absentKey      = math.MaxUint32
)

var (
	ErrIncompleteRecord   = errors.New("incomplete record")
	ErrCorruptRecord      = errors.New("corrupt record")
	ErrUnsupportedVersion = errors.New("unsupported record version")
	ErrRecordTooLarge     = errors.New("record exceeds size limit")

	castagnoli = crc32.MakeTable(crc32.Castagnoli)
)

type Record struct {
	Offset      uint64
	TimestampMS int64
	Key         []byte
	Value       []byte
}

// Codec limits apply to both encoding and decoding. Zero permits only empty data.
type Codec struct {
	MaxKeySize   uint32
	MaxValueSize uint32
}

// encodedSize checks individual lengths before adding them. The prefix
// excludes itself, but the complete slice must also fit a platform int.
func (c Codec) encodedSize(k, v uint64) (int, error) {
	if k >= absentKey || k > uint64(c.MaxKeySize) || v > uint64(c.MaxValueSize) {
		return 0, ErrRecordTooLarge
	}
	size := RecordOverhead + k + v
	if size-prefixSize > math.MaxUint32 || size > math.MaxInt {
		return 0, ErrRecordTooLarge
	}
	return int(size), nil
}

// Encode returns a newly allocated record independent of the input buffers.
func (c Codec) Encode(r Record) ([]byte, error) {
	size, err := c.encodedSize(uint64(len(r.Key)), uint64(len(r.Value)))
	if err != nil {
		return nil, err
	}
	b := make([]byte, size)
	binary.BigEndian.PutUint32(b[:4], uint32(size-prefixSize))
	b[8] = recordVersion
	binary.BigEndian.PutUint64(b[10:18], r.Offset)
	binary.BigEndian.PutUint64(b[18:26], uint64(r.TimestampMS))
	keyLen := uint32(len(r.Key))
	if r.Key == nil {
		keyLen = absentKey
	}
	binary.BigEndian.PutUint32(b[26:30], keyLen)
	binary.BigEndian.PutUint32(b[30:34], uint32(len(r.Value)))
	copy(b[RecordOverhead:], r.Key)
	copy(b[RecordOverhead+len(r.Key):], r.Value)
	binary.BigEndian.PutUint32(b[4:8], crc32.Checksum(b[8:], castagnoli))
	return b, nil
}

// Decode reads the first record and returns the number of bytes consumed
// (zero on error). Key and Value borrow capacity-limited views of src.
// Copy them before modifying or reusing src, or before mutating either field.
// Recovery must never truncate based on ErrIncompleteRecord alone.
// A damaged prefix can also look like a short write.
func (c Codec) Decode(src []byte) (Record, int, error) {
	n, keyLen, err := c.decodeHeader(src)
	if err != nil {
		return Record{}, 0, err
	}
	if len(src) < n {
		return Record{}, 0, ErrIncompleteRecord
	}
	if crc32.Checksum(src[8:n], castagnoli) != binary.BigEndian.Uint32(src[4:8]) {
		return Record{}, 0, fmt.Errorf("%w: CRC32C mismatch", ErrCorruptRecord)
	}
	r := Record{
		Offset:      binary.BigEndian.Uint64(src[10:18]),
		TimestampMS: int64(binary.BigEndian.Uint64(src[18:26])),
	}
	endKey := RecordOverhead
	if keyLen != absentKey {
		endKey += int(keyLen)
		r.Key = src[RecordOverhead:endKey:endKey]
	}
	r.Value = src[endKey:n:n]
	return r, n, nil
}

// RecordSize validates a complete fixed header before a streaming reader
// allocates the payload. Decode must still verify the full record CRC.
func (c Codec) RecordSize(header []byte) (int, error) {
	n, _, err := c.decodeHeader(header)
	return n, err
}

// decodeHeader checks framing and limits without requiring the payload.
// The returned key length retains the absent-key sentinel.
func (c Codec) decodeHeader(src []byte) (int, uint32, error) {
	if len(src) < prefixSize {
		return 0, 0, ErrIncompleteRecord
	}
	size := uint64(binary.BigEndian.Uint32(src[:4])) + prefixSize
	if size < RecordOverhead {
		return 0, 0, ErrCorruptRecord
	}
	if len(src) >= 9 && src[8] != recordVersion {
		return 0, 0, fmt.Errorf("%w: %d", ErrUnsupportedVersion, src[8])
	}
	if size > math.MaxInt || size > RecordOverhead+uint64(c.MaxKeySize)+uint64(c.MaxValueSize) {
		return 0, 0, ErrRecordTooLarge
	}
	if len(src) < RecordOverhead {
		return 0, 0, ErrIncompleteRecord
	}
	if src[9] != 0 {
		return 0, 0, fmt.Errorf("%w: reserved attributes set", ErrCorruptRecord)
	}
	keyLen := binary.BigEndian.Uint32(src[26:30])
	k := uint64(keyLen)
	if keyLen == absentKey {
		k = 0
	}
	v := uint64(binary.BigEndian.Uint32(src[30:34]))
	if RecordOverhead+k+v != size {
		return 0, 0, fmt.Errorf("%w: inconsistent lengths", ErrCorruptRecord)
	}
	n, err := c.encodedSize(k, v)
	return n, keyLen, err
}
