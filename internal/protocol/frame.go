// Package protocol frames opaque FluxMQ messages. All integers are unsigned
// and big-endian. Byte ranges are half-open. Direction selects the layout.
//
//	[0:4]   uint32 bytes following this prefix (total size minus 4)
//	[4:6]   uint16 protocol version (only 1)
//	[6:8]   uint16 operation
//	[8:16]  uint64 opaque caller-selected correlation ID, echoed in replies
//	[16:]   request payload
//	[16:18] uint16 response status (responses only)
//	[18:]   response payload
//
// All IDs, including zero, are legal. Pairing requests and responses is the
// caller's responsibility. Nil and empty payloads encode identically.
// Minimum total sizes are 16 and 18 bytes. Each maximum is the smaller of
// the configured direction limit, MaxUint32 and the platform's MaxInt.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	Version            uint16 = 1
	RequestHeaderSize         = 16
	ResponseHeaderSize        = 18
	prefixSize                = 4
)

type Operation uint16

const (
	OpProduce            Operation = 1
	OpFetch              Operation = 2
	OpCreateTopic        Operation = 3
	OpListTopics         Operation = 4
	OpCommitOffset       Operation = 5
	OpGetCommittedOffset Operation = 6
)

type Status uint16

const (
	StatusOK                     Status = 0
	StatusInvalidRequest         Status = 1
	StatusTopicNotFound          Status = 2
	StatusInvalidPartition       Status = 3
	StatusTopicExists            Status = 4
	StatusInternalError          Status = 5
	StatusUnsupportedOperation   Status = 6
	StatusOffsetOutOfRange       Status = 7
	StatusFetchTooSmall          Status = 8
	StatusResourceLimit          Status = 9
	StatusStorageFailure         Status = 10
	StatusNotLeader              Status = 11
	StatusDistributedUnavailable Status = 12
	StatusNotReady               Status = 13
	StatusConsensusUncertain     Status = 14
)

// Callers can use errors.Is to distinguish truncation, impossible framing,
// unsupported fields and size limits. Transport errors are propagated separately.
var (
	ErrIncompleteFrame    = errors.New("incomplete frame")
	ErrInvalidLength      = errors.New("frame shorter than fixed header")
	ErrUnsupportedVersion = errors.New("unsupported protocol version")
	ErrInvalidOperation   = errors.New("invalid operation")
	ErrInvalidStatus      = errors.New("invalid response status")
	ErrFrameTooLarge      = errors.New("frame exceeds size limit")
)

type Request struct {
	Version       uint16
	Operation     Operation
	CorrelationID uint64
	Payload       []byte
}

type Response struct {
	Version       uint16
	Operation     Operation
	CorrelationID uint64
	Status        Status
	Payload       []byte
}

// Codec takes config.Config's MaxRequestSize and MaxResponseSize in bytes,
// including the prefix. A zero limit disables the corresponding direction.
type Codec struct {
	MaxRequestSize  int64
	MaxResponseSize int64
}

// size receives a uint32 body length plus four, or a slice length plus a
// small header. Both sums fit uint64 even on platforms with 64-bit ints.
func size(total uint64, header int, limit int64) (int, error) {
	if total < uint64(header) {
		return 0, ErrInvalidLength
	}
	if limit <= 0 || total > uint64(limit) || total > math.MaxUint32 || total > math.MaxInt {
		return 0, ErrFrameTooLarge
	}
	return int(total), nil
}

func validate(version uint16, op Operation, status Status) error {
	if version != Version {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, version)
	}
	if op < OpProduce || op > OpGetCommittedOffset {
		return fmt.Errorf("%w: %d", ErrInvalidOperation, op)
	}
	if status > StatusConsensusUncertain {
		return fmt.Errorf("%w: %d", ErrInvalidStatus, status)
	}
	return nil
}

// EncodeRequest and EncodeResponse return new buffers independent of the input.
func (c Codec) EncodeRequest(r Request) ([]byte, error) {
	return encode(r, StatusOK, RequestHeaderSize, c.MaxRequestSize)
}

// RequestHeader validates an already encoded payload's frame without making
// a second copy. Write the header and r.Payload under one exchange lock.
func (c Codec) RequestHeader(r Request) ([RequestHeaderSize]byte, error) {
	var header [RequestHeaderSize]byte
	n, err := size(uint64(len(r.Payload))+RequestHeaderSize, RequestHeaderSize, c.MaxRequestSize)
	if err != nil {
		return header, err
	}
	if err := validate(r.Version, r.Operation, StatusOK); err != nil {
		return header, err
	}
	putHeader(header[:], n, r, StatusOK)
	return header, nil
}

func (c Codec) EncodeResponse(r Response) ([]byte, error) {
	return encode(Request{r.Version, r.Operation, r.CorrelationID, r.Payload}, r.Status, ResponseHeaderSize, c.MaxResponseSize)
}

func encode(r Request, status Status, header int, limit int64) ([]byte, error) {
	n, err := size(uint64(len(r.Payload))+uint64(header), header, limit)
	if err != nil {
		return nil, err
	}
	if err := validate(r.Version, r.Operation, status); err != nil {
		return nil, err
	}
	b := make([]byte, n)
	putHeader(b[:header], n, r, status)
	copy(b[header:], r.Payload)
	return b, nil
}

func putHeader(b []byte, n int, r Request, status Status) {
	binary.BigEndian.PutUint32(b[:4], uint32(n-prefixSize))
	binary.BigEndian.PutUint16(b[4:6], r.Version)
	binary.BigEndian.PutUint16(b[6:8], uint16(r.Operation))
	binary.BigEndian.PutUint64(b[8:16], r.CorrelationID)
	if len(b) == ResponseHeaderSize {
		binary.BigEndian.PutUint16(b[16:18], uint16(status))
	}
}

// DecodeRequest and DecodeResponse consume exactly one frame (zero bytes on
// error). Payload borrows src with capacity limited to its own length. Copy
// before modifying or reusing src if the payload must outlive those changes.
func (c Codec) DecodeRequest(src []byte) (Request, int, error) {
	r, _, n, err := decode(src, RequestHeaderSize, c.MaxRequestSize)
	return r, n, err
}

func (c Codec) DecodeResponse(src []byte) (Response, int, error) {
	r, status, n, err := decode(src, ResponseHeaderSize, c.MaxResponseSize)
	return Response{r.Version, r.Operation, r.CorrelationID, status, r.Payload}, n, err
}

func declaredSize(src []byte, header int, limit int64) (int, error) {
	if len(src) < prefixSize {
		return 0, ErrIncompleteFrame
	}
	return size(uint64(binary.BigEndian.Uint32(src[:4]))+prefixSize, header, limit)
}

// parseHeader is called only after reading the entire fixed header.
func parseHeader(b []byte, header int) (Request, Status, error) {
	r := Request{Version: binary.BigEndian.Uint16(b[4:6]), Operation: Operation(binary.BigEndian.Uint16(b[6:8])), CorrelationID: binary.BigEndian.Uint64(b[8:16])}
	var status Status
	if header == ResponseHeaderSize {
		status = Status(binary.BigEndian.Uint16(b[16:18]))
	}
	if err := validate(r.Version, r.Operation, status); err != nil {
		return Request{}, 0, err
	}
	return r, status, nil
}

func decode(src []byte, header int, limit int64) (Request, Status, int, error) {
	n, err := declaredSize(src, header, limit)
	if err != nil {
		return Request{}, 0, 0, err
	}
	if len(src) < header {
		return Request{}, 0, 0, ErrIncompleteFrame
	}
	r, status, err := parseHeader(src, header)
	if err != nil {
		return Request{}, 0, 0, err
	}
	if len(src) < n {
		return Request{}, 0, 0, ErrIncompleteFrame
	}
	r.Payload = src[header:n:n]
	return r, status, n, nil
}
