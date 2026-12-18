package client

import (
	"errors"
	"fmt"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// Use errors.Is for categories and errors.As for a *BrokerError. An error
// can match multiple categories, such as ErrUncertain and context.Canceled.
var (
	ErrConfig          = errors.New("fluxmq: invalid configuration")
	ErrInvalidArgument = errors.New("fluxmq: invalid argument")
	ErrConnection      = errors.New("fluxmq: connection failure")
	ErrProtocol        = errors.New("fluxmq: invalid response")
	ErrClosed          = errors.New("fluxmq: client closed")
	// ErrUncertain means a mutation may have committed. Never retry blindly.
	ErrUncertain = errors.New("fluxmq: mutation outcome uncertain")
)

// Status is a protocol v1 result code.
type Status uint16

const (
	StatusOK                     Status = Status(protocol.StatusOK)
	StatusInvalidRequest         Status = Status(protocol.StatusInvalidRequest)
	StatusTopicNotFound          Status = Status(protocol.StatusTopicNotFound)
	StatusInvalidPartition       Status = Status(protocol.StatusInvalidPartition)
	StatusTopicExists            Status = Status(protocol.StatusTopicExists)
	StatusInternalError          Status = Status(protocol.StatusInternalError)
	StatusUnsupportedOperation   Status = Status(protocol.StatusUnsupportedOperation)
	StatusOffsetOutOfRange       Status = Status(protocol.StatusOffsetOutOfRange)
	StatusFetchTooSmall          Status = Status(protocol.StatusFetchTooSmall)
	StatusResourceLimit          Status = Status(protocol.StatusResourceLimit)
	StatusStorageFailure         Status = Status(protocol.StatusStorageFailure)
	StatusNotLeader              Status = Status(protocol.StatusNotLeader)
	StatusDistributedUnavailable Status = Status(protocol.StatusDistributedUnavailable)
	StatusNotReady               Status = Status(protocol.StatusNotReady)
	StatusConsensusUncertain     Status = Status(protocol.StatusConsensusUncertain)
)

// BrokerError reports a validated non-success reply. The connection remains usable.
type BrokerError struct{ Status Status }

func (e *BrokerError) Error() string {
	names := [...]string{"success", "invalid request", "topic not found", "invalid partition", "topic already exists", "internal error", "unsupported operation", "offset out of range", "fetch budget too small", "resource limit", "storage failure", "not leader, connect to the elected leader", "operation unavailable in distributed mode", "broker not ready", "consensus outcome uncertain"}
	if int(e.Status) < len(names) {
		return "fluxmq: " + names[e.Status]
	}
	return fmt.Sprintf("fluxmq: broker status %d", e.Status)
}
