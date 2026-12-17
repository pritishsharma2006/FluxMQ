package client

import (
	"context"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// CommitOffset stores the next offset to fetch, allowing intentional replay.
// Check ErrUncertain before deciding whether to retry.
func (c *Client) CommitOffset(ctx context.Context, consumer, topic string, partition uint16, nextOffset uint64) error {
	return c.exchange(ctx, protocol.OpCommitOffset, protocol.ResponseHeaderSize, func() ([]byte, error) {
		return protocol.EncodeCommitOffset(protocol.OffsetKey{Consumer: consumer, Topic: topic, Partition: partition}, nextOffset)
	}, protocol.DecodeEmpty)
}

// GetCommittedOffset returns found=false for an identity with no commit on this partition.
func (c *Client) GetCommittedOffset(ctx context.Context, consumer, topic string, partition uint16) (offset uint64, found bool, err error) {
	err = c.exchange(ctx, protocol.OpGetCommittedOffset, protocol.ResponseHeaderSize+protocol.OffsetResultSize, func() ([]byte, error) {
		if c.cfg.MaxResponseSize < protocol.ResponseHeaderSize+protocol.OffsetResultSize {
			return nil, protocol.ErrPayload
		}
		return protocol.EncodeGetCommittedOffset(protocol.OffsetKey{Consumer: consumer, Topic: topic, Partition: partition})
	}, func(b []byte) error {
		var decodeErr error
		offset, found, decodeErr = protocol.DecodeOffsetResult(b)
		return decodeErr
	})
	return
}
