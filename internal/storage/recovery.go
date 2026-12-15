package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
)

// RecoveryReport describes the only log change permitted during startup.
// Sizes are in bytes. SegmentBase identifies the affected .log file.
type RecoveryReport struct {
	SegmentBase   uint64
	OriginalSize  int64
	RecoveredSize int64
	BytesRemoved  int64
	Reason        string
}

// Recovery returns an immutable startup result by value. A clean open returns false.
func (p *Partition) Recovery() (RecoveryReport, bool) {
	return p.recovery, p.recovery.BytesRemoved != 0
}

// Windows append-only handles may lack permission to change the end of file.
// Open a separate non-creating handle only for an approved truncation.
type recoveryFile interface {
	Stat() (os.FileInfo, error)
	Truncate(int64) error
	Sync() error
	Close() error
}

type recoveryOpener func(string) (recoveryFile, error)

func openRecoveryFile(path string) (recoveryFile, error) {
	return os.OpenFile(path, os.O_WRONLY, 0)
}

// classifyTail assumes a single interrupted append after a verified prefix.
// A short prefix cannot contain a complete record. A partial header cannot
// corroborate the unprotected length, so leave it for manual inspection.
// For a short payload the independent key/value lengths must agree exactly.
// This cannot detect coordinated corruption of multiple lengths or prove
// that missing bytes were never durable before a filesystem failure.
func (p *Partition) classifyTail(s *Segment, pos int64) (string, error) {
	if p.next == math.MaxUint64 {
		return "", ErrOffsetExhausted
	}
	left, room := s.size-pos, p.segmentSize-pos
	var header [RecordOverhead]byte
	b := header[:min(left, RecordOverhead)]
	if _, err := s.file.ReadAt(b, pos); err != nil {
		return "", err
	}
	if left < prefixSize {
		// Zero-fill unseen low bytes to obtain the smallest possible size.
		size := max(uint64(RecordOverhead), uint64(binary.BigEndian.Uint32(header[:4]))+prefixSize)
		if size > uint64(room) || size > math.MaxInt ||
			size > RecordOverhead+uint64(p.codec.MaxKeySize)+uint64(p.codec.MaxValueSize) {
			return "", fmt.Errorf("%w: impossible partial length prefix", ErrCorruptRecord)
		}
		return "incomplete length prefix", nil
	}
	if left >= 10 && b[9] != 0 {
		return "", fmt.Errorf("%w: reserved attributes set", ErrCorruptRecord)
	}
	if left >= 18 && binary.BigEndian.Uint64(b[10:18]) != p.next {
		return "", fmt.Errorf("%w: tail offset must be %d", ErrInvalidPartition, p.next)
	}
	if left < RecordOverhead {
		return "", fmt.Errorf("%w: ambiguous partial header", ErrIncompleteRecord)
	}
	n, _, err := p.codec.decodeHeader(b)
	if err != nil {
		return "", err
	}
	if int64(n) > room || int64(n) <= left {
		return "", fmt.Errorf("%w: inconsistent tail size", ErrCorruptRecord)
	}
	return "incomplete payload", nil
}

// Only called for the last segment after validating all earlier records.
// A sync failure can leave the shorter file visible. Never publish the
// partition or reconcile indexes on that failed open.
func (p *Partition) recoverTail(path string, part *partitionSegment, pos int64, openRepair recoveryOpener) (err error) {
	s := part.seg
	reason, err := p.classifyTail(s, pos)
	if err != nil {
		return err
	}
	f, err := openRepair(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close recovery handle (original size %d, target %d): %w", s.identity.Size(), pos, closeErr))
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, s.identity) || info.Size() != s.size {
		return fmt.Errorf("%w: active segment changed during recovery", ErrInvalidPartition)
	}
	if err := f.Truncate(pos); err != nil {
		return fmt.Errorf("truncate %d to %d: %w", s.size, pos, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync after truncating %d to %d: %w", s.size, pos, err)
	}
	p.recovery = RecoveryReport{SegmentBase: part.base, OriginalSize: s.size,
		RecoveredSize: pos, BytesRemoved: s.size - pos, Reason: reason}
	s.size = pos
	return nil
}
