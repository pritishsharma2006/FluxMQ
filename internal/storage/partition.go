package storage

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

var (
	ErrInvalidPartition = errors.New("invalid partition layout")
	ErrPartitionFailed  = errors.New("partition unavailable until closed and reopened")
	ErrOffsetExhausted  = errors.New("no representable next offset")
	ErrOffsetOutOfRange = errors.New("offset past partition end")
	ErrFetchTooSmall    = errors.New("first record exceeds fetch byte limit")
)

type partitionSegment struct {
	base     uint64
	seg      *Segment
	index    sparseIndex
	indexErr error
}

// Partition owns a dedicated directory and its segment handles exclusively.
// Take the partition lock before any segment lock, never the reverse.
type Partition struct {
	mu             sync.Mutex
	dir            string
	codec          Codec
	segmentSize    int64
	indexInterval  int64
	segments       []partitionSegment // ascending bases, only the last is writable
	next           uint64
	recoveredBytes uint64
	failed         error
	recovery       RecoveryReport
}

func segmentName(base uint64) string {
	return fmt.Sprintf("%020d.log", base)
}

// OpenPartition creates a log starting at zero or validates the entire existing
// log. Only the final segment may be empty or have a recoverable short tail.
func OpenPartition(dir string, codec Codec, segmentSize int64) (*Partition, error) {
	return OpenPartitionWithIndexInterval(dir, codec, segmentSize, DefaultIndexInterval)
}

// OpenPartitionWithIndexInterval sets the sampling distance in bytes.
// Changing the interval reconstructs any differing indexes on open.
func OpenPartitionWithIndexInterval(dir string, codec Codec, segmentSize, interval int64) (*Partition, error) {
	return openPartition(dir, codec, segmentSize, interval, openRecoveryFile)
}

func openPartition(dir string, codec Codec, segmentSize, interval int64, openRepair recoveryOpener) (*Partition, error) {
	if interval <= 0 {
		return nil, fmt.Errorf("%w: index interval must be positive", os.ErrInvalid)
	}
	if dir == "" || segmentSize < RecordOverhead {
		return nil, fmt.Errorf("%w: need a directory and segment size >= %d", os.ErrInvalid, RecordOverhead)
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	entries, err = partitionLogs(entries)
	if err != nil {
		return nil, err
	}
	p := &Partition{dir: dir, codec: codec, segmentSize: segmentSize, indexInterval: interval}
	if len(entries) == 0 {
		if err := p.createActive(); err != nil {
			return nil, err
		}
		return p, nil
	}
	// ReadDir sorts by name. Fixed-width decimal names sort by offset too.
	for i, entry := range entries {
		if err := p.loadSegment(entry, i == len(entries)-1, openRepair); err != nil {
			return nil, errors.Join(err, p.Close())
		}
	}
	for i := range p.segments {
		part := &p.segments[i]
		path := filepath.Join(dir, indexName(part.base))
		if err := part.index.reconcile(path); err != nil {
			part.disableIndex(err)
		}
	}
	return p, nil
}

func (p *Partition) loadSegment(entry os.DirEntry, last bool, openRepair recoveryOpener) error {
	name := entry.Name()
	// With no retention, the preceding records determine the only valid name.
	base := p.next
	if want := segmentName(base); name != want || !entry.Type().IsRegular() {
		return fmt.Errorf("%w: expected regular file %q, got %q", ErrInvalidPartition, want, name)
	}
	path := filepath.Join(p.dir, name)
	seg, err := openSegmentFile(path, p.codec, 0)
	if err != nil {
		return err
	}
	// Register the handle immediately so failed startup closes it too.
	p.segments = append(p.segments, partitionSegment{base: base, seg: seg})
	if seg.size > p.segmentSize {
		return fmt.Errorf("%w: %s exceeds %d bytes", ErrInvalidPartition, name, p.segmentSize)
	}
	part := &p.segments[len(p.segments)-1]
	pos, err := seg.scan(func(r Record, pos int64) error {
		if r.Offset != p.next {
			return fmt.Errorf("%w: record offset %d, expected %d", ErrInvalidPartition, r.Offset, p.next)
		}
		if p.next == math.MaxUint64 {
			return ErrOffsetExhausted
		}
		payload := uint64(len(r.Key)) + uint64(len(r.Value))
		if payload > math.MaxUint64-p.recoveredBytes {
			return fmt.Errorf("%w: payload count overflow", ErrInvalidPartition)
		}
		p.recoveredBytes += payload
		part.index.sample(r.Offset, pos, p.indexInterval)
		p.next++
		return nil
	})
	if last && errors.Is(err, ErrIncompleteRecord) {
		err = p.recoverTail(path, part, pos, openRepair)
	}
	if err != nil {
		return fmt.Errorf("verify %s at byte %d: %w", path, pos, err)
	}
	if !last && p.next == base {
		return fmt.Errorf("%w: empty inactive segment %s", ErrInvalidPartition, name)
	}
	return nil
}

func (p *Partition) createActive() error {
	path := filepath.Join(p.dir, segmentName(p.next))
	seg, err := openSegmentFile(path, p.codec, os.O_CREATE|os.O_EXCL)
	if err != nil {
		return err
	}
	part := partitionSegment{base: p.next, seg: seg}
	f, err := os.OpenFile(filepath.Join(p.dir, indexName(p.next)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err == nil {
		err = f.Close()
	}
	if err != nil {
		part.disableIndex(err)
	}
	p.segments = append(p.segments, part)
	return nil
}

func (part *partitionSegment) disableIndex(err error) {
	part.index = nil
	part.indexErr = fmt.Errorf("index for segment %d: %w", part.base, err)
}

// IndexError reports the first degraded segment, or nil if all are indexed.
// Index failures leave the partition usable with sequential reads until reopen.
func (p *Partition) IndexError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.status(); err != nil {
		return err
	}
	for _, part := range p.segments {
		if part.indexErr != nil {
			return part.indexErr
		}
	}
	return nil
}

func (p *Partition) status() error {
	if len(p.segments) == 0 {
		return os.ErrClosed
	}
	return p.failed
}

func (p *Partition) fail(err error) error {
	p.failed = fmt.Errorf("%w: %w", ErrPartitionFailed, err)
	return p.failed
}

// RecoveredBytes is the immutable sum of key and value lengths at open.
func (p *Partition) RecoveredBytes() uint64 { return p.recoveredBytes }

// NextOffset returns the exclusive end of the healthy log.
func (p *Partition) NextOffset() (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.status(); err != nil {
		return 0, err
	}
	return p.next, nil
}

// Append replaces the supplied Offset and preserves TimestampMS. The returned
// offset is valid only on success, after Segment.Append has synchronized.
// An uncertain write may be present on reopen. Do not retry it blindly.
func (p *Partition) Append(r Record) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.status(); err != nil {
		return 0, err
	}
	if p.next == math.MaxUint64 {
		return 0, ErrOffsetExhausted
	}
	n, err := p.codec.encodedSize(uint64(len(r.Key)), uint64(len(r.Value)))
	if err != nil || int64(n) > p.segmentSize {
		return 0, ErrRecordTooLarge
	}
	active := &p.segments[len(p.segments)-1]
	if int64(n) > p.segmentSize-active.seg.Size() {
		if err := p.createActive(); err != nil {
			return 0, p.fail(err)
		}
		active = &p.segments[len(p.segments)-1]
	}
	r.Offset = p.next
	pos, err := active.seg.Append(r)
	if err != nil {
		return 0, p.fail(err)
	}
	p.next++
	// Never turn an already synchronized append into a retryable failure.
	if active.indexErr == nil && active.index.sample(r.Offset, pos, p.indexInterval) {
		path := filepath.Join(p.dir, indexName(active.base))
		if err := active.index.persistLast(path, p.segments); err != nil {
			active.disableIndex(err)
		}
	}
	return r.Offset, nil
}

// Read returns io.EOF at the exclusive end and ErrOffsetOutOfRange beyond it.
func (p *Partition) Read(offset uint64) (Record, error) {
	records, err := p.Fetch(offset, 1, math.MaxInt)
	if err != nil {
		return Record{}, err
	}
	if len(records) == 0 {
		return Record{}, io.EOF
	}
	return records[0], nil
}

// Fetch returns whole records starting at offset. Both limits must be positive.
// maxBytes counts encoded bytes, including headers. At the end the result is
// empty. Beyond the end Fetch returns ErrOffsetOutOfRange. A scan can read
// additional records within a segment to find the requested logical offset.
func (p *Partition) Fetch(offset uint64, maxRecords, maxBytes int) ([]Record, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.status(); err != nil {
		return nil, err
	}
	if maxRecords <= 0 || maxBytes <= 0 {
		return nil, fmt.Errorf("%w: fetch limits must be positive", os.ErrInvalid)
	}
	if offset > p.next {
		return nil, ErrOffsetOutOfRange
	}
	if offset == p.next {
		return nil, nil
	}
	i := sort.Search(len(p.segments), func(i int) bool {
		return p.segments[i].base > offset
	}) - 1
	var records []Record
	for ; i < len(p.segments); i++ {
		part := p.segments[i]
		end := p.next
		if i+1 < len(p.segments) {
			end = p.segments[i+1].base
		}
		start, ok := part.index.floor(offset)
		if !ok {
			start = indexEntry{offset: part.base}
		}
		pos := start.pos
		for expected := start.offset; expected < end; expected++ {
			r, n, err := part.seg.ReadAt(pos)
			if err != nil {
				return nil, p.fail(fmt.Errorf("segment %d byte %d: %w", part.base, pos, err))
			}
			if r.Offset != expected {
				return nil, p.fail(fmt.Errorf("%w: got offset %d, expected %d", ErrInvalidPartition, r.Offset, expected))
			}
			pos += int64(n)
			if expected < offset {
				continue
			}
			if n > maxBytes {
				if len(records) == 0 {
					return nil, ErrFetchTooSmall
				}
				return records, nil
			}
			records = append(records, r)
			maxBytes -= n
			if len(records) == maxRecords || maxBytes < RecordOverhead {
				return records, nil
			}
		}
	}
	return records, nil
}

// Close attempts every close even after a failure. Repeated calls return os.ErrClosed.
func (p *Partition) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.segments) == 0 {
		return os.ErrClosed
	}
	var errs []error
	for _, part := range p.segments {
		if err := part.seg.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	p.segments = nil
	return errors.Join(errs...)
}
