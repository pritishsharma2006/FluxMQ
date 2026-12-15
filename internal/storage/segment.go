package storage

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
)

// ErrSegmentFailed marks an uncertain write or sync. Close the handle and
// inspect the file before retrying: a complete record may already be present.
var ErrSegmentFailed = errors.New("segment write or sync outcome uncertain")

type segmentFile interface {
	io.ReaderAt
	io.Writer
	Sync() error
	Close() error
}

// Segment serializes operations on one append-only file. The caller must
// ensure exclusive ownership of the file across handles and processes.
type Segment struct {
	mu       sync.Mutex
	file     segmentFile
	identity os.FileInfo // From the open handle. Its size may become stale.
	codec    Codec
	size     int64
	failed   error
}

// OpenSegment creates a new file or verifies every record in an existing
// file before permitting appends. It never truncates or repairs a file.
func OpenSegment(path string, codec Codec) (*Segment, error) {
	s, err := openSegmentFile(path, codec, os.O_CREATE)
	if err != nil {
		return nil, err
	}
	if pos, err := s.scan(nil); err != nil {
		return nil, errors.Join(fmt.Errorf("verify %s at byte %d: %w", path, pos, err), s.Close())
	}
	return s, nil
}

// Partitions open existing files without creation or create exclusively.
func openSegmentFile(path string, codec Codec, createFlags int) (*Segment, error) {
	f, err := os.OpenFile(path, createFlags|os.O_RDWR|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, errors.Join(fmt.Errorf("%s is not a regular file", path), f.Close())
	}
	return &Segment{file: f, identity: info, codec: codec, size: info.Size()}, nil
}

// scan runs before publication. It returns the end of the verified prefix,
// including only records that passed both decoding and the visitor.
func (s *Segment) scan(visit func(Record, int64) error) (int64, error) {
	for pos := int64(0); pos < s.size; {
		r, n, err := s.readAt(pos)
		if err == nil && visit != nil {
			err = visit(r, pos)
		}
		if err != nil {
			return pos, err
		}
		pos += int64(n)
	}
	return s.size, nil
}

// Size returns the last known physical byte count, including any bytes
// written by a failed append. It remains available after Close.
func (s *Segment) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

func (s *Segment) status() error {
	if s.file == nil {
		return os.ErrClosed
	}
	return s.failed
}

// Append returns the record's starting byte position only after a full write
// and successful os.File.Sync. It preserves the caller's logical Offset.
// File sync does not guarantee persistence of a new directory entry or
// protection against hardware failure. On error the position is -1.
func (s *Segment) Append(r Record) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.status(); err != nil {
		return -1, err
	}
	b, err := s.codec.Encode(r)
	if err != nil {
		return -1, err
	}
	pos := s.size
	if int64(len(b)) > math.MaxInt64-pos {
		return -1, ErrRecordTooLarge
	}
	n, err := s.file.Write(b)
	s.size += int64(n)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err != nil {
		s.failed = fmt.Errorf("%w: write at byte %d: %w", ErrSegmentFailed, pos, err)
		return -1, s.failed
	}
	if err := s.syncLocked(); err != nil {
		return -1, err
	}
	return pos, nil
}

// ReadAt reads one record at a physical record boundary and returns its
// encoded byte count. At or past the end it returns io.EOF. Key and Value
// share a fresh caller-owned buffer, valid across later reads and Close.
func (s *Segment) ReadAt(pos int64) (Record, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.status(); err != nil {
		return Record{}, 0, err
	}
	if pos < 0 {
		return Record{}, 0, os.ErrInvalid
	}
	if pos >= s.size {
		return Record{}, 0, io.EOF
	}
	return s.readAt(pos)
}

// readAt requires 0 <= pos < size and exclusive access to the segment.
func (s *Segment) readAt(pos int64) (Record, int, error) {
	var header [RecordOverhead]byte
	got, err := s.file.ReadAt(header[:], pos)
	if err != nil && err != io.EOF {
		return Record{}, 0, err
	}
	n, _, err := s.codec.decodeHeader(header[:got])
	if err != nil {
		return Record{}, 0, err
	}
	if int64(n) > s.size-pos {
		return Record{}, 0, ErrIncompleteRecord
	}
	b := make([]byte, n)
	copy(b, header[:])
	if n > RecordOverhead {
		if _, err := s.file.ReadAt(b[RecordOverhead:], pos+RecordOverhead); err != nil {
			if err == io.EOF {
				err = ErrIncompleteRecord
			}
			return Record{}, 0, err
		}
	}
	return s.codec.Decode(b)
}

// Sync explicitly synchronizes file contents. Any write or sync failure
// disables all further I/O through this handle except Close.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.status(); err != nil {
		return err
	}
	return s.syncLocked()
}

func (s *Segment) syncLocked() error {
	if err := s.file.Sync(); err != nil {
		s.failed = fmt.Errorf("%w: sync: %w", ErrSegmentFailed, err)
	}
	return s.failed
}

// Close waits for any active operation. Subsequent I/O and repeated Close
// calls return os.ErrClosed.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return os.ErrClosed
	}
	err := s.file.Close()
	s.file = nil
	return err
}
