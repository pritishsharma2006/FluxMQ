package storage

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func openTestSegment(t *testing.T, path string) *Segment {
	t.Helper()
	s, err := OpenSegment(path, testCodec)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	})
	return s
}

func TestSegmentLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.log")
	s := openTestSegment(t, path)
	if s.Size() != 0 {
		t.Fatal("new segment is not empty")
	}
	if _, _, err := s.ReadAt(0); !errors.Is(err, io.EOF) {
		t.Fatalf("empty segment: %v", err)
	}
	first := fixture(t, golden[2].hex)
	pos, err := s.Append(golden[2].record)
	if err != nil || pos != 0 || s.Size() != int64(len(first)) {
		t.Fatalf("first append: position %d, size %d, err %v", pos, s.Size(), err)
	}
	r, n, err := s.ReadAt(pos)
	if err != nil || n != len(first) || r.Offset != golden[2].record.Offset || r.TimestampMS != -2 {
		t.Fatalf("first read: %+v, %d bytes, err %v", r, n, err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.Key, golden[2].record.Key) || !bytes.Equal(r.Value, golden[2].record.Value) {
		t.Fatal("read buffers did not survive close")
	}
	r.Value[0] ^= 1
	s = openTestSegment(t, path)
	if s.Size() != int64(len(first)) {
		t.Fatal("incorrect reopened size")
	}
	again, _, err := s.ReadAt(0)
	if err != nil || !bytes.Equal(again.Value, golden[2].record.Value) {
		t.Fatalf("reopened record: %+v, %v", again, err)
	}
	want := first
	for _, tc := range golden {
		pos, err := s.Append(tc.record)
		if err != nil || pos != int64(len(want)) {
			t.Fatalf("append: position %d, want %d, err %v", pos, len(want), err)
		}
		b := fixture(t, tc.hex)
		want = append(want, b...)
		got, n, err := s.ReadAt(pos)
		if err != nil || n != len(b) || got.Offset != tc.record.Offset ||
			(got.Key == nil) != (tc.record.Key == nil) || !bytes.Equal(got.Value, tc.record.Value) {
			t.Fatalf("read at %d: %+v, %d bytes, err %v", pos, got, n, err)
		}
	}
	if s.Size() != int64(len(want)) {
		t.Fatalf("size %d, want %d", s.Size(), len(want))
	}
	for _, pos := range []int64{s.Size(), s.Size() + 1, math.MaxInt64} {
		if _, n, err := s.ReadAt(pos); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("read at %d: %d bytes, %v", pos, n, err)
		}
	}
	if _, _, err := s.ReadAt(-1); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("negative position: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("expected concatenated golden records, got %x, err %v", got, err)
	}
}

func TestSegmentRejectsInvalidFilesWithoutRepair(t *testing.T) {
	valid := fixture(t, golden[0].hex)
	b := fixture(t, golden[2].hex)
	corrupt := bytes.Clone(b)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name  string
		tail  []byte
		codec Codec
		want  error
	}{
		{"partial prefix", b[:3], testCodec, ErrIncompleteRecord},
		{"partial header", b[:20], testCodec, ErrIncompleteRecord},
		{"partial payload", b[:len(b)-1], testCodec, ErrIncompleteRecord},
		{"checksum mismatch", corrupt, testCodec, ErrCorruptRecord},
		{"invalid length", []byte{0, 0, 0, 1}, testCodec, ErrCorruptRecord},
		{"huge length", []byte{255, 255, 255, 255}, testCodec, ErrRecordTooLarge},
		{"key limit", b, Codec{MaxKeySize: 1, MaxValueSize: 4}, ErrRecordTooLarge},
		{"value limit", b, Codec{MaxKeySize: 3, MaxValueSize: 2}, ErrRecordTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "bad.log")
			original := append(bytes.Clone(valid), tc.tail...)
			if err := os.WriteFile(path, original, 0600); err != nil {
				t.Fatal(err)
			}
			s, err := OpenSegment(path, tc.codec)
			if s != nil {
				s.Close()
				t.Fatal("opened damaged file for appends")
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(original, got) {
				t.Fatalf("damaged file changed or unreadable: %v", err)
			}
		})
	}
}

func TestSegmentValidationAndClose(t *testing.T) {
	s := openTestSegment(t, filepath.Join(t.TempDir(), "test.log"))
	if _, err := s.Append(Record{Key: make([]byte, testCodec.MaxKeySize+1)}); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("oversized key: %v", err)
	}
	if pos, err := s.Append(Record{}); pos != 0 || err != nil {
		t.Fatalf("valid append after rejected input: %d, %v", pos, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_, writeErr := s.Append(Record{})
	_, _, readErr := s.ReadAt(0)
	for _, err := range []error{writeErr, readErr, s.Sync(), s.Close()} {
		if !errors.Is(err, os.ErrClosed) {
			t.Fatalf("closed operation: %v", err)
		}
	}
	if s.Size() != RecordOverhead {
		t.Fatal("lost size after close")
	}
}

// Write a real prefix of the record, then simulate the selected failure.
type faultFile struct {
	segmentFile
	writeBytes        int
	writeErr, syncErr error
}

func (f faultFile) Write(b []byte) (int, error) {
	n, err := f.segmentFile.Write(b[:f.writeBytes])
	if err != nil {
		return n, err
	}
	return n, f.writeErr
}

func (f faultFile) Sync() error { return f.syncErr }

func TestSegmentUncertainAppend(t *testing.T) {
	failure := errors.New("injected I/O failure")
	for _, tc := range []struct {
		name                    string
		written                 int
		writeErr, syncErr, want error
	}{
		{"short write", 7, nil, nil, io.ErrShortWrite},
		{"partial write with error", 5, failure, nil, failure},
		{"write error", 0, failure, nil, failure},
		{"full write with error", RecordOverhead, failure, nil, failure},
		{"sync failure", RecordOverhead, nil, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.log")
			s := openTestSegment(t, path)
			if _, err := s.Append(Record{}); err != nil {
				t.Fatal(err)
			}
			s.file = faultFile{s.file, tc.written, tc.writeErr, tc.syncErr}
			pos, err := s.Append(Record{Offset: 1})
			if pos != -1 || !errors.Is(err, ErrSegmentFailed) || !errors.Is(err, tc.want) {
				t.Fatalf("uncertain append: %d, %v", pos, err)
			}
			_, retryErr := s.Append(Record{})
			_, _, readErr := s.ReadAt(0)
			for _, err := range []error{retryErr, readErr, s.Sync()} {
				if !errors.Is(err, ErrSegmentFailed) {
					t.Fatalf("expected failed handle: %v", err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(path)
			if err != nil || len(data) != RecordOverhead+tc.written || int64(len(data)) != s.Size() ||
				!bytes.HasPrefix(data, fixture(t, golden[0].hex)) {
				t.Fatalf("unexpected file after failure: %x, %v", data, err)
			}
		})
	}
}

func TestSegmentConcurrentAccess(t *testing.T) {
	s := openTestSegment(t, filepath.Join(t.TempDir(), "test.log"))
	var wg sync.WaitGroup
	const count = 16
	for i := range count {
		wg.Go(func() {
			pos, err := s.Append(Record{Offset: uint64(i)})
			if err != nil {
				t.Error(err)
				return
			}
			r, n, err := s.ReadAt(pos)
			if err != nil || r.Offset != uint64(i) || n != RecordOverhead || s.Size() < pos+int64(n) {
				t.Errorf("read at %d: %+v, %d bytes, %v", pos, r, n, err)
			}
		})
	}
	wg.Wait()
	if s.Size() != count*RecordOverhead {
		t.Fatalf("unexpected size %d", s.Size())
	}
	start := make(chan struct{})
	for _, op := range []func() error{
		s.Sync, s.Close,
		func() error { _, _, err := s.ReadAt(0); return err },
		func() error { _, err := s.Append(Record{}); return err },
	} {
		wg.Go(func() {
			<-start
			if err := op(); err != nil && !errors.Is(err, os.ErrClosed) {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
}
