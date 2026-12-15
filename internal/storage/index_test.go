package storage

import (
	"bytes"
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func indexedPartition(t *testing.T, dir string, size, interval int64) *Partition {
	t.Helper()
	p, err := OpenPartitionWithIndexInterval(dir, testCodec, size, interval)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	})
	if err := p.IndexError(); err != nil {
		t.Fatal(err)
	}
	return p
}

func indexBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestIndexFormatAndLookup(t *testing.T) {
	idx := sparseIndex{{9, 0}, {12, 256}, {18, 513}}
	var buf bytes.Buffer
	for _, e := range idx {
		if err := e.writeTo(&buf); err != nil {
			t.Fatal(err)
		}
	}
	want := fixture(t, "0000000000000009 0000000000000000 000000000000000c 0000000000000100 0000000000000012 0000000000000201")
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("encoded %x", buf.Bytes())
	}
	path := filepath.Join(t.TempDir(), "sample.index")
	if err := os.WriteFile(path, want, 0600); err != nil {
		t.Fatal(err)
	}
	if ok, err := idx.matches(path); !ok || err != nil {
		t.Fatalf("golden entries: %v, %v", ok, err)
	}
	if _, ok := (sparseIndex{}).floor(0); ok {
		t.Fatal("empty lookup succeeded")
	}
	for off, i := range map[uint64]int{8: -1, 9: 0, 11: 0, 12: 1, 17: 1, 18: 2, math.MaxUint64: 2} {
		got, ok := idx.floor(off)
		if ok != (i >= 0) || ok && got != idx[i] {
			t.Fatalf("floor(%d) = %v, %v", off, got, ok)
		}
	}
}

func TestIndexSampling(t *testing.T) {
	dir := t.TempDir()
	for _, interval := range []int64{-1, 0} {
		if _, err := OpenPartitionWithIndexInterval(dir, testCodec, 500, interval); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("interval %d: %v", interval, err)
		}
	}
	p := indexedPartition(t, dir, 500, 70)
	path := filepath.Join(dir, indexName(0))
	if len(indexBytes(t, path)) != 0 {
		t.Fatal("nonempty index for empty log")
	}
	// Starts 0, 35, 70, 139, 173. The fourth is one byte too early.
	for _, size := range []int{35, 35, 69, 34, 34} {
		if _, err := p.Append(Record{Value: make([]byte, size-34)}); err != nil {
			t.Fatal(err)
		}
	}
	want := sparseIndex{{0, 0}, {2, 70}, {4, 173}}
	if ok, err := want.matches(path); !ok || err != nil {
		t.Fatalf("samples %v, %v", p.segments[0].index, err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(p.IndexError(), os.ErrClosed) {
		t.Fatal("closed partition returned index status")
	}
	p = indexedPartition(t, dir, 500, math.MaxInt64)
	if _, err := p.Append(Record{}); err != nil || len(indexBytes(t, path)) != 16 {
		t.Fatalf("changed interval: %v", err)
	}
}

type tracedSegmentFile struct {
	segmentFile
	positions []int64
}

func (f *tracedSegmentFile) ReadAt(b []byte, pos int64) (int, error) {
	f.positions = append(f.positions, pos)
	return f.segmentFile.ReadAt(b, pos)
}

func TestIndexLaterScanStart(t *testing.T) {
	p := indexedPartition(t, t.TempDir(), 500, 68)
	for range 6 {
		if _, err := p.Append(Record{}); err != nil {
			t.Fatal(err)
		}
	}
	seg := p.segments[0].seg
	trace := &tracedSegmentFile{segmentFile: seg.file}
	seg.file = trace
	r, err := p.Read(5)
	if err != nil || r.Offset != 5 || !reflect.DeepEqual(trace.positions, []int64{136, 170}) {
		t.Fatalf("read offset %d at %v: %v", r.Offset, trace.positions, err)
	}
}

func TestIndexRebuild(t *testing.T) {
	correct := fixture(t, "0000000000000000 0000000000000000 0000000000000002 0000000000000044")
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"missing", nil},
		{"truncated", correct[:25]},
		{"stale", correct[:16]},
		{"trailing", append(bytes.Clone(correct), 1)},
		{"duplicate", make([]byte, 32)},
		{"wrong position", append(bytes.Clone(correct[:31]), 69)},
		{"wrong offset", fixture(t, "0000000000000000 0000000000000000 0000000000000003 0000000000000044")},
		{"interrupted replacement", correct},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logPath := filepath.Join(dir, segmentName(0))
			path := filepath.Join(dir, indexName(0))
			data := partitionBytes(t, 0, 1, 2, 3)
			if err := os.WriteFile(logPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			if tc.data != nil {
				if err := os.WriteFile(path, tc.data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(path+".tmp", []byte("partial"), 0600); err != nil {
				t.Fatal(err)
			}
			p := indexedPartition(t, dir, 500, 68)
			if !bytes.Equal(indexBytes(t, logPath), data) || !bytes.Equal(indexBytes(t, path), correct) {
				t.Fatal("log changed or index not reconstructed exactly")
			}
			if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("leftover temporary file: %v", err)
			}
			if off, err := p.Append(Record{}); off != 4 || err != nil {
				t.Fatalf("resumed append: %d, %v", off, err)
			}
			want := sparseIndex{{0, 0}, {2, 68}, {4, 136}}
			if ok, err := want.matches(path); !ok || err != nil {
				t.Fatalf("sampling after reopen: %v, %v", ok, err)
			}
		})
	}
}

func TestIndexInvalidLayoutAndBadLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, indexName(0))
	if err := os.WriteFile(path, []byte("orphan"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPartition(dir, testCodec, 100); !errors.Is(err, ErrInvalidPartition) {
		t.Fatalf("orphan: %v", err)
	}
	for i := range 2 {
		b := partitionBytes(t, uint64(i))
		if i == 1 {
			b[5] ^= 1
		}
		if err := os.WriteFile(filepath.Join(dir, segmentName(uint64(i))), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := OpenPartition(dir, testCodec, 100); !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("bad authoritative log: %v", err)
	}
	if string(indexBytes(t, path)) != "orphan" {
		t.Fatal("changed earlier index before validating later segment")
	}
	for _, name := range []string{indexName(0), segmentName(0), segmentName(1)} {
		if err := os.Rename(filepath.Join(dir, name), filepath.Join(dir, name+".closed")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIndexFailureFallback(t *testing.T) {
	dir := t.TempDir()
	p := indexedPartition(t, dir, 200, 34)
	if _, err := p.Append(Record{}); err != nil {
		t.Fatal(err)
	}
	// Removing only the derived file makes the next index append fail.
	if err := os.Remove(filepath.Join(dir, indexName(0))); err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 2; i++ {
		if off, err := p.Append(Record{}); off != i || err != nil {
			t.Fatalf("durable append: %d, %v", off, err)
		}
	}
	if !errors.Is(p.IndexError(), os.ErrNotExist) || len(p.segments[0].index) != 0 {
		t.Fatalf("expected degraded index: %v", p.IndexError())
	}
	if r, err := p.Read(2); err != nil || r.Offset != 2 {
		t.Fatalf("fallback: %+v, %v", r, err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = indexedPartition(t, dir, 200, 34)
	checkNext(t, p, 3)
	if len(p.segments[0].index) != 3 {
		t.Fatal("missing index after reopen")
	}
}

func TestIndexEmptyLogAlias(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, segmentName(0))
	if err := os.WriteFile(logPath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(logPath, filepath.Join(dir, indexName(0))); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	p := indexedPartition(t, dir, 100, 34)
	if off, err := p.Append(Record{}); err != nil || off != 0 {
		t.Fatalf("append: %d, %v", off, err)
	}
	if p.IndexError() == nil || !bytes.Equal(indexBytes(t, logPath), partitionBytes(t, 0)) {
		t.Fatal("index write was not safely disabled")
	}
}

func TestIndexOtherSegmentAlias(t *testing.T) {
	dir := t.TempDir()
	// One 48-byte record matches the size of three 16-byte index entries.
	first, err := testCodec.Encode(Record{Value: make([]byte, 14)})
	if err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, segmentName(0))
	if err := os.WriteFile(logPath, first, 0600); err != nil {
		t.Fatal(err)
	}
	activePath := filepath.Join(dir, segmentName(1))
	if err := os.WriteFile(activePath, partitionBytes(t, 1, 2, 3), 0600); err != nil {
		t.Fatal(err)
	}
	p := indexedPartition(t, dir, 200, 34)
	path := filepath.Join(dir, indexName(1))
	if len(indexBytes(t, path)) != len(first) {
		t.Fatal("fixture must pass the index length check")
	}
	// Replace the verified sidecar before the next sampled append.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(logPath, path); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	if off, err := p.Append(Record{}); err != nil || off != 4 {
		t.Fatalf("durable append: %d, %v", off, err)
	}
	if !bytes.Equal(indexBytes(t, logPath), first) ||
		!bytes.Equal(indexBytes(t, activePath), partitionBytes(t, 1, 2, 3, 4)) {
		t.Fatal("unexpected change to authoritative log bytes")
	}
	if p.IndexError() == nil || len(p.segments[1].index) != 0 {
		t.Fatal("aliased index was not disabled")
	}
	checkNext(t, p, 5)
	if r, err := p.Read(4); err != nil || r.Offset != 4 {
		t.Fatalf("fallback: %+v, %v", r, err)
	}
}

func TestIndexUncertainAppend(t *testing.T) {
	dir := t.TempDir()
	p := indexedPartition(t, dir, 100, 34)
	seg := p.segments[0].seg
	seg.file = faultFile{segmentFile: seg.file, writeBytes: 34, syncErr: errors.New("sync failure")}
	if _, err := p.Append(Record{}); !errors.Is(err, ErrPartitionFailed) {
		t.Fatalf("expected partition failure: %v", err)
	}
	if len(p.segments[0].index) != 0 || len(indexBytes(t, filepath.Join(dir, indexName(0)))) != 0 {
		t.Fatal("published an unconfirmed record")
	}
}

func TestIndexRandomizedFetch(t *testing.T) {
	dir := t.TempDir()
	p := indexedPartition(t, dir, 400, 96)
	rng := rand.New(rand.NewSource(42))
	for range 60 {
		if _, err := p.Append(Record{Value: bytes.Repeat([]byte{42}, rng.Intn(70))}); err != nil {
			t.Fatal(err)
		}
	}
	var sequential []Record
	for _, part := range p.segments {
		if len(part.index) == 0 || part.index[0] != (indexEntry{part.base, 0}) {
			t.Fatalf("missing base entry: %v", part.index)
		}
		for pos := int64(0); pos < part.seg.Size(); {
			r, n, err := part.seg.ReadAt(pos)
			if err != nil {
				t.Fatal(err)
			}
			sequential = append(sequential, r)
			pos += int64(n)
		}
	}
	if len(p.segments) < 3 || len(sequential) != 60 {
		t.Fatal("unexpected fixture")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = indexedPartition(t, dir, 400, 96)
	for _, start := range rng.Perm(len(sequential)) {
		got, err := p.Fetch(uint64(start), 12, 640)
		end, remaining := start, 640
		for end < len(sequential) && end-start < 12 {
			remaining -= RecordOverhead + len(sequential[end].Value)
			if remaining < 0 {
				break
			}
			end++
		}
		if err != nil || !reflect.DeepEqual(got, sequential[start:end]) {
			t.Fatalf("fetch at %d: %d records, %v", start, len(got), err)
		}
	}
}

func TestIndexConcurrent(t *testing.T) {
	p := indexedPartition(t, t.TempDir(), 204, 68)
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			off, err := p.Append(Record{})
			if err != nil {
				t.Error(err)
				return
			}
			got, err := p.Fetch(off, 2, 68)
			if err != nil || len(got) == 0 || got[0].Offset != off {
				t.Errorf("fetch %d: %v, %v", off, got, err)
			}
		})
	}
	wg.Wait()
	checkNext(t, p, 24)
	if err := p.IndexError(); err != nil {
		t.Fatal(err)
	}
}
