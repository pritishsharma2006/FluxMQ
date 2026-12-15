package storage

import (
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func openTestPartition(t *testing.T, dir string, size int64) *Partition {
	t.Helper()
	p, err := OpenPartition(dir, testCodec, size)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			t.Error(err)
		}
	})
	return p
}

func checkNext(t *testing.T, p *Partition, want uint64) {
	t.Helper()
	if got, err := p.NextOffset(); err != nil || got != want {
		t.Fatalf("next offset %d, %v; want %d", got, err, want)
	}
}

func checkFiles(t *testing.T, dir string, want map[string]int64) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]int64)
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		got[entry.Name()] = info.Size()
	}
	// These fixtures are smaller than the default sampling interval.
	expected := make(map[string]int64)
	for name, size := range want {
		expected[name] = size
		index := strings.TrimSuffix(name, ".log") + ".index"
		expected[index] = 0
		if size >= RecordOverhead {
			expected[index] = 16
		}
	}
	if !reflect.DeepEqual(got, expected) {
		t.Fatalf("files %v, want %v", got, expected)
	}
}

func TestPartitionEmptyAndClosed(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "partition")
	if _, err := OpenPartition(dir, testCodec, RecordOverhead-1); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("segment too small: %v", err)
	}
	p := openTestPartition(t, dir, RecordOverhead)
	checkNext(t, p, 0)
	checkFiles(t, dir, map[string]int64{"00000000000000000000.log": 0})
	if records, err := p.Fetch(0, 1, 100); err != nil || len(records) != 0 {
		t.Fatalf("empty fetch: %v, %v", records, err)
	}
	if _, err := p.Read(0); !errors.Is(err, io.EOF) {
		t.Fatalf("empty read: %v", err)
	}
	if _, err := p.Read(1); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("past end: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	_, appendErr := p.Append(Record{})
	_, readErr := p.Read(0)
	_, fetchErr := p.Fetch(0, 1, 100)
	_, nextErr := p.NextOffset()
	for _, err := range []error{appendErr, readErr, fetchErr, nextErr, p.Close()} {
		if !errors.Is(err, os.ErrClosed) {
			t.Fatalf("closed operation: %v", err)
		}
	}
	p = openTestPartition(t, dir, RecordOverhead)
	checkNext(t, p, 0)
}

func TestPartitionRotationAndReopen(t *testing.T) {
	dir := t.TempDir()
	const limit = 73
	p := openTestPartition(t, dir, limit)
	// Encoded sizes 36+37 (exact fit), 39+34, 38, 36 (one byte over).
	var want []Record
	for i, size := range []int{36, 37, 39, 34, 38, 36} {
		r := Record{Offset: 999, TimestampMS: -int64(i), Value: bytes.Repeat([]byte{byte(i)}, size-34)}
		if size == 37 {
			r.Key, r.Value = []byte{0, 255}, []byte{7}
		}
		off, err := p.Append(r)
		if err != nil || off != uint64(i) {
			t.Fatalf("append %d: %d, %v", i, off, err)
		}
		r.Offset = off
		want = append(want, r)
		checkNext(t, p, off+1)
	}
	files := map[string]int64{
		"00000000000000000000.log": 73,
		"00000000000000000002.log": 73,
		"00000000000000000004.log": 38,
		"00000000000000000005.log": 36,
	}
	checkFiles(t, dir, files)
	for _, r := range []Record{{Value: make([]byte, 40)}, {Key: make([]byte, testCodec.MaxKeySize+1)}} {
		if _, err := p.Append(r); !errors.Is(err, ErrRecordTooLarge) {
			t.Fatalf("oversize rejection: %v", err)
		}
	}
	checkFiles(t, dir, files)
	for pass := range 2 {
		checkNext(t, p, 6)
		for i, expected := range want {
			if got, err := p.Read(uint64(i)); err != nil || !reflect.DeepEqual(got, expected) {
				t.Fatalf("pass %d offset %d: %+v, %v; want %+v", pass, i, got, err, expected)
			}
		}
		for _, tc := range []struct{ start, count, budget, end int }{
			{0, math.MaxInt, math.MaxInt, 6},
			{1, 10, 37 + 39 + 34 + 38, 5},
			{1, 10, 37 + 39 - 1, 2},
			{2, 2, 1000, 4},
			{3, 10, 34, 4},
			{5, 10, 1000, 6},
		} {
			got, err := p.Fetch(uint64(tc.start), tc.count, tc.budget)
			if err != nil || !reflect.DeepEqual(got, want[tc.start:tc.end]) {
				t.Fatalf("fetch %+v: %+v, %v", tc, got, err)
			}
		}
		if pass == 0 {
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			p = openTestPartition(t, dir, limit)
		}
	}
	if got, err := p.Fetch(6, 2, 100); err != nil || len(got) != 0 {
		t.Fatalf("end fetch: %v, %v", got, err)
	}
	if _, err := p.Fetch(math.MaxUint64, 1, 100); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("past end: %v", err)
	}
	if _, err := p.Fetch(1, 1, 36); !errors.Is(err, ErrFetchTooSmall) {
		t.Fatalf("first record too big: %v", err)
	}
	for _, pair := range [][2]int{{0, 40}, {1, 0}, {-1, 100}, {1, -1}} {
		if _, err := p.Fetch(0, pair[0], pair[1]); !errors.Is(err, os.ErrInvalid) {
			t.Fatalf("invalid limits %v: %v", pair, err)
		}
	}
	if off, err := p.Append(Record{}); err != nil || off != 6 {
		t.Fatalf("after reopen: %d, %v", off, err)
	}
	files["00000000000000000005.log"] += RecordOverhead
	checkFiles(t, dir, files)
}

func partitionBytes(t *testing.T, offsets ...uint64) []byte {
	t.Helper()
	var data []byte
	for _, off := range offsets {
		b, err := testCodec.Encode(Record{Offset: off})
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, b...)
	}
	return data
}

func TestPartitionInvalidLayouts(t *testing.T) {
	zero, one, two := segmentName(0), segmentName(1), segmentName(2)
	a, b := partitionBytes(t, 0), partitionBytes(t, 1)
	bad := bytes.Clone(b)
	bad[10] ^= 1
	type files map[string][]byte
	for _, tc := range []struct {
		name string
		data files
		want error
	}{
		{"noncanonical", files{"0.log": a}, ErrInvalidPartition},
		{"overflow name", files{"18446744073709551616.log": a}, ErrInvalidPartition},
		{"unknown file", files{zero: a, "notes": b}, ErrInvalidPartition},
		{"missing first", files{one: b}, ErrInvalidPartition},
		{"missing segment", files{zero: a, two: partitionBytes(t, 2)}, ErrInvalidPartition},
		{"empty inactive", files{zero: nil, one: b}, ErrInvalidPartition},
		{"overlap", files{zero: partitionBytes(t, 0, 1), one: b}, ErrInvalidPartition},
		{"base mismatch", files{zero: a, one: a}, ErrInvalidPartition},
		{"duplicate offset", files{zero: partitionBytes(t, 0, 0)}, ErrInvalidPartition},
		{"gap within segment", files{zero: partitionBytes(t, 0, 2)}, ErrInvalidPartition},
		{"oversized file", files{zero: partitionBytes(t, 0, 1, 2)}, ErrInvalidPartition},
		{"truncated", files{zero: a, one: b[:30]}, ErrIncompleteRecord},
		{"bad checksum", files{zero: a, one: bad}, ErrCorruptRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, data := range tc.data {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			p, err := OpenPartition(dir, testCodec, 68)
			if p != nil || !errors.Is(err, tc.want) {
				t.Fatalf("open returned %v, %v; want %v", p, err, tc.want)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != len(tc.data) {
				t.Fatalf("directory changed: %v, %v", entries, err)
			}
			for name, data := range tc.data {
				path := filepath.Join(dir, name)
				got, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("%s changed: %x, %v", name, got, err)
				}
				// On Windows an outstanding Go file handle prevents this rename.
				if err := os.Rename(path, path+".checked"); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestPartitionEmptyActive(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, segmentName(0)), partitionBytes(t, 0), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, segmentName(1)), nil, 0600); err != nil {
		t.Fatal(err)
	}
	p := openTestPartition(t, dir, 34)
	checkNext(t, p, 1)
	if records, err := p.Fetch(0, 2, 100); err != nil || len(records) != 1 {
		t.Fatalf("empty tail: %v, %v", records, err)
	}
	if off, err := p.Append(Record{}); err != nil || off != 1 {
		t.Fatalf("reuse empty active: %d, %v", off, err)
	}
	checkFiles(t, dir, map[string]int64{segmentName(0): 34, segmentName(1): 34})
}

func TestPartitionConcurrentAccess(t *testing.T) {
	dir := t.TempDir()
	const count = 24
	p := openTestPartition(t, dir, 68)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var offsets [count]uint64
	for i := range count {
		wg.Go(func() {
			<-start
			off, err := p.Append(Record{Offset: 777, TimestampMS: int64(i)})
			if err != nil {
				t.Error(err)
				return
			}
			offsets[i] = off
			if r, err := p.Read(off); err != nil || r.Offset != off || r.TimestampMS != int64(i) {
				t.Errorf("read %d: %+v, %v", off, r, err)
			}
		})
	}
	for range 3 {
		wg.Go(func() {
			<-start
			previous := 0
			for range 6 {
				records, err := p.Fetch(0, count, count*34)
				if err != nil || len(records) < previous {
					t.Errorf("prefix shrank or failed: %d, %v", len(records), err)
					return
				}
				for j, r := range records {
					if r.Offset != uint64(j) {
						t.Errorf("offset %d at index %d", r.Offset, j)
					}
				}
				previous = len(records)
			}
		})
	}
	close(start)
	wg.Wait()
	checkNext(t, p, count)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = openTestPartition(t, dir, 68)
	checkNext(t, p, count)
	records, err := p.Fetch(0, count, count*34)
	if err != nil || len(records) != count {
		t.Fatalf("reopened prefix: %d, %v", len(records), err)
	}
	var seen [count]bool
	for i, off := range offsets {
		if off >= count || seen[off] || records[off].TimestampMS != int64(i) {
			t.Fatalf("invalid assignment for writer %d: %v", i, offsets)
		}
		seen[off] = true
	}
}

func TestPartitionConcurrentClose(t *testing.T) {
	dir := t.TempDir()
	p := openTestPartition(t, dir, RecordOverhead)
	if _, err := p.Append(Record{}); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var appendErr, closeErr error
	wg.Go(func() {
		<-start
		_, appendErr = p.Append(Record{TimestampMS: 42}) // requires rotation
	})
	wg.Go(func() {
		<-start
		records, err := p.Fetch(0, 2, 2*RecordOverhead)
		if errors.Is(err, os.ErrClosed) {
			return
		}
		if err != nil || len(records) < 1 || len(records) > 2 || records[0].Offset != 0 {
			t.Errorf("concurrent fetch: %v, %v", records, err)
		}
	})
	wg.Go(func() {
		<-start
		closeErr = p.Close()
	})
	close(start)
	wg.Wait()
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	reopened := openTestPartition(t, dir, RecordOverhead)
	switch {
	case appendErr == nil:
		checkNext(t, reopened, 2)
		if r, err := reopened.Read(1); err != nil || r.TimestampMS != 42 {
			t.Fatalf("lost successful append: %+v, %v", r, err)
		}
	case errors.Is(appendErr, os.ErrClosed):
		checkNext(t, reopened, 1)
		checkFiles(t, dir, map[string]int64{segmentName(0): RecordOverhead})
	default:
		t.Fatal(appendErr)
	}
}

func TestPartitionUncertainAppend(t *testing.T) {
	failure := errors.New("injected failure")
	for _, tc := range []struct {
		name              string
		written           int
		writeErr, syncErr error
	}{
		{"partial write", 8, failure, nil},
		{"sync failure", 34, nil, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := openTestPartition(t, dir, 68)
			if _, err := p.Append(Record{}); err != nil {
				t.Fatal(err)
			}
			seg := p.segments[0].seg
			seg.file = faultFile{seg.file, tc.written, tc.writeErr, tc.syncErr}
			_, err := p.Append(Record{})
			if !errors.Is(err, ErrPartitionFailed) || !errors.Is(err, ErrSegmentFailed) || !errors.Is(err, failure) {
				t.Fatalf("uncertain result: %v", err)
			}
			if p.next != 1 {
				t.Fatalf("advanced after failure: %d", p.next)
			}
			_, nextErr := p.NextOffset()
			_, readErr := p.Read(0)
			_, retryErr := p.Append(Record{})
			for _, err := range []error{nextErr, readErr, retryErr} {
				if !errors.Is(err, ErrPartitionFailed) {
					t.Fatalf("failed handle: %v", err)
				}
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			checkFiles(t, dir, map[string]int64{segmentName(0): int64(34 + tc.written)})
			if tc.written < RecordOverhead {
				if _, err := OpenPartition(dir, testCodec, 68); !errors.Is(err, ErrIncompleteRecord) {
					t.Fatalf("incomplete tail: %v", err)
				}
				return
			}
			// A complete unconfirmed record is present. Do not reuse offset 1.
			p = openTestPartition(t, dir, 68)
			checkNext(t, p, 2)
			if off, err := p.Append(Record{}); err != nil || off != 2 {
				t.Fatalf("after uncertain sync: %d, %v", off, err)
			}
		})
	}
}

func TestPartitionRotationCollision(t *testing.T) {
	dir := t.TempDir()
	p := openTestPartition(t, dir, 34)
	if _, err := p.Append(Record{}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, segmentName(1))
	if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Append(Record{}); !errors.Is(err, os.ErrExist) || !errors.Is(err, ErrPartitionFailed) {
		t.Fatalf("collision: %v", err)
	}
	if len(p.segments) != 1 || p.next != 1 {
		t.Fatal("failed rotation published metadata")
	}
	if _, err := p.Append(Record{}); !errors.Is(err, ErrPartitionFailed) {
		t.Fatalf("retry: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "existing" {
		t.Fatalf("rotation changed existing file: %q, %v", got, err)
	}
}

func TestPartitionOffsetExhaustion(t *testing.T) {
	p := openTestPartition(t, t.TempDir(), 34)
	// Reach the counter boundary without constructing 2^64 records.
	p.next = math.MaxUint64 - 1
	if off, err := p.Append(Record{}); err != nil || off != math.MaxUint64-1 {
		t.Fatalf("last assignable offset: %d, %v", off, err)
	}
	if _, err := p.Append(Record{}); !errors.Is(err, ErrOffsetExhausted) {
		t.Fatalf("overflow: %v", err)
	}
	checkNext(t, p, math.MaxUint64)
	if len(p.segments) != 1 {
		t.Fatal("rotated after exhaustion")
	}
}
