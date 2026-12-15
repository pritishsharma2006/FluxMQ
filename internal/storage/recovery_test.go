package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func recoveryRecord(t *testing.T, offset uint64) []byte {
	t.Helper()
	b, err := testCodec.Encode(Record{Offset: offset, Key: []byte("key"), Value: []byte("value")})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func recoveryWrite(t *testing.T, dir, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func checkRecoveryFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != len(files) {
		t.Fatalf("unexpected directory: %v, %v", entries, err)
	}
	for name, want := range files {
		if got := indexBytes(t, filepath.Join(dir, name)); !bytes.Equal(got, want) {
			t.Fatalf("%s: got %x, want %x", name, got, want)
		}
	}
}

func TestRecoveryAfterRotation(t *testing.T) {
	tail := recoveryRecord(t, 5)
	for _, tc := range []struct {
		name   string
		cut    int
		reason string
	}{
		{"one prefix byte", 1, "incomplete length prefix"},
		{"two prefix bytes", 2, "incomplete length prefix"},
		{"three prefix bytes", 3, "incomplete length prefix"},
		{"header only", 34, "incomplete payload"},
		{"short key", 35, "incomplete payload"},
		{"short value", len(tail) - 1, "incomplete payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := indexedPartition(t, dir, 80, 34)
			for i := range 5 {
				if off, err := p.Append(Record{}); err != nil || off != uint64(i) {
					t.Fatalf("append %d: %d, %v", i, off, err)
				}
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			files := make(map[string][]byte)
			for _, base := range []uint64{0, 2, 4} {
				for _, name := range []string{segmentName(base), indexName(base)} {
					files[name] = indexBytes(t, filepath.Join(dir, name))
				}
			}
			recoveryWrite(t, dir, segmentName(4), append(bytes.Clone(files[segmentName(4)]), tail[:tc.cut]...))
			if err := os.Remove(filepath.Join(dir, indexName(0))); err != nil {
				t.Fatal(err)
			}
			stale := binary.BigEndian.AppendUint64(bytes.Clone(files[indexName(4)]), 5)
			recoveryWrite(t, dir, indexName(4), binary.BigEndian.AppendUint64(stale, 34))
			p = indexedPartition(t, dir, 80, 34)
			want := RecoveryReport{SegmentBase: 4, OriginalSize: 34 + int64(tc.cut), RecoveredSize: 34, BytesRemoved: int64(tc.cut), Reason: tc.reason}
			if got, ok := p.Recovery(); !ok || got != want {
				t.Fatalf("report %+v, %v", got, ok)
			}
			checkNext(t, p, 5)
			checkRecoveryFiles(t, dir, files)
			if off, err := p.Append(Record{}); err != nil || off != 5 {
				t.Fatalf("append: %d, %v", off, err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			p = indexedPartition(t, dir, 80, 34)
			if _, ok := p.Recovery(); ok {
				t.Fatal("repeated recovery")
			}
			checkNext(t, p, 6)
			if rs, err := p.Fetch(0, 6, 204); err != nil || len(rs) != 6 || rs[5].Offset != 5 {
				t.Fatalf("fetch after restart: %v, %v", rs, err)
			}
		})
	}
}

func TestRecoveryEmptyFinal(t *testing.T) {
	for _, n := range []int{0, 35} {
		dir := t.TempDir()
		first := partitionBytes(t, 0)
		recoveryWrite(t, dir, segmentName(0), first)
		recoveryWrite(t, dir, segmentName(1), recoveryRecord(t, 1)[:n])
		p := openTestPartition(t, dir, 64)
		if report, ok := p.Recovery(); ok != (n != 0) || report.BytesRemoved != int64(n) {
			t.Fatalf("recovered %v, %+v", ok, report)
		}
		checkNext(t, p, 1)
		checkFiles(t, dir, map[string]int64{segmentName(0): 34, segmentName(1): 0})
		if !bytes.Equal(indexBytes(t, filepath.Join(dir, segmentName(0))), first) {
			t.Fatal("historical segment changed")
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		p = openTestPartition(t, dir, 64)
		if _, ok := p.Recovery(); ok {
			t.Fatal("clean empty segment triggered recovery")
		}
		if off, err := p.Append(Record{}); off != 1 || err != nil {
			t.Fatalf("append: %d, %v", off, err)
		}
	}
}

func TestRecoveryUncertainCompleteAppend(t *testing.T) {
	dir := t.TempDir()
	p := openTestPartition(t, dir, 100)
	s := p.segments[0].seg
	s.file = faultFile{segmentFile: s.file, writeBytes: RecordOverhead, syncErr: errors.New("uncertain")}
	if _, err := p.Append(Record{}); !errors.Is(err, ErrPartitionFailed) {
		t.Fatalf("expected failed acknowledgment, got %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = openTestPartition(t, dir, 100)
	checkNext(t, p, 1)
	if _, ok := p.Recovery(); ok || !bytes.Equal(indexBytes(t, filepath.Join(dir, segmentName(0))), partitionBytes(t, 0)) {
		t.Fatal("complete unacknowledged record was not preserved")
	}
	if off, err := p.Append(Record{}); off != 1 || err != nil {
		t.Fatalf("append: %d, %v", off, err)
	}
}

type recoveryFault struct {
	recoveryFile
	truncateErr, syncErr error
	closed, synced       bool
}

func (f *recoveryFault) Truncate(n int64) error {
	if f.truncateErr != nil {
		return f.truncateErr
	}
	return f.recoveryFile.Truncate(n)
}

func (f *recoveryFault) Sync() error {
	f.synced = true
	return f.syncErr
}

func (f *recoveryFault) Close() error {
	f.closed = true
	return f.recoveryFile.Close()
}

func TestRecoveryFailure(t *testing.T) {
	for _, operation := range []string{"truncate", "sync"} {
		t.Run(operation, func(t *testing.T) {
			dir := t.TempDir()
			good := partitionBytes(t, 1)
			files := map[string][]byte{
				segmentName(0): partitionBytes(t, 0),
				segmentName(1): append(bytes.Clone(good), recoveryRecord(t, 2)[:35]...),
				indexName(1):   []byte("stale"),
			}
			for name, data := range files {
				recoveryWrite(t, dir, name, data)
			}
			failure := errors.New("injected " + operation)
			fault := &recoveryFault{}
			if operation == "truncate" {
				fault.truncateErr = failure
			} else {
				fault.syncErr = failure
			}
			p, err := openPartition(dir, testCodec, 80, 34, func(path string) (recoveryFile, error) {
				f, err := openRecoveryFile(path)
				fault.recoveryFile = f
				return fault, err
			})
			if p != nil || !errors.Is(err, failure) || !fault.closed || fault.synced != (operation == "sync") {
				t.Fatalf("open: %v, %v, fault %+v", p, err, fault)
			}
			if operation == "sync" {
				// The truncation was already applied before Sync failed.
				files[segmentName(1)] = good
			}
			checkRecoveryFiles(t, dir, files)
			for name := range files {
				path := filepath.Join(dir, name)
				if err := os.Rename(path, path+".closed"); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestRecoveryReject(t *testing.T) {
	first := partitionBytes(t, 0)
	full := recoveryRecord(t, 1)
	change := func(b []byte, i int) []byte {
		b = bytes.Clone(b)
		b[i]++
		return b
	}
	for _, tc := range []struct {
		name            string
		history, active []byte
		base            uint64
		want            error
	}{
		{"impossible prefix", first, []byte{1}, 1, ErrCorruptRecord},
		{"prefix only", first, full[:4], 1, ErrIncompleteRecord},
		{"short header", first, full[:33], 1, ErrIncompleteRecord},
		{"inflated prefix", first, change(full, 3), 1, ErrCorruptRecord},
		{"undersized length", first, make([]byte, 34), 1, ErrCorruptRecord},
		{"oversized length", first, change(full, 0), 1, ErrRecordTooLarge},
		{"checksum", first, change(full, 4), 1, ErrCorruptRecord},
		{"version", first, change(full, 8), 1, ErrUnsupportedVersion},
		{"attributes", first, change(full, 9), 1, ErrCorruptRecord},
		{"short invalid attributes", first, change(full[:15], 9), 1, ErrCorruptRecord},
		{"short wrong offset", first, recoveryRecord(t, 2)[:35], 1, ErrInvalidPartition},
		{"wrong offset", first, recoveryRecord(t, 2), 1, ErrInvalidPartition},
		{"corrupt history", change(first, 4), full[:35], 1, ErrCorruptRecord},
		{"short history", recoveryRecord(t, 0)[:35], full[:35], 1, ErrIncompleteRecord},
		{"missing middle", first, recoveryRecord(t, 2)[:35], 2, ErrInvalidPartition},
		{"no space for prefix", first, append(bytes.Clone(full), 0), 1, ErrCorruptRecord},
		{"payload crosses segment limit", first, append(partitionBytes(t, 1), recoveryRecord(t, 2)[:34]...), 1, ErrCorruptRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string][]byte{segmentName(0): tc.history, segmentName(tc.base): tc.active,
				indexName(0): []byte("stale"), indexName(tc.base) + ".tmp": []byte("pending")}
			for name, data := range files {
				recoveryWrite(t, dir, name, data)
			}
			if p, err := OpenPartition(dir, testCodec, 68); p != nil || !errors.Is(err, tc.want) {
				t.Fatalf("open: %v, %v, want %v", p, err, tc.want)
			}
			checkRecoveryFiles(t, dir, files)
		})
	}
}
