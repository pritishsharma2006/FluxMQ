package storage

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

const (
	baselineSize    = 1024
	baselineSegment = 4 << 20
	fetchRecords    = 256
)

func baselinePartition(t testing.TB) *Partition {
	t.Helper()
	p, err := OpenPartition(t.TempDir(), Codec{MaxKeySize: 64 << 10, MaxValueSize: 1 << 20}, baselineSegment)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	})
	return p
}

func checkPartition(p *Partition, want uint64) error {
	if err := p.IndexError(); err != nil {
		return err
	}
	end, err := p.NextOffset()
	if err != nil {
		return err
	}
	if end != want {
		return fmt.Errorf("partition end %d, want %d", end, want)
	}
	return nil
}

func BenchmarkStorageAppend(b *testing.B) {
	b.Run("value=1024/segment=4MiB/index=4096/sync=each", func(b *testing.B) {
		p := baselinePartition(b)
		r := Record{Value: bytes.Repeat([]byte{0xa5}, baselineSize)}
		b.SetBytes(baselineSize)
		b.ReportAllocs()
		var next uint64
		for b.Loop() {
			off, err := p.Append(r)
			if err != nil || off != next {
				b.Fatalf("append %d: offset %d, error %v", next, off, err)
			}
			next++
		}
		if err := checkPartition(p, uint64(b.N)); err != nil {
			b.Fatal(err)
		}
		last, err := p.Read(next - 1)
		if err != nil || last.Offset != next-1 || !bytes.Equal(last.Value, r.Value) {
			b.Fatal("last append mismatch", err)
		}
	})
}

func seededPartition(t testing.TB) *Partition {
	t.Helper()
	p := baselinePartition(t)
	value := bytes.Repeat([]byte{0xa5}, baselineSize)
	for i := range fetchRecords {
		value[0] = byte(i)
		off, err := p.Append(Record{Value: value})
		if err != nil || off != uint64(i) {
			t.Fatalf("seed %d: offset %d, error %v", i, off, err)
		}
	}
	if err := checkPartition(p, fetchRecords); err != nil {
		t.Fatal(err)
	}
	if len(p.segments) != 1 || len(p.segments[0].index) < 2 {
		t.Fatal("missing sparse index samples")
	}
	return p
}

func fetchOne(p *Partition, offset uint64) error {
	rows, err := p.Fetch(offset, 1, baselineSize+RecordOverhead)
	if err != nil {
		return err
	}
	if len(rows) != 1 || rows[0].Offset != offset || len(rows[0].Value) != baselineSize || rows[0].Value[0] != byte(offset) {
		return fmt.Errorf("incorrect indexed result at offset %d", offset)
	}
	return nil
}

// An odd stride visits every offset once per cycle, including unsampled starts.
func BenchmarkIndexedFetch(b *testing.B) {
	b.Run("value=1024/segment=4MiB/index=4096/records=256/stride=73", func(b *testing.B) {
		p := seededPartition(b)
		b.SetBytes(baselineSize)
		b.ReportAllocs()
		var reads uint64
		for b.Loop() {
			if err := fetchOne(p, reads*73%fetchRecords); err != nil {
				b.Fatal(err)
			}
			reads++
		}
		if reads != uint64(b.N) {
			b.Fatal("incorrect fetch count", reads, b.N)
		}
		if err := checkPartition(p, fetchRecords); err != nil {
			b.Fatal(err)
		}
	})
}

func TestBenchmarkStorage(t *testing.T) {
	p := seededPartition(t)
	for i := range fetchRecords {
		if err := fetchOne(p, uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if fetchOne(p, fetchRecords) == nil || checkPartition(p, fetchRecords+1) == nil {
		t.Fatal("accepted empty fetch or incorrect count")
	}
	fault := errors.New("index unavailable")
	p.segments[0].disableIndex(fault)
	if err := checkPartition(p, fetchRecords); !errors.Is(err, fault) {
		t.Fatal("accepted sequential fallback", err)
	}
}
