package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
)

const DefaultIndexInterval int64 = 4 << 10

// Each .index is a headerless sequence of 16-byte big-endian pairs:
// [0:8] uint64 logical offset, [8:16] nonnegative int64 byte position.
// Empty segments have empty indexes. The log determines every valid pair.
type indexEntry struct {
	offset uint64
	pos    int64
}

func (e indexEntry) writeTo(w io.Writer) error {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], e.offset)
	binary.BigEndian.PutUint64(b[8:], uint64(e.pos))
	n, err := w.Write(b[:])
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}

type sparseIndex []indexEntry

// Entries come only from contiguous log records in increasing byte order.
// Sample the first start at least interval bytes from the last sampled start.
// Subtraction avoids overflowing when interval is near MaxInt64.
func (idx *sparseIndex) sample(offset uint64, pos, interval int64) bool {
	if n := len(*idx); n > 0 && pos-(*idx)[n-1].pos < interval {
		return false
	}
	*idx = append(*idx, indexEntry{offset, pos})
	return true
}

func (idx sparseIndex) floor(offset uint64) (indexEntry, bool) {
	i := sort.Search(len(idx), func(i int) bool { return idx[i].offset > offset })
	if i == 0 {
		return indexEntry{}, false
	}
	return idx[i-1], true
}

func indexName(base uint64) string {
	return fmt.Sprintf("%020d.index", base)
}

// Filter only regular sidecars with an exact matching log. An orphan may
// indicate a missing authoritative file, so never silently discard it.
func partitionLogs(entries []os.DirEntry) ([]os.DirEntry, error) {
	logs := make([]os.DirEntry, 0, len(entries))
	names := make(map[string]bool)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			names[e.Name()] = true
			logs = append(logs, e)
		}
	}
	for _, e := range entries {
		name := e.Name()
		if names[name] {
			continue
		}
		base, ok := strings.CutSuffix(strings.TrimSuffix(name, ".tmp"), ".index")
		if !ok || !e.Type().IsRegular() || !names[base+".log"] {
			return nil, fmt.Errorf("%w: unexpected or orphaned entry %q", ErrInvalidPartition, name)
		}
	}
	return logs, nil
}

// matches compares every entry with a sample from the verified log scan.
// Never allocate from the sidecar size or trust a disk position for seeking.
func (idx sparseIndex) matches(path string) (bool, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	r := bufio.NewReader(f)
	for _, want := range idx {
		var b [16]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return false, f.Close()
			}
			return false, errors.Join(err, f.Close())
		}
		if binary.BigEndian.Uint64(b[:8]) != want.offset || binary.BigEndian.Uint64(b[8:]) != uint64(want.pos) {
			return false, f.Close()
		}
	}
	_, err = r.ReadByte()
	if err == io.EOF {
		return true, f.Close()
	}
	return false, errors.Join(err, f.Close())
}

// reconcile runs only after the entire partition passes validation. Discard
// an interrupted replacement, then sync and close a new one before rename.
func (idx sparseIndex) reconcile(path string) error {
	tmp := path + ".tmp"
	if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if ok, err := idx.matches(path); err != nil || ok {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, entry := range idx {
		if err := entry.writeTo(w); err != nil {
			return errors.Join(err, f.Close())
		}
	}
	if err := w.Flush(); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// No index handle survives this call. A lost or partial index write is
// detectable on reopen, so only the authoritative log requires per-write Sync.
func (idx sparseIndex) persistLast(path string, segments []partitionSegment) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return errors.Join(err, f.Close())
	}
	// Compare the handle we will write through with every open log, even
	// when a hard link happens to have the expected index length.
	for _, part := range segments {
		if os.SameFile(info, part.seg.identity) {
			return errors.Join(fmt.Errorf("index aliases segment %d", part.base), f.Close())
		}
	}
	last := len(idx) - 1
	if info.Size()%16 != 0 || info.Size()/16 != int64(last) {
		return errors.Join(fmt.Errorf("unexpected index length %d", info.Size()), f.Close())
	}
	return errors.Join(idx[last].writeTo(f), f.Close())
}
