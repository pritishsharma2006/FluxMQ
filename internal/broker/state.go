package broker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

// These are image resource ceilings, not command or live catalog limits.
const (
	MaxStateBytes      = 128 << 20
	maxImagePartitions = 4096
	maxImageSegments   = 8192
	maxImageRecords    = 1 << 20
	imageHeader        = 56
)

var (
	ErrStateBudget = errors.New("state snapshot budget exceeded")
	errState       = errors.New("invalid state snapshot")
)

type imageLimits struct {
	records, segments uint64
}

func (b *imageLimits) partition(next uint64) error {
	if next > maxImageRecords-b.records {
		return ErrStateBudget
	}
	b.records += next
	b.segments++
	if b.segments > maxImageSegments {
		return ErrStateBudget
	}
	return nil
}

// Count reconstructed segments, including an empty partition's initial segment.
func (b *imageLimits) record(used *int64, n, limit int64) error {
	if n > limit {
		return errState
	}
	if n > limit-*used {
		b.segments++
		if b.segments > maxImageSegments {
			return ErrStateBudget
		}
		*used = 0
	}
	*used += n
	return nil
}

// WriteState holds the catalog read lock while the caller holds the application
// lock. The writer is private staging storage, never a network snapshot sink.
func (m *TopicManager) WriteState(w io.Writer, manifest [32]byte, index uint64) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if err := m.health(); err != nil {
		return err
	}
	if m.totalPartitions > maxImagePartitions {
		return ErrStateBudget
	}
	hash := sha256.New()
	body := io.MultiWriter(w, hash)
	be := binary.BigEndian
	b := be.AppendUint16([]byte("FMQS"), 1)
	b = append(b, manifest[:]...)
	b = be.AppendUint64(b, index)
	b = be.AppendUint64(b, m.retained)
	b = be.AppendUint16(b, uint16(len(m.topics)))
	if _, err := body.Write(b); err != nil {
		return err
	}
	var limits imageLimits
	var retained uint64
	largest := uint64(storage.RecordOverhead) + uint64(m.codec.MaxKeySize) + uint64(m.codec.MaxValueSize)
	batchBytes := int(min(uint64(math.MaxInt), max(1<<20, largest)))
	for _, name := range slices.Sorted(maps.Keys(m.topics)) {
		t := m.topics[name]
		b = append([]byte{byte(len(name))}, name...)
		b = be.AppendUint16(b, uint16(t.info.Version))
		b = be.AppendUint16(b, uint16(t.info.PartitionCount))
		if _, err := body.Write(b); err != nil {
			return err
		}
		for id, p := range t.parts {
			end, err := p.NextOffset()
			if err != nil {
				return m.stop(err)
			}
			if err = limits.partition(end); err != nil {
				return err
			}
			b = be.AppendUint16(nil, uint16(id))
			b = be.AppendUint64(b, end)
			b = be.AppendUint32(b, uint32(end))
			if _, err = body.Write(b); err != nil {
				return err
			}
			var used int64
			for next := uint64(0); next < end; {
				batch, err := p.Fetch(next, 128, batchBytes)
				if err != nil {
					return m.stop(err)
				}
				if len(batch) == 0 {
					return m.stop(io.ErrUnexpectedEOF)
				}
				for _, record := range batch {
					if record.Offset != next {
						return m.stop(storage.ErrInvalidPartition)
					}
					data, err := m.codec.Encode(record)
					if err != nil {
						return m.stop(err)
					}
					if err = limits.record(&used, int64(len(data)), m.segmentSize); err != nil {
						return err
					}
					if _, err = body.Write(data); err != nil {
						return err
					}
					retained += uint64(len(data) - storage.RecordOverhead)
					next++
				}
			}
		}
	}
	if retained != m.retained {
		return m.stop(errors.New("snapshot retained payload mismatch"))
	}
	offsets, err := encodeSnapshot(m.offsets.entries)
	if err != nil {
		return m.stop(err)
	}
	if _, err = body.Write(be.AppendUint32(nil, uint32(len(offsets)))); err != nil {
		return err
	}
	if _, err = body.Write(offsets); err != nil {
		return err
	}
	if err = m.health(); err != nil {
		return err
	}
	return writeDigest(w, hash.Sum(nil))
}

func writeDigest(w io.Writer, b []byte) error {
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}

// ValidateState checks the complete image without opening a generation.
func ValidateState(src *io.SectionReader, c config.Config, manifest [32]byte, through uint64) (uint64, error) {
	return decodeState(src, c, manifest, through, nil)
}

// ReplaceState consumes a private generation built with the same settings.
// Keep the manager, executor, admission limits and supervisor signals stable.
// The write lock drains all readers before obsolete partitions are closed.
func (m *TopicManager) ReplaceState(fresh *TopicManager) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.health(); err != nil {
		return errors.Join(err, fresh.Close())
	}
	if err := fresh.health(); err != nil {
		return errors.Join(err, fresh.Close())
	}
	m.topics, fresh.topics = fresh.topics, m.topics
	m.root, m.offsets = fresh.root, fresh.offsets
	m.retained, m.published, m.totalPartitions = fresh.retained, fresh.published, fresh.totalPartitions
	if err := fresh.Close(); err != nil {
		return m.stop(err)
	}
	return nil
}

// RestoreState verifies the entire staged image before creating anything.
// A second verified pass builds only a newly claimed private generation.
func RestoreState(src *io.SectionReader, c config.Config, manifest [32]byte, through uint64, e DistributedExecutor) (*TopicManager, uint64, error) {
	if err := c.Validate(); err != nil {
		return nil, 0, err
	}
	index, err := decodeState(src, c, manifest, through, nil)
	if err != nil {
		return nil, 0, err
	}
	m, err := OpenMaterialized(c, e)
	if err != nil {
		return nil, 0, err
	}
	again, err := decodeState(src, c, manifest, through, m)
	if err == nil && again != index {
		err = errState
	}
	if err != nil {
		return nil, 0, errors.Join(err, m.Close())
	}
	return m, index, nil
}

// read uses the actual remaining staged size, never a count as an allocation hint.
type stateReader struct{ *io.LimitedReader }

func (r stateReader) read(n uint64) ([]byte, error) {
	if n > uint64(r.N) {
		return nil, io.ErrUnexpectedEOF
	}
	b := make([]byte, int(n))
	_, err := io.ReadFull(r, b)
	return b, err
}

func decodeState(src *io.SectionReader, c config.Config, manifest [32]byte, through uint64, dst *TopicManager) (uint64, error) {
	size := src.Size()
	if size > MaxStateBytes {
		return 0, ErrStateBudget
	}
	if size < imageHeader+sha256.Size+16 {
		return 0, io.ErrUnexpectedEOF
	}
	bodySize := size - sha256.Size
	hash := sha256.New()
	r := stateReader{&io.LimitedReader{R: io.TeeReader(io.NewSectionReader(src, 0, bodySize), hash), N: bodySize}}
	b, err := r.read(imageHeader)
	if err != nil {
		return 0, err
	}
	be := binary.BigEndian
	if string(b[:4]) != "FMQS" || be.Uint16(b[4:]) != 1 {
		return 0, fmt.Errorf("%w: magic or version", errState)
	}
	if !bytes.Equal(b[6:38], manifest[:]) {
		return 0, fmt.Errorf("%w: incompatible manifest", errState)
	}
	index, retained, count := be.Uint64(b[38:]), be.Uint64(b[46:]), int(be.Uint16(b[54:]))
	if index > through || through == math.MaxUint64 || retained > uint64(c.MaxRetainedBytes) || count > min(c.MaxTopics, maxImagePartitions) {
		return 0, errState
	}
	ends := make(map[string][]uint64)
	var limits imageLimits
	var previous string
	var total int
	var actual uint64
	codec := storage.Codec{MaxKeySize: uint32(c.MaxKeySize), MaxValueSize: uint32(c.MaxMessageSize)}
	for range count {
		length, err := r.read(1)
		if err != nil {
			return 0, err
		}
		if length[0] == 0 || length[0] > 64 {
			return 0, errState
		}
		b, err := r.read(uint64(length[0]) + 4)
		if err != nil {
			return 0, err
		}
		name := string(b[:length[0]])
		parts := int(be.Uint16(b[len(b)-2:]))
		topic := Topic{Name: name, Version: int(be.Uint16(b[len(b)-4:])), PartitionCount: parts}
		if topic.validate() != nil || name <= previous || parts > min(c.MaxTotalPartitions, maxImagePartitions)-total {
			return 0, errState
		}
		previous = name
		total += parts
		if dst != nil {
			if err = dst.create(name, parts); err != nil {
				return 0, err
			}
		}
		for id := range parts {
			header, err := r.read(14)
			if err != nil {
				return 0, err
			}
			end := be.Uint64(header[2:])
			if int(be.Uint16(header)) != id || end != uint64(be.Uint32(header[10:])) || end > uint64(r.N)/storage.RecordOverhead {
				return 0, errState
			}
			if err = limits.partition(end); err != nil {
				return 0, err
			}
			ends[name] = append(ends[name], end)
			var used int64
			for next := range end {
				record, n, err := r.record(codec)
				if err != nil {
					return 0, err
				}
				if record.Offset != next || uint64(n-storage.RecordOverhead) > retained-actual {
					return 0, errState
				}
				if err = limits.record(&used, int64(n), c.SegmentSize); err != nil {
					return 0, err
				}
				if dst != nil {
					off, err := dst.topics[name].parts[id].Append(record)
					if err != nil {
						return 0, err
					}
					if off != next {
						return 0, errState
					}
				}
				actual += uint64(n - storage.RecordOverhead)
			}
		}
	}
	if actual != retained {
		return 0, errState
	}
	length, err := r.read(4)
	if err != nil {
		return 0, err
	}
	n := int64(be.Uint32(length))
	if n != r.N || n > int64(12+c.MaxOffsetEntries*(2+protocol.MaxCommitSize)) {
		return 0, errState
	}
	offsets, err := r.read(uint64(n))
	if err != nil {
		return 0, err
	}
	sum := make([]byte, sha256.Size)
	if _, err = src.ReadAt(sum, bodySize); err != nil {
		return 0, err
	}
	if !bytes.Equal(hash.Sum(nil), sum) {
		return 0, fmt.Errorf("%w: SHA-256 mismatch", errState)
	}
	entries, err := decodeSnapshot(offsets, c.MaxOffsetEntries)
	if err != nil {
		return 0, err
	}
	// Index one is reserved for the immutable bootstrap configuration.
	if index == 1 || index != 0 && uint64(count+len(entries))+limits.records >= index || index == 0 && count != 0 {
		return 0, errState
	}
	for key, next := range entries {
		parts := ends[key.Topic]
		if int(key.Partition) >= len(parts) || next > parts[key.Partition] {
			return 0, errState
		}
	}
	if dst != nil {
		if err = dst.offsets.persist(dst.offsets.path, offsets); err != nil {
			return 0, err
		}
		dst.offsets.entries = entries
		dst.retained = actual
	}
	return index, nil
}

func (r stateReader) record(c storage.Codec) (storage.Record, int, error) {
	var zero storage.Record
	var h [storage.RecordOverhead]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return zero, 0, err
	}
	n, err := c.RecordSize(h[:])
	if err != nil {
		return zero, 0, err
	}
	if int64(n-len(h)) > r.N {
		return zero, 0, io.ErrUnexpectedEOF
	}
	data := make([]byte, n)
	copy(data, h[:])
	if _, err = io.ReadFull(r, data[len(h):]); err != nil {
		return zero, 0, err
	}
	return c.Decode(data)
}
