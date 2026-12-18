package broker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

func TestSnapshotGenerationFailure(t *testing.T) {
	for _, cleanup := range []bool{false, true} {
		m := manager(t, settings(t))
		fresh := manager(t, settings(t))
		must(t, m.Create("old", 1))
		must(t, fresh.Create("new", 1))
		if cleanup {
			must(t, partition(t, m, "old", 0).Close())
		} else {
			m.stop(io.ErrUnexpectedEOF)
		}
		err := m.ReplaceState(fresh)
		if !errors.Is(err, ErrStopped) || cleanup && !errors.Is(err, os.ErrClosed) || !cleanup && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(err)
		}
		if _, err := m.List(); !errors.Is(err, ErrStopped) {
			t.Fatal(err)
		}
		if _, err := fresh.List(); !errors.Is(err, os.ErrClosed) {
			t.Fatal(err)
		}
	}
}

func imageReader(data []byte) *io.SectionReader {
	return io.NewSectionReader(bytes.NewReader(data), 0, int64(len(data)))
}

// One single-byte value, two topics, three partitions and two consumers.
// Fixed locations intentionally pin the v1 wire format independently of decoding.
func imageFixture(t testing.TB) []byte {
	t.Helper()
	c := config.Config{Mode: "standalone", BrokerID: "test", DataDir: t.TempDir(), ListenAddr: "127.0.0.1:7101", SegmentSize: 128, MaxMessageSize: 8, MaxKeySize: 8, MaxRequestSize: 256, MaxResponseSize: 256, MaxConnections: 1, MaxTopics: 2, MaxTotalPartitions: 3, MaxRetainedBytes: 16, MaxOffsetEntries: 2, ReadTimeout: 1, WriteTimeout: 1, FrameBudget: 512}
	m, err := OpenTopicManager(c)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for _, cmd := range []command.Command{
		command.CreateTopic{Name: "b", Partitions: 1}, command.CreateTopic{Name: "a", Partitions: 2},
		command.Produce{Topic: "a", Value: []byte{'Z'}, TimestampMS: -7},
		command.CommitOffset{Consumer: "b", Topic: "a"}, command.CommitOffset{Consumer: "a", Topic: "a", NextOffset: 1},
	} {
		result, err := m.Apply(cmd)
		if err != nil || result.Rejection != nil {
			t.Fatal(result, err)
		}
	}
	var buf bytes.Buffer
	if err = m.WriteState(&buf, [32]byte{}, 9); err != nil {
		t.Fatal(err)
	}
	b := buf.Bytes()
	if len(b) != 225 || string(b[:6]) != "FMQS\x00\x01" || b[57] != 'a' || b[110] != 'Z' || b[126] != 'b' || string(b[149:153]) != "FMOF" || b[160] != 'a' || b[176] != 'b' {
		t.Fatal("v1 layout changed", len(b))
	}
	return b
}

func reseal(b []byte) {
	sum := sha256.Sum256(b[:len(b)-32])
	copy(b[len(b)-32:], sum[:])
}

func TestSnapshotMalformed(t *testing.T) {
	cfg := settings(t)
	good := imageFixture(t)
	validate := func(b []byte) error { _, err := decodeState(imageReader(b), cfg, [32]byte{}, 11, nil); return err }
	must(t, validate(good))
	for i := range len(good) {
		if validate(good[:i]) == nil {
			t.Fatal("accepted truncation", i)
		}
	}
	if validate(append(bytes.Clone(good), 0)) == nil {
		t.Fatal("trailing byte")
	}
	bad := bytes.Clone(good)
	bad[len(bad)-1] ^= 1
	if validate(bad) == nil {
		t.Fatal("digest")
	}
	for _, tc := range []struct {
		name  string
		pos   int
		value byte
	}{
		{"magic", 0, 0}, {"version", 5, 2}, {"manifest", 6, 1}, {"future index", 45, 12}, {"impossible index", 45, 1},
		{"accounting", 53, 2}, {"too many topics", 54, 255}, {"invalid name length", 56, 255}, {"invalid name", 57, '/'},
		{"topic version", 59, 9}, {"partition count", 61, 65}, {"missing partition", 61, 1}, {"duplicate partition", 112, 0},
		{"next offset", 71, 2}, {"record count", 75, 0}, {"record length", 76, 255}, {"reserved", 85, 2},
		{"noncontiguous", 93, 3}, {"payload", 110, 'x'}, {"duplicate topic", 126, 'a'}, {"offset length", 145, 255},
		{"consumer count", 155, 255}, {"consumer name", 160, '/'}, {"invalid consumer position", 172, 2},
		{"duplicate consumer", 176, 'a'}, {"consumer partition", 164, 2}, {"unknown topic", 162, 'c'},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := bytes.Clone(good)
			b[tc.pos] = tc.value
			if tc.pos == 93 {
				binary.BigEndian.PutUint32(b[80:], crc32.Checksum(b[84:111], crc32.MakeTable(crc32.Castagnoli)))
			}
			if tc.pos >= 149 {
				binary.BigEndian.PutUint32(b[189:], crc32.Checksum(b[149:189], offsetCRC))
			}
			reseal(b)
			if err := validate(b); err == nil {
				t.Fatal("accepted malformed image")
			}
		})
	}
	for _, pos := range []int{38, 46, 64} {
		b := bytes.Clone(good)
		binary.BigEndian.PutUint64(b[pos:], math.MaxUint64)
		reseal(b)
		if validate(b) == nil {
			t.Fatal(pos)
		}
	}
	for _, field := range []*int{&cfg.MaxTopics, &cfg.MaxTotalPartitions, &cfg.MaxOffsetEntries} {
		orig := *field
		*field = 1
		if validate(good) == nil {
			t.Fatal("capacity")
		}
		*field = orig
	}
	oversized := io.NewSectionReader(bytes.NewReader(nil), 0, MaxStateBytes+1)
	if _, err := decodeState(oversized, cfg, [32]byte{}, 11, nil); !errors.Is(err, ErrStateBudget) {
		t.Fatal(err)
	}
}

func TestSnapshotRestoreStorageFaults(t *testing.T) {
	data := imageFixture(t)
	failure := errors.New("injected publication error")
	for _, stage := range []string{"topic", "append", "consumer"} {
		t.Run(stage, func(t *testing.T) {
			c := settings(t)
			m := manager(t, c)
			want := failure
			switch stage {
			case "topic":
				m.publish = func(string, string) error { return failure }
			case "append":
				m.segmentSize = storage.RecordOverhead
				want = storage.ErrRecordTooLarge
			case "consumer":
				m.offsets.persist = func(string, []byte) error { return failure }
			}
			if _, err := decodeState(imageReader(data), c, [32]byte{}, 11, m); !errors.Is(err, want) {
				t.Fatal(err)
			}
			must(t, m.Close())
		})
	}
}

func FuzzSnapshotValidator(f *testing.F) {
	data := imageFixture(f)
	f.Add(data)
	f.Add([]byte("FMQS"))
	f.Add([]byte{})
	c := config.Config{MaxTopics: 8, MaxTotalPartitions: 16, MaxMessageSize: 1 << 20, MaxKeySize: 64 << 10, MaxRetainedBytes: 64 << 20, SegmentSize: 4 << 20, MaxOffsetEntries: 128}
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > MaxStateBytes {
			return
		}
		_, _ = decodeState(imageReader(b), c, [32]byte{}, 100, nil)
		if len(b) >= imageHeader+32 {
			// Exercise semantic validation even after mutations invalidate SHA.
			copyData := bytes.Clone(b)
			reseal(copyData)
			_, _ = decodeState(imageReader(copyData), c, [32]byte{}, 100, nil)
		}
	})
}
