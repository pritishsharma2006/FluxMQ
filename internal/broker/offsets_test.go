package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	p "github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

func expectOffset(t *testing.T, m *TopicManager, k p.OffsetKey, want uint64, present bool) {
	t.Helper()
	got, found, err := m.getCommittedOffset(k)
	if err != nil || got != want || found != present {
		t.Fatalf("%v: got %d %v %v, want %d %v", k, got, found, err, want, present)
	}
}

func TestOffsetPersistence(t *testing.T) {
	cfg := settings(t)
	cfg.MaxOffsetEntries = 4
	m := manager(t, cfg)
	must(t, m.Create("x", 2))
	must(t, m.Create("y", 1))
	keys := []p.OffsetKey{{Consumer: "a", Topic: "x"}, {Consumer: "A", Topic: "x"}, {Consumer: "a", Topic: "y"}, {Consumer: "a", Topic: "x", Partition: 1}}
	for i, k := range keys {
		expectOffset(t, m, k, 0, false)
		for range i {
			_, err := partition(t, m, k.Topic, int(k.Partition)).Append(storage.Record{})
			must(t, err)
		}
		must(t, m.commitOffset(t.Context(), k, uint64(i)))
	}
	if err := m.commitOffset(t.Context(), p.OffsetKey{Consumer: "b", Topic: "x"}, 0); !errors.Is(err, ErrResourceLimit) {
		t.Fatal(err)
	}
	must(t, m.commitOffset(t.Context(), keys[3], 1))
	path := m.offsets.path
	must(t, m.Close())
	cfg.MaxOffsetEntries = 3
	if err := rejectOpen(t, cfg); !errors.Is(err, ErrResourceLimit) {
		t.Fatal(err)
	}
	cfg.MaxOffsetEntries = 4
	// Even a complete unpublished snapshot must not supersede the live file.
	empty, err := encodeSnapshot(nil)
	must(t, err)
	must(t, os.WriteFile(path+".tmp", empty, 0600))
	m = manager(t, cfg)
	for i, n := range []uint64{0, 1, 2, 1} {
		expectOffset(t, m, keys[i], n, true)
	}
	must(t, m.commitOffset(t.Context(), keys[3], 3))
}

func TestOffsetSnapshotValidation(t *testing.T) {
	cfg := settings(t)
	m := manager(t, cfg)
	must(t, m.Create("x", 1))
	path := m.offsets.path
	must(t, m.Close())
	k := p.OffsetKey{Consumer: "a", Topic: "x"}
	other := p.OffsetKey{Consumer: "b", Topic: "x"}
	good, err := encodeSnapshot(offsetMap{k: 0, other: 0})
	must(t, err)
	again, err := encodeSnapshot(offsetMap{other: 0, k: 0})
	must(t, err)
	if !bytes.Equal(good, again) {
		t.Fatal("order changed")
	}
	for n := range len(good) {
		if _, err := decodeSnapshot(good[:n], 2); err == nil {
			t.Fatal(n)
		}
	}
	for _, tc := range []struct {
		index int
		value byte
	}{
		{0, 0}, {5, 2}, {7, 1}, {7, 3}, {8, 255}, {11, '/'}, {11, 'b'}, {11, 'z'}, {13, 'z'}, {15, 1}, {23, 1}, {15, 64},
	} {
		b := bytes.Clone(good)
		b[tc.index] = tc.value
		binary.BigEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], offsetCRC))
		must(t, os.WriteFile(path, b, 0600))
		rejectOpen(t, cfg)
	}
	good[12] ^= 1
	must(t, os.WriteFile(path, good, 0600))
	must(t, os.WriteFile(path+".tmp", again, 0600))
	rejectOpen(t, cfg)
	for file, want := range map[string][]byte{path: good, path + ".tmp": again} {
		got, err := os.ReadFile(file)
		must(t, err)
		if !bytes.Equal(got, want) {
			t.Fatal("startup modified corrupt state")
		}
	}
	must(t, os.Remove(path))
	rejectOpen(t, cfg)
	cfg.MaxOffsetEntries = 1
	must(t, os.WriteFile(path, make([]byte, 155), 0600))
	if !errors.Is(rejectOpen(t, cfg), ErrResourceLimit) {
		t.Fatal("ignored oversized file")
	}
}

type faultySnapshot struct {
	*os.File
	stage string
}

func (f faultySnapshot) Write(b []byte) (int, error) {
	if f.stage == "short write" {
		b = b[:3]
	}
	return f.File.Write(b)
}

func (f faultySnapshot) Sync() error {
	if f.stage == "sync" {
		return errors.New("sync failed")
	}
	return f.File.Sync()
}

func TestOffsetFailure(t *testing.T) {
	for _, stage := range []string{"short write", "sync", "replace", "after replace"} {
		t.Run(stage, func(t *testing.T) {
			cfg := settings(t)
			m := manager(t, cfg)
			must(t, m.Create("x", 1))
			k := p.OffsetKey{Consumer: "a", Topic: "x"}
			_, err := partition(t, m, "x", 0).Append(storage.Record{})
			must(t, err)
			must(t, m.commitOffset(t.Context(), k, 0))
			calls := 0
			m.offsets.persist = func(path string, b []byte) error {
				calls++
				if stage == "after replace" {
					must(t, persistSnapshot(path, b))
					return errors.New("injected " + stage)
				}
				tmp := path + ".tmp"
				f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
				must(t, err)
				if stage == "replace" {
					path = filepath.Dir(path)
				}
				return publishSnapshot(faultySnapshot{f, stage}, tmp, path, b)
			}
			payload, err := p.EncodeCommitOffset(k, 1)
			must(t, err)
			status, err := m.Handle(t.Context(), p.Request{Operation: p.OpCommitOffset, Payload: payload}, nil)
			if status != p.StatusStorageFailure || err != nil {
				t.Fatal(status, err)
			}
			if err := m.commitOffset(t.Context(), k, 0); err == nil || calls != 1 {
				t.Fatal("retried failed store")
			}
			if _, _, err := m.getCommittedOffset(k); err == nil {
				t.Fatal("served stale offset")
			}
			must(t, m.Close())
			m = manager(t, cfg)
			var want uint64
			if stage == "after replace" {
				want = 1
			}
			expectOffset(t, m, k, want, true)
		})
	}
}

func TestOffsetHandler(t *testing.T) {
	m := manager(t, settings(t))
	must(t, m.Create("x", 1))
	k := p.OffsetKey{Consumer: "a", Topic: "x"}
	b, err := p.EncodeCommitOffset(k, math.MaxUint64)
	must(t, err)
	for _, tc := range []struct {
		op   p.Operation
		b    []byte
		want p.Status
	}{
		{p.OpCommitOffset, b, p.StatusOffsetOutOfRange},
		{p.OpCommitOffset, b[:13], p.StatusInvalidRequest},
		{p.OpCommitOffset, append(bytes.Clone(b), 0), p.StatusInvalidRequest},
		{p.OpGetCommittedOffset, b, p.StatusInvalidRequest},
		{p.OpGetCommittedOffset, []byte{1, 'a', 1, 'x', 255, 255}, p.StatusInvalidPartition},
		{p.OpGetCommittedOffset, []byte{1, 'a', 1, 'y', 0, 0}, p.StatusTopicNotFound},
	} {
		status, err := m.Handle(t.Context(), p.Request{Operation: tc.op, Payload: tc.b}, nil)
		if status != tc.want || err != nil {
			t.Fatal(status, err)
		}
	}
	expectOffset(t, m, k, 0, false)
}

func TestOffsetConcurrency(t *testing.T) {
	cfg := settings(t)
	cfg.MaxOffsetEntries = 5
	m := manager(t, cfg)
	must(t, m.Create("x", 1))
	_, err := partition(t, m, "x", 0).Append(storage.Record{})
	must(t, err)
	shared := p.OffsetKey{Consumer: "a", Topic: "x"}
	must(t, m.commitOffset(t.Context(), shared, 0))
	winners := make(chan p.OffsetKey, 16)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			k := p.OffsetKey{Consumer: fmt.Sprint(i), Topic: "x"}
			err := m.commitOffset(t.Context(), k, 1)
			if err == nil {
				winners <- k
			} else if !errors.Is(err, ErrResourceLimit) {
				t.Error(err)
			}
		})
		wg.Go(func() {
			if err := m.commitOffset(t.Context(), shared, uint64(i%2)); err != nil {
				t.Error(err)
			}
			if n, ok, err := m.getCommittedOffset(shared); err != nil || !ok || n > 1 {
				t.Error(n, ok, err)
			}
		})
	}
	wg.Wait()
	close(winners)
	if len(winners) != 4 {
		t.Fatal(len(winners))
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	m.offsets.persist = func(path string, b []byte) error { close(entered); <-resume; return persistSnapshot(path, b) }
	wg.Go(func() {
		if err := m.commitOffset(t.Context(), shared, 1); err != nil {
			t.Error(err)
		}
	})
	<-entered
	wg.Go(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	close(resume)
	wg.Wait()
	if err := m.commitOffset(t.Context(), shared, 0); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	m = manager(t, cfg)
	expectOffset(t, m, shared, 1, true)
	for k := range winners {
		expectOffset(t, m, k, 1, true)
	}
}
