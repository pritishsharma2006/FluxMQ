package broker

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

type logicalState struct {
	Retained uint64
	Topics   []Topic
	Ends     []uint64
	Records  [][]storage.Record
	Offsets  offsetMap
}

// Used only while the machine is quiescent.
func inspectState(t *testing.T, m *TopicManager) logicalState {
	t.Helper()
	topics, err := m.List()
	must(t, err)
	state := logicalState{Retained: m.RetainedBytes(), Topics: topics, Offsets: maps.Clone(m.offsets.entries)}
	for _, topic := range topics {
		for id := range topic.PartitionCount {
			p := partition(t, m, topic.Name, id)
			end, err := p.NextOffset()
			must(t, err)
			records, err := p.Fetch(0, 100, 4096)
			must(t, err)
			if uint64(len(records)) != end {
				t.Fatal("incomplete state comparison")
			}
			state.Ends = append(state.Ends, end)
			state.Records = append(state.Records, records)
		}
	}
	return state
}

func TestDeterministicApplication(t *testing.T) {
	cfg := settings(t)
	cfg.MaxKeySize, cfg.MaxMessageSize, cfg.SegmentSize = 4, 8, 46
	cfg.MaxTopics, cfg.MaxTotalPartitions, cfg.MaxOffsetEntries = 2, 3, 2
	other := cfg
	other.DataDir = t.TempDir()
	a, b := manager(t, cfg), manager(t, other)
	codec := command.Codec{MaxKeySize: 4, MaxValueSize: 8}
	create := command.CreateTopic{Name: "a", Partitions: 2}
	produce := func(id uint16, ts int64, key []byte) command.Command {
		return command.Produce{Topic: "a", Partition: id, TimestampMS: ts, Key: key, Value: []byte{0, 255}}
	}
	commit := func(consumer string, n uint64) command.Command {
		return command.CommitOffset{Consumer: consumer, Topic: "a", NextOffset: n}
	}
	for i, tc := range []struct {
		cmd  command.Command
		want Result
	}{
		{create, Result{}},
		{create, Result{Rejection: ErrTopicExists}},
		{command.CreateTopic{Name: "b", Partitions: 2}, Result{Rejection: ErrResourceLimit}},
		{command.CreateTopic{Name: "b", Partitions: 1}, Result{}},
		{command.CreateTopic{Name: "c", Partitions: 1}, Result{Rejection: ErrResourceLimit}},
		{command.Produce{Topic: "missing"}, Result{Rejection: ErrTopicNotFound}},
		{produce(2, 0, nil), Result{Rejection: ErrInvalidPartitionID}},
		{produce(command.AutoPartition, -7, nil), Result{}},
		{produce(command.AutoPartition, 11, []byte{}), Result{Partition: 1}},
		{produce(0, 12, []byte("b")), Result{Offset: 1}},
		{produce(command.AutoPartition, 13, []byte("a")), Result{Offset: 2}},
		{produce(1, 14, nil), Result{Partition: 1, Offset: 1}},
		{commit("one", 3), Result{}},
		{commit("two", 0), Result{}},
		{commit("one", 1), Result{}},
		{commit("one", 4), Result{Rejection: storage.ErrOffsetOutOfRange}},
		{commit("three", 0), Result{Rejection: ErrResourceLimit}},
		{produce(0, 15, nil), Result{Offset: 3}},
	} {
		wire, err := codec.Encode(tc.cmd)
		must(t, err)
		for _, m := range []*TopicManager{a, b} {
			input := bytes.Clone(wire)
			c, err := codec.Decode(input)
			must(t, err)
			got, err := m.Apply(c)
			must(t, err)
			if got != tc.want {
				t.Fatalf("step %d: %+v want %+v", i, got, tc.want)
			}
			clear(input)
		}
	}
	want := inspectState(t, a)
	if !reflect.DeepEqual(want.Ends, []uint64{4, 2, 0}) || want.Records[0][0].Key != nil || want.Records[1][0].Key == nil || want.Records[0][0].TimestampMS != -7 || want.Records[0][3].TimestampMS != 15 || !bytes.Equal(want.Records[0][1].Value, []byte{0, 255}) {
		t.Fatal(want)
	}
	for _, m := range []*TopicManager{a, b} {
		if !reflect.DeepEqual(inspectState(t, m), want) {
			t.Fatal("different initial materialization")
		}
		expectOffset(t, m, protocol.OffsetKey{Consumer: "one", Topic: "a"}, 1, true)
		expectOffset(t, m, protocol.OffsetKey{Consumer: "two", Topic: "a"}, 0, true)
		expectOffset(t, m, protocol.OffsetKey{Consumer: "three", Topic: "a"}, 0, false)
		must(t, m.Close())
	}
	for _, m := range []*TopicManager{manager(t, cfg), manager(t, other)} {
		if !reflect.DeepEqual(inspectState(t, m), want) {
			t.Fatal("reopened state differs")
		}
	}
}

func TestRetainedCapacity(t *testing.T) {
	cfg := settings(t)
	cfg.MaxRetainedBytes = 4
	m := manager(t, cfg)
	must(t, m.Create("a", 2))
	appendAt := func(id uint16, key, value []byte, want Result) {
		t.Helper()
		got, err := m.Apply(command.Produce{Topic: "a", Partition: id, Key: key, Value: value})
		must(t, err)
		if got != want {
			t.Fatal(got, want)
		}
	}
	appendAt(0, []byte{0}, []byte{1, 2}, Result{})
	appendAt(1, nil, []byte{1, 2}, Result{Rejection: ErrResourceLimit})
	appendAt(1, []byte{}, []byte{255}, Result{Partition: 1})
	appendAt(0, nil, nil, Result{Offset: 1})
	before := inspectState(t, m)
	must(t, m.Close())
	cfg.MaxRetainedBytes = 3
	m = manager(t, cfg)
	appendAt(0, nil, []byte{1}, Result{Rejection: ErrResourceLimit})
	if before.Retained != 4 || !reflect.DeepEqual(before, inspectState(t, m)) {
		t.Fatal("legacy records changed")
	}
	must(t, m.Close())
	cfg.MaxRetainedBytes = 5
	m = manager(t, cfg)
	appendAt(0, nil, []byte{1}, Result{Offset: 2})
	if m.RetainedBytes() != 5 {
		t.Fatal(m.RetainedBytes())
	}
}

func TestExecutorOrder(t *testing.T) {
	m := manager(t, settings(t))
	must(t, m.Create("x", 1))
	var wg sync.WaitGroup
	var order [16]uint64
	for i := range order {
		wg.Go(func() {
			r, err := m.executor.Execute(t.Context(), command.Produce{Topic: "x", TimestampMS: int64(i), Value: []byte{byte(i)}})
			if err != nil || r.Rejection != nil {
				t.Error(r, err)
				return
			}
			order[i] = r.Offset
		})
	}
	wg.Wait()
	records := inspectState(t, m).Records[0]
	if len(records) != len(order) {
		t.Fatal(len(records))
	}
	for i, off := range order {
		if off >= uint64(len(records)) || records[off].TimestampMS != int64(i) || !bytes.Equal(records[off].Value, []byte{byte(i)}) {
			t.Fatal(order, records)
		}
	}
}

func TestExecutorCancellation(t *testing.T) {
	cfg := settings(t)
	m := manager(t, cfg)
	canceled, stop := context.WithCancel(t.Context())
	stop()
	create := command.CreateTopic{Name: "skip", Partitions: 1}
	if _, err := m.executor.Execute(canceled, create); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	must(t, m.Create("a", 1))
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	m.offsets.persist = func(path string, b []byte) error {
		close(entered)
		<-release
		return persistSnapshot(path, b)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	applied := make(chan error, 1)
	key := protocol.OffsetKey{Consumer: "x", Topic: "a"}
	go func() { applied <- m.commitOffset(ctx, key, 0) }()
	<-entered
	if m.mu.TryRLock() {
		m.mu.RUnlock()
		t.Fatal("reader admitted during publication")
	}
	read := make(chan error, 1)
	go func() {
		n, ok, err := m.getCommittedOffset(key)
		if err == nil && (!ok || n != 0) {
			err = errors.New("partial commit visible")
		}
		read <- err
	}()
	// The first command holds the admission slot until persistence completes.
	waiting, withdraw := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer withdraw()
	done := make(chan error, 1)
	go func() { _, err := m.executor.Execute(waiting, create); done <- err }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled waiter blocked")
	}
	cancel()
	resume()
	must(t, <-applied)
	must(t, <-read)
	if _, err := m.Lookup("skip"); !errors.Is(err, ErrTopicNotFound) {
		t.Fatal(err)
	}
	must(t, m.Close())
	expectOffset(t, manager(t, cfg), key, 0, true)
}

func TestFailStop(t *testing.T) {
	for _, name := range []string{"append", "publish", "offset", "corruption"} {
		t.Run(name, func(t *testing.T) {
			cfg := settings(t)
			cfg.MaxKeySize, cfg.MaxMessageSize, cfg.SegmentSize = 4, 8, 46
			m := manager(t, cfg)
			must(t, m.Create("a", 1))
			dir := filepath.Join(m.root, "a", partitionDir(0))
			injected := errors.New("uncertain publication")
			p := command.Produce{Topic: "a", Value: []byte{1}}
			_, err := m.submit(t.Context(), p)
			must(t, err)
			switch name {
			case "append":
				must(t, os.WriteFile(filepath.Join(dir, "00000000000000000001.log"), nil, 0600))
				_, err = m.submit(t.Context(), p)
				if !errors.Is(err, storage.ErrPartitionFailed) {
					t.Fatal(err)
				}
			case "publish":
				m.publish = func(src, dst string) error { must(t, os.Rename(src, dst)); return injected }
				err = m.Create("b", 1)
				if !errors.Is(err, injected) {
					t.Fatal(err)
				}
			case "offset":
				m.offsets.persist = func(path string, data []byte) error { must(t, persistSnapshot(path, data)); return injected }
				err = m.commitOffset(t.Context(), protocol.OffsetKey{Consumer: "x", Topic: "a"}, 1)
				if !errors.Is(err, injected) {
					t.Fatal(err)
				}
			case "corruption":
				f, e := os.OpenFile(filepath.Join(dir, firstLog), os.O_WRONLY, 0)
				must(t, e)
				_, e = f.WriteAt([]byte{42}, 34)
				must(t, e)
				must(t, f.Close())
				_, err = m.fetchRecords(protocol.Fetch{Topic: "a", MaxRecords: 1}, 100)
			}
			if !errors.Is(err, ErrStopped) {
				t.Fatal(err)
			}
			if _, e := m.Apply(p); e != err {
				t.Fatal("lost original failure", e)
			}
			if _, e := m.List(); e != err {
				t.Fatal(e)
			}
			if _, e := m.Lookup("a"); e != err {
				t.Fatal(e)
			}
			if e := m.Create("later", 1); e != err {
				t.Fatal(e)
			}
			if _, _, e := m.getCommittedOffset(protocol.OffsetKey{Consumer: "x", Topic: "a"}); e != err {
				t.Fatal(e)
			}
			for _, op := range []protocol.Operation{protocol.OpCreateTopic, protocol.OpProduce, protocol.OpCommitOffset, protocol.OpFetch, protocol.OpListTopics, protocol.OpGetCommittedOffset} {
				status, e := m.Handle(t.Context(), protocol.Request{Operation: op}, nil)
				if status != protocol.StatusStorageFailure || e != nil {
					t.Fatal(op, status, e)
				}
			}
			must(t, m.Close())
			if name == "publish" {
				_, e := manager(t, cfg).Lookup("b")
				must(t, e)
			}
		})
	}
}

func TestIndexFailureAllowsApplication(t *testing.T) {
	m := manager(t, settings(t))
	must(t, m.Create("a", 1))
	must(t, os.Remove(filepath.Join(m.root, "a", partitionDir(0), "00000000000000000000.index")))
	for i := range uint64(2) {
		r, err := m.submit(t.Context(), command.Produce{Topic: "a"})
		if err != nil || r.Offset != i {
			t.Fatal(r, err)
		}
	}
	if partition(t, m, "a", 0).IndexError() == nil || len(inspectState(t, m).Records[0]) != 2 {
		t.Fatal("expected sequential fallback")
	}
}
