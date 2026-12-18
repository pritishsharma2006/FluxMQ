package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/storage"
)

type testSink struct {
	bytes.Buffer
	short                         bool
	writeErr, closeErr, cancelErr error
	closed, canceled              int
	entered, proceed              chan struct{}
}

func (*testSink) ID() string      { return "test" }
func (s *testSink) Close() error  { s.closed++; return s.closeErr }
func (s *testSink) Cancel() error { s.canceled++; return s.cancelErr }
func (s *testSink) Write(b []byte) (int, error) {
	if s.entered != nil && s.Len() == 0 {
		close(s.entered)
		select {
		case <-s.proceed:
		case <-time.After(10 * time.Second):
			return 0, errors.New("sink blocked")
		}
	}
	if s.short {
		return len(b) - 1, nil
	}
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	return s.Buffer.Write(b)
}

func snapshotMachine(t *testing.T, c config.Config) *machine {
	t.Helper()
	voters, err := c.Voters()
	check(t, err)
	c.DataDir = t.TempDir()
	m, err := broker.OpenMaterialized(c, offlineExecutor{})
	check(t, err)
	t.Cleanup(func() { check(t, m.Close()) })
	return newBrokerMachine(proposalCodec(c), fingerprint(c, voters, "messaging-v1"), m)
}

func imageBytes(t *testing.T, f *machine) []byte {
	t.Helper()
	s, err := f.capture()
	check(t, err)
	defer s.Release()
	sink := new(testSink)
	check(t, s.Persist(sink))
	if sink.closed != 1 || sink.canceled != 0 {
		t.Fatal("sink lifecycle")
	}
	return sink.Bytes()
}

func applyImage(t *testing.T, f *machine, index uint64, cmd command.Command) broker.Result {
	t.Helper()
	data, err := f.codec.Encode(cmd)
	check(t, err)
	response := f.Apply(&raft.Log{Index: index, Type: raft.LogCommand, Data: data})
	result, ok := response.(Result)
	if !ok || result.Index != index {
		t.Fatal(index, response)
	}
	clear(data)
	return result.Logical
}

func restoreBytes(t *testing.T, c config.Config, b []byte, through uint64) *restoredState {
	t.Helper()
	meta := raft.SnapshotMeta{Index: through, Term: 7}
	s, err := restoreSnapshot(c, meta, io.NopCloser(bytes.NewReader(b)))
	check(t, err)
	t.Cleanup(func() { check(t, s.Close()) })
	return s
}

func TestSnapshotEquivalence(t *testing.T) {
	for _, state := range []string{"empty", "populated", "capacity"} {
		t.Run(state, func(t *testing.T) {
			cfg := configs(t)
			const payload = 1<<20 + 64<<10
			for i := range cfg {
				cfg[i].SegmentSize = payload + storage.RecordOverhead
				if state == "capacity" {
					cfg[i].MaxRetainedBytes = payload + 2
				}
			}
			a, b := snapshotMachine(t, cfg[0]), snapshotMachine(t, cfg[1])
			var index uint64
			produce := func(key, value []byte, ts int64) command.Produce {
				return command.Produce{Topic: "a", TimestampMS: ts, Partition: command.AutoPartition, Key: key, Value: value}
			}
			commit := func(consumer string, next uint64) command.CommitOffset {
				return command.CommitOffset{Consumer: consumer, Topic: "a", NextOffset: next}
			}
			run := func(other *machine, cmd command.Command, want broker.Result) {
				t.Helper()
				index += 2 // Raft may skip non-application entries.
				for _, f := range []*machine{a, other} {
					if got := applyImage(t, f, index, cmd); got != want {
						t.Fatal(index, got, want)
					}
				}
			}
			create := command.CreateTopic{Name: "a", Partitions: 3}
			if state != "empty" {
				run(b, command.CreateTopic{Name: "z", Partitions: 1}, broker.Result{})
				run(b, create, broker.Result{})
				big := produce(bytes.Repeat([]byte{0xff}, 64<<10), bytes.Repeat([]byte{0, 127}, 512<<10), math.MinInt64)
				big.Partition = 0
				run(b, big, broker.Result{})
				run(b, produce(nil, []byte{0, 255}, -17), broker.Result{Offset: 1})
				empty := produce([]byte{}, nil, math.MaxInt64)
				empty.Partition = 1
				run(b, empty, broker.Result{Partition: 1})
				run(b, commit("zero", 0), broker.Result{})
				run(b, commit("pay", 2), broker.Result{})
				run(b, commit("pay", 1), broker.Result{})
				run(b, commit("pay", 3), broker.Result{Rejection: storage.ErrOffsetOutOfRange})
			}
			image := imageBytes(t, a)
			if !bytes.Equal(image, imageBytes(t, b)) {
				t.Fatal("different canonical state")
			}
			saved := index
			restored := restoreBytes(t, cfg[2], image, saved+1)
			if restored.state.Index != saved || !bytes.Equal(image, imageBytes(t, restored.machine)) {
				t.Fatal("restored image differs")
			}
			if restored.source.RetainedBytes() != a.source.RetainedBytes() {
				t.Fatal("capacity differs")
			}
			if state == "empty" {
				run(restored.machine, create, broker.Result{})
			}
			result := broker.Result{Offset: 2}
			if state == "empty" {
				result.Offset = 0
			}
			if state == "capacity" {
				result = broker.Result{Rejection: broker.ErrResourceLimit}
			}
			run(restored.machine, produce(nil, []byte{1}, 999), result)
			run(restored.machine, commit("pay", 1), broker.Result{})
			run(restored.machine, command.ReadFence{}, broker.Result{})
			if !bytes.Equal(imageBytes(t, a), imageBytes(t, restored.machine)) {
				t.Fatal("suffix mismatch")
			}
			stale := restoreBytes(t, cfg[1], image, saved+1)
			if _, ok := stale.Apply(&raft.Log{Index: saved + 1, Data: probe(t, "duplicate")}).(error); !ok {
				t.Fatal("reapplied covered metadata boundary")
			}
		})
	}
}

func TestSnapshotPersistence(t *testing.T) {
	c := configs(t)[0]
	f := snapshotMachine(t, c)
	applyImage(t, f, 2, command.CreateTopic{Name: "a", Partitions: 1})
	dir := t.TempDir()
	if _, err := f.stage(filepath.Join(dir, "missing"), 1024); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := f.stage(dir, 60); !errors.Is(err, broker.ErrStateBudget) {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	check(t, err)
	if len(entries) != 0 || f.source.Failure() != nil {
		t.Fatal("staging failure leaked or poisoned manager")
	}
	stage, err := f.capture()
	check(t, err)
	defer stage.Release()
	if _, err := f.capture(); !errors.Is(err, errSnapshotBusy) {
		t.Fatal(err)
	}
	failure := errors.New("sink failed")
	cancelErr := errors.New("cancel failed")
	for _, sink := range []*testSink{{short: true}, {writeErr: failure}, {closeErr: failure}} {
		sink.cancelErr = cancelErr
		err := stage.Persist(sink)
		want := failure
		if sink.short {
			want = io.ErrShortWrite
		}
		if !errors.Is(err, want) || !errors.Is(err, cancelErr) || sink.canceled != 1 || sink.closed != boolInt(sink.closeErr != nil) {
			t.Fatal(err, sink.closed, sink.canceled)
		}
	}
	_, err = stage.file.WriteAt([]byte("X"), 0)
	check(t, err)
	bad := new(testSink)
	if err := stage.Persist(bad); err == nil || bad.canceled != 1 || bad.closed != 0 {
		t.Fatal(err)
	}
	path := stage.path
	// Force unlink failure and check that cleanup can be retried.
	check(t, os.WriteFile(filepath.Join(dir, "keep"), nil, 0600))
	stage.path = dir
	if err := stage.cleanup(); err == nil {
		t.Fatal("expected nonempty directory error")
	}
	stage.path = path
	check(t, stage.cleanup())
	stage.Release()
	if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := stage.Persist(new(testSink)); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	if got := applyImage(t, f, 3, command.Produce{Topic: "a"}); got.Rejection != nil {
		t.Fatal(got)
	}
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

type failingInput struct {
	io.Reader
	err error
}

func (f failingInput) Close() error { return f.err }

func TestSnapshotRestoreFailure(t *testing.T) {
	c := configs(t)[0]
	f := snapshotMachine(t, c)
	applyImage(t, f, 3, command.CreateTopic{Name: "live", Partitions: 1})
	image := imageBytes(t, f)
	meta := raft.SnapshotMeta{Index: 4, Term: 1}
	failure := errors.New("input close failed")
	if s, err := restoreSnapshot(c, meta, failingInput{bytes.NewReader(image), failure}); s != nil || !errors.Is(err, failure) {
		t.Fatal(err)
	}
	wrong := c
	wrong.MaxRetainedBytes++
	if s, err := restoreSnapshot(wrong, meta, io.NopCloser(bytes.NewReader(image))); s != nil || err == nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{image[:20], append(bytes.Clone(image), 0), append([]byte{0}, image[1:]...)} {
		if s, err := restoreSnapshot(c, meta, io.NopCloser(bytes.NewReader(b))); s != nil || err == nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(image, imageBytes(t, f)) {
		t.Fatal("active state changed")
	}
	restored := restoreBytes(t, c, image, 4)
	dir := restored.dir
	owner := restored.owner
	restored.owner, _ = os.Lstat(t.TempDir())
	if err := restored.Close(); err == nil {
		t.Fatal("unsafe cleanup")
	}
	restored.owner = owner
	check(t, restored.Close())
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestSnapshotCaptureFaults(t *testing.T) {
	c := configs(t)[0]
	voters, err := c.Voters()
	check(t, err)
	m, err := broker.OpenMaterialized(c, offlineExecutor{})
	check(t, err)
	defer m.Close()
	f := newBrokerMachine(proposalCodec(c), fingerprint(c, voters, "messaging-v1"), m)
	applyImage(t, f, 2, command.CreateTopic{Name: "a", Partitions: 1})
	applyImage(t, f, 3, command.Produce{Topic: "a", Value: []byte{1}})
	injected := errors.New("staging write failed")
	for _, fault := range []*testSink{{writeErr: injected}, {short: true}} {
		w := &limitedStage{fault, broker.MaxStateBytes}
		want := injected
		if fault.short {
			want = io.ErrShortWrite
		}
		if err := m.WriteState(w, f.manifest, 3); !errors.Is(err, want) {
			t.Fatal(err)
		}
	}
	if m.Failure() != nil {
		t.Fatal(m.Failure())
	}
	// Source corruption is authoritative, unlike a staging write error.
	path := filepath.Join(c.DataDir, "topics", "a", "partition-000000", "00000000000000000000.log")
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	check(t, err)
	_, err = file.WriteAt([]byte{2}, storage.RecordOverhead)
	check(t, err)
	check(t, file.Close())
	if _, err = f.capture(); !errors.Is(err, broker.ErrStopped) || !errors.Is(err, storage.ErrCorruptRecord) {
		t.Fatal(err)
	}
	select {
	case <-m.Stopped():
	default:
		t.Fatal("supervisor not signalled")
	}
	if got := f.Apply(&raft.Log{Index: 4, Data: probe(t, "late")}); got != m.Failure() {
		cause, ok := got.(error)
		if !ok || !errors.Is(cause, m.Failure()) {
			t.Fatal("application after failure", got)
		}
	}
}

func TestSnapshotConcurrentCluster(t *testing.T) {
	c := cluster{cfg: configs(t)}
	for i := range c.nodes {
		c.boot(t, i)
	}
	leader := c.leader(t)
	n := c.nodes[leader]
	ctx := t.Context()
	cli := c.dial(t, leader)
	check(t, cli.CreateTopic(ctx, "a", 1))
	_, err := cli.Produce(ctx, "a", 0, nil, []byte("before"))
	check(t, err)
	check(t, cli.CommitOffset(ctx, "pay", "a", 0, 0))
	if err = n.r.Snapshot().Error(); err == nil || !strings.Contains(err.Error(), ErrSnapshots.Error()) {
		t.Fatal("manual activation", err)
	}
	first, err := n.db.FirstIndex()
	check(t, err)
	if first != 1 {
		t.Fatal("lost history")
	}
	before := imageBytes(t, n.fsm)
	stage, err := n.fsm.capture()
	check(t, err)
	defer stage.Release()
	sink := &testSink{entered: make(chan struct{}), proceed: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- stage.Persist(sink) }()
	select {
	case <-sink.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("sink did not start")
	}
	reader := c.dial(t, leader)
	reads := make(chan error, 1)
	go func() {
		_, err := reader.Fetch(ctx, client.FetchRequest{Topic: "a", MaxRecords: 8, MaxBytes: 256})
		reads <- err
	}()
	_, err = cli.Produce(ctx, "a", 0, []byte{}, []byte("after"))
	check(t, err)
	check(t, cli.CommitOffset(ctx, "pay", "a", 0, 2))
	check(t, <-reads)
	position(t, cli, "a", 2, true)
	close(sink.proceed)
	check(t, <-done)
	if !bytes.Equal(sink.Bytes(), before) {
		t.Fatal("mutation changed captured image")
	}
	stage.Release()
	// Race application with a capture. Its boundary determines which prefix won.
	start := n.LastIndex()
	writer := make(chan error, 1)
	go func() { _, err := cli.Produce(ctx, "a", 0, nil, []byte("last")); writer <- err }()
	concurrent := imageBytes(t, n.fsm)
	check(t, <-writer)
	boundary := binary.BigEndian.Uint64(concurrent[38:])
	restored := restoreBytes(t, c.cfg[leader], concurrent, boundary)
	want := uint64(11)
	if boundary > start {
		want += 4
	}
	if restored.source.RetainedBytes() != want {
		t.Fatal(boundary, start, restored.source.RetainedBytes())
	}
	after, err := n.db.FirstIndex()
	check(t, err)
	if after != 1 {
		t.Fatal("compacted")
	}
	outstanding, err := n.fsm.capture()
	check(t, err)
	defer outstanding.Release()
	c.stop(t, leader)
	check(t, outstanding.Persist(new(testSink)))
	c.boot(t, leader)
	cli = c.dial(t, c.leader(t))
	if got := fetchAll(t, cli, "a", 0); got.NextOffset != 3 {
		t.Fatal(got)
	}
	position(t, cli, "a", 2, true)
}
