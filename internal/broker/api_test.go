package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	p "github.com/pritishsharma2006/FluxMQ/internal/protocol"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

type apiTest struct {
	m     *TopicManager
	codec p.Codec
	addr  string
	stop  func()
}

func startAPI(t *testing.T, c config.Config) *apiTest {
	t.Helper()
	m, err := OpenTopicManager(c)
	must(t, err)
	return serveAPI(t, c, m)
}

func serveAPI(t *testing.T, c config.Config, m *TopicManager) *apiTest {
	t.Helper()
	s, err := server.New(c, m.Handle)
	must(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	stop := sync.OnceFunc(func() {
		s.Shutdown()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return &apiTest{m, p.Codec{MaxRequestSize: c.MaxRequestSize, MaxResponseSize: c.MaxResponseSize}, ln.Addr().String(), stop}
}

func (a *apiTest) dial(t *testing.T) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", a.addr, 5*time.Second)
	must(t, err)
	t.Cleanup(func() { c.Close() })
	must(t, c.SetDeadline(time.Now().Add(10*time.Second)))
	return c
}

func (a *apiTest) call(t *testing.T, c net.Conn, op p.Operation, b []byte, status p.Status) []byte {
	t.Helper()
	must(t, a.codec.WriteRequest(c, p.Request{Version: 1, Operation: op, CorrelationID: 123, Payload: b}))
	r, err := a.codec.ReadResponse(c)
	must(t, err)
	if r.Operation != op || r.CorrelationID != 123 || r.Status != status || status != 0 && len(r.Payload) != 0 {
		t.Fatalf("op %d expected %d, got %+v", op, status, r)
	}
	return r.Payload
}

func createBody(name string, count uint16) []byte {
	b, _ := p.EncodeCreate(p.TopicInfo{Name: name, Partitions: count})
	return b
}
func produceBody(id uint16, key, value []byte) []byte {
	b, _ := p.EncodeProduce(p.Produce{Topic: "a", Partition: id, Key: key, Value: value})
	return b
}
func fetchBody(id uint16, offset uint64, n uint16, size uint32) []byte {
	b, _ := p.EncodeFetch(p.Fetch{Topic: "a", Partition: id, Offset: offset, MaxRecords: n, MaxBytes: size})
	return b
}

func TestStandaloneRestart(t *testing.T) {
	cfg := settings(t)
	cfg.MaxKeySize, cfg.MaxMessageSize, cfg.SegmentSize = 4, 8, 46 // one record per segment
	a := startAPI(t, cfg)
	c := a.dial(t)
	if !bytes.Equal(a.call(t, c, p.OpListTopics, nil, 0), []byte{0, 0}) {
		t.Fatal("nonempty catalog")
	}
	for _, name := range []string{"z", "a"} {
		must(t, p.DecodeEmpty(a.call(t, c, p.OpCreateTopic, createBody(name, 2), 0)))
	}
	a.call(t, c, p.OpCreateTopic, createBody("a", 2), p.StatusTopicExists)
	list, err := p.DecodeList(a.call(t, c, p.OpListTopics, nil, 0))
	must(t, err)
	if len(list) != 2 || list[0].Name != "a" || list[0].Partitions != 2 || list[1].Name != "z" {
		t.Fatal(list)
	}
	appendOne := func(id uint16, key, value []byte, wantID uint16, wantOff uint64) {
		t.Helper()
		selected, off, err := p.DecodeProduceResult(a.call(t, c, p.OpProduce, produceBody(id, key, value), 0))
		if err != nil || selected != wantID || off != wantOff {
			t.Fatal(selected, off, err)
		}
	}
	fetch := func(id uint16, off uint64, n uint16, size uint32, want int) []p.Message {
		t.Helper()
		next, rs, err := p.DecodeFetchResult(a.call(t, c, p.OpFetch, fetchBody(id, off, n, size), 0))
		if err != nil || len(rs) != want || next != off+uint64(want) {
			t.Fatal(next, rs, err)
		}
		return rs
	}
	fetch(0, 0, 1, 28, 0)
	appendOne(p.AutoPartition, nil, nil, 0, 0)
	appendOne(p.AutoPartition, []byte{}, []byte{0, 255}, 1, 0)
	appendOne(p.AutoPartition, []byte("b"), nil, 1, 1)
	appendOne(p.AutoPartition, []byte("b"), nil, 1, 2)
	// FNV-1a("a") = af63dc4c8601ec8c, even.
	appendOne(p.AutoPartition, []byte("a"), []byte("v"), 0, 1)
	appendOne(0, []byte{255, 0}, []byte{128}, 0, 2)
	a.call(t, c, p.OpFetch, fetchBody(0, 0, 1, 51), p.StatusFetchTooSmall)
	fetch(0, 0, 2, 52, 1)
	fetch(0, 0, 2, 78, 2)
	fetch(0, 0, 1, 500, 1)
	fetch(0, 3, 1, 28, 0)
	a.call(t, c, p.OpFetch, fetchBody(0, 4, 1, 100), p.StatusOffsetOutOfRange)
	a.call(t, c, p.OpFetch, fetchBody(0, math.MaxUint64, 1, 100), p.StatusOffsetOutOfRange)
	records := fetch(0, 0, 10, math.MaxUint32, 3)
	if records[0].Key != nil || records[0].TimestampMS <= 0 || !bytes.Equal(records[2].Key, []byte{255, 0}) || !bytes.Equal(records[2].Value, []byte{128}) {
		t.Fatal(records)
	}
	a.stop()
	a = startAPI(t, cfg)
	c = a.dial(t)
	if got := fetch(0, 0, 10, 500, 3); !reflect.DeepEqual(got, records) {
		t.Fatal(got)
	}
	r := fetch(1, 0, 1, 54, 1)[0]
	if r.Key == nil || len(r.Key) != 0 || !bytes.Equal(r.Value, []byte{0, 255}) {
		t.Fatal(r)
	}
	appendOne(0, nil, nil, 0, 3)
}

func TestOperationErrors(t *testing.T) {
	cfg := settings(t)
	cfg.MaxKeySize, cfg.MaxMessageSize, cfg.SegmentSize = 4, 8, 46
	cfg.MaxResponseSize = 52
	a := startAPI(t, cfg)
	c := a.dial(t)
	for _, op := range []p.Operation{p.OpProduce, p.OpCreateTopic, p.OpListTopics, p.OpFetch} {
		a.call(t, c, op, []byte{1}, p.StatusInvalidRequest)
	}
	for _, b := range [][]byte{{1, '.', 0, 1}, {1, 'a', 0, 0}, {1, 'a', 0, 65}} {
		a.call(t, c, p.OpCreateTopic, b, p.StatusInvalidRequest)
	}
	a.call(t, c, p.OpProduce, produceBody(0, nil, nil), p.StatusTopicNotFound)
	a.call(t, c, p.OpFetch, fetchBody(0, 0, 1, 80), p.StatusTopicNotFound)
	a.call(t, c, p.OpCreateTopic, createBody("a", 1), 0)
	a.call(t, c, p.OpProduce, produceBody(1, nil, nil), p.StatusInvalidPartition)
	a.call(t, c, p.OpFetch, fetchBody(p.AutoPartition, 0, 1, 80), p.StatusInvalidPartition)
	a.call(t, c, p.OpProduce, produceBody(0, make([]byte, 5), nil), p.StatusResourceLimit)
	a.call(t, c, p.OpProduce, produceBody(0, nil, make([]byte, 9)), p.StatusResourceLimit)
	a.call(t, c, p.OpProduce, produceBody(0, nil, nil), 0)
	a.call(t, c, p.OpProduce, produceBody(0, nil, []byte{1}), 0)
	// Only the first fits in the configured frame, regardless of requested bytes.
	b := a.call(t, c, p.OpFetch, fetchBody(0, 0, 10, 999), 0)
	if len(b)+18 != 52 {
		t.Fatal(len(b))
	}
	a.call(t, c, p.OpFetch, fetchBody(0, 1, 1, 999), p.StatusFetchTooSmall)
	a.call(t, c, p.OpFetch, fetchBody(0, 0, 1, 27), p.StatusFetchTooSmall)
	// A conflicting next segment causes a real rotation failure after reply reservation.
	path := filepath.Join(cfg.DataDir, "topics", "a", partitionDir(0), "00000000000000000002.log")
	must(t, os.WriteFile(path, nil, 0600))
	for range 2 {
		a.call(t, c, p.OpProduce, produceBody(0, nil, nil), p.StatusStorageFailure)
	}
	a.call(t, c, p.OpListTopics, nil, p.StatusStorageFailure)
}

func TestListAndFetchCapacity(t *testing.T) {
	cfg := settings(t)
	cfg.MaxMessageSize, cfg.MaxKeySize, cfg.MaxResponseSize = 8, 4, 30
	a := startAPI(t, cfg)
	c := a.dial(t)
	a.call(t, c, p.OpCreateTopic, createBody("a", 1), 0)
	a.call(t, c, p.OpCreateTopic, createBody("xyz", 1), 0)
	if b := a.call(t, c, p.OpListTopics, nil, 0); len(b)+18 != 30 {
		t.Fatal(len(b))
	}
	a.call(t, c, p.OpCreateTopic, createBody("b", 1), 0)
	a.call(t, c, p.OpListTopics, nil, p.StatusResourceLimit)
	for range cap(a.m.fetchSlots) {
		a.m.fetchSlots <- struct{}{}
	}
	a.call(t, c, p.OpFetch, fetchBody(0, 0, 1, 28), p.StatusResourceLimit)
	for range cap(a.m.fetchSlots) {
		<-a.m.fetchSlots
	}
	a.call(t, c, p.OpFetch, fetchBody(0, 0, 1, 28), 0)
}

func TestBudgetBeforeAppend(t *testing.T) {
	cfg := settings(t)
	cfg.FrameBudget = 55 // headers 34 + request 12 + reply 10 needs 56
	a := startAPI(t, cfg)
	c := a.dial(t)
	a.call(t, c, p.OpCreateTopic, createBody("a", 1), 0)
	must(t, a.codec.WriteRequest(c, p.Request{Version: 1, Operation: p.OpProduce, Payload: produceBody(0, nil, nil)}))
	var b [1]byte
	_, err := c.Read(b[:])
	var ne net.Error
	if err == nil || errors.As(err, &ne) && ne.Timeout() {
		t.Fatal(err)
	}
	next, err := partition(t, a.m, "a", 0).NextOffset()
	if err != nil || next != 0 {
		t.Fatal(next, err)
	}
}

func TestGlobalLimits(t *testing.T) {
	for _, byTopic := range []bool{false, true} {
		cfg := settings(t)
		if byTopic {
			cfg.MaxTopics = 2
		} else {
			cfg.MaxTotalPartitions = 5
		}
		a := startAPI(t, cfg)
		var wg sync.WaitGroup
		results := make(chan p.Status, 8)
		for i := range 8 {
			c := a.dial(t)
			wg.Go(func() {
				err := a.codec.WriteRequest(c, p.Request{Version: 1, Operation: p.OpCreateTopic, Payload: createBody(fmt.Sprintf("a%d", i), 2)})
				if err != nil {
					t.Error(err)
					return
				}
				r, err := a.codec.ReadResponse(c)
				if err != nil {
					t.Error(err)
					return
				}
				results <- r.Status
			})
		}
		wg.Wait()
		close(results)
		successes := 0
		for status := range results {
			if status == 0 {
				successes++
			} else if status != p.StatusResourceLimit {
				t.Fatal(status)
			}
		}
		if successes != 2 {
			t.Fatal(successes)
		}
		list, err := a.m.List()
		must(t, err)
		a.stop()
		first := filepath.Join(cfg.DataDir, "topics", list[0].Name, partitionDir(0), "00000000000000000000.index")
		must(t, os.Remove(first))
		lower := cfg
		if byTopic {
			lower.MaxTopics = 1
		} else {
			lower.MaxTotalPartitions = 3
		}
		if !errors.Is(rejectOpen(t, lower), ErrResourceLimit) {
			t.Fatal("expected catalog limit")
		}
		if _, err := os.Stat(first); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("partition opened before limit checks")
		}
		m := manager(t, cfg)
		got, err := m.List()
		if err != nil || !reflect.DeepEqual(list, got) {
			t.Fatal(got, err)
		}
	}
}

func TestConcurrentProduceFetch(t *testing.T) {
	a := startAPI(t, settings(t))
	c := a.dial(t)
	a.call(t, c, p.OpCreateTopic, createBody("a", 1), 0)
	var wg sync.WaitGroup
	start := make(chan struct{})
	offsets := make(chan uint64, 16)
	for range 4 {
		conn := a.dial(t)
		wg.Go(func() {
			<-start
			for range 4 {
				if err := a.codec.WriteRequest(conn, p.Request{Version: 1, Operation: p.OpProduce, Payload: produceBody(0, nil, []byte{1})}); err != nil {
					t.Error(err)
					return
				}
				r, err := a.codec.ReadResponse(conn)
				if err != nil || r.Status != 0 {
					t.Error(err, r.Status)
					return
				}
				_, off, err := p.DecodeProduceResult(r.Payload)
				if err != nil {
					t.Error(err)
					return
				}
				offsets <- off
			}
		})
	}
	close(start)
	for range 8 {
		next, rs, err := p.DecodeFetchResult(a.call(t, c, p.OpFetch, fetchBody(0, 0, 16, 4096), 0))
		if err != nil || next != uint64(len(rs)) {
			t.Fatal(next, err)
		}
	}
	wg.Wait()
	close(offsets)
	seen := map[uint64]bool{}
	for off := range offsets {
		seen[off] = true
	}
	for i := range uint64(16) {
		if !seen[i] {
			t.Fatal("missing offset", i)
		}
	}
}

func TestActiveBrokerShutdown(t *testing.T) {
	cfg := settings(t)
	m := manager(t, cfg)
	must(t, m.Create("a", 1))
	entered := make(chan struct{})
	s, err := server.New(cfg, func(ctx context.Context, r p.Request, alloc func(int) ([]byte, error)) (p.Status, error) {
		return m.Handle(ctx, r, func(n int) ([]byte, error) {
			b, err := alloc(n)
			close(entered)
			<-ctx.Done()
			return b, err
		})
	})
	must(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	defer s.Shutdown()
	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 3*time.Second)
	must(t, err)
	defer conn.Close()
	must(t, (p.Codec{MaxRequestSize: 100}).WriteRequest(conn, p.Request{Version: 1, Operation: p.OpProduce, Payload: produceBody(0, nil, nil)}))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler never reserved reply")
	}
	s.Shutdown()
	must(t, <-done)
	off, err := partition(t, m, "a", 0).NextOffset()
	if err != nil || off != 0 {
		t.Fatal(off, err)
	}
}
