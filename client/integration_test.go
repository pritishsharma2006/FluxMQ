package client_test

import (
	"bytes"
	"errors"
	"flag"
	"math"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

func startBroker(t *testing.T, dir string) (*client.Client, func()) {
	t.Helper()
	cfg := config.RegisterFlags(flag.NewFlagSet("integration", flag.ContinueOnError))
	cfg.DataDir = dir
	// Even two empty records cannot share a segment.
	cfg.MaxKeySize, cfg.MaxMessageSize, cfg.SegmentSize = 4, 16, 54
	cfg.MaxTopics = 2
	cfg.MaxRequestSize, cfg.MaxResponseSize = 128, 256
	m, err := broker.OpenTopicManager(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	s, err := server.New(*cfg, m.Handle)
	if err != nil {
		m.Close()
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		m.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	stop := sync.OnceFunc(func() {
		s.Shutdown()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, net.ErrClosed) {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("server did not exit")
		}
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	options := client.DefaultConfig()
	options.Address = ln.Addr().String()
	options.MaxRequestSize, options.MaxResponseSize = 128, 256
	options.MaxKeySize, options.MaxValueSize = 4, 16
	c, err := client.Dial(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c, stop
}

func TestSDKRestart(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	c, stop := startBroker(t, dir)
	status := func(err error, want client.Status) {
		t.Helper()
		var be *client.BrokerError
		if !errors.As(err, &be) || be.Status != want || errors.Is(err, client.ErrUncertain) {
			t.Fatalf("got %v, want %d", err, want)
		}
	}
	if topics, err := c.ListTopics(ctx); err != nil || len(topics) != 0 {
		t.Fatal(topics, err)
	}
	for _, name := range []string{"z", "orders"} {
		if err := c.CreateTopic(ctx, name, 2); err != nil {
			t.Fatal(err)
		}
	}
	status(c.CreateTopic(ctx, "orders", 2), client.StatusTopicExists)
	status(c.CreateTopic(ctx, "third", 1), client.StatusResourceLimit)
	want := []client.Topic{{Name: "orders", Partitions: 2}, {Name: "z", Partitions: 2}}
	if topics, err := c.ListTopics(ctx); err != nil || !reflect.DeepEqual(topics, want) {
		t.Fatal(topics, err)
	}
	fetch := func(id uint16, offset uint64, n uint16, size uint32) client.FetchResult {
		t.Helper()
		got, err := c.Fetch(ctx, client.FetchRequest{Topic: "orders", Partition: id, Offset: offset, MaxRecords: n, MaxBytes: size})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if empty := fetch(0, 0, 1, 28); len(empty.Records) != 0 || empty.NextOffset != 0 {
		t.Fatal(empty)
	}
	put := func(id uint16, key, value []byte, part uint16, off uint64) {
		t.Helper()
		result, err := c.Produce(ctx, "orders", id, key, value)
		if err != nil || result.Partition != part || result.Offset != off {
			t.Fatal(result, err)
		}
	}
	put(client.AutoPartition, nil, nil, 0, 0)
	put(client.AutoPartition, []byte{}, []byte{0, 255}, 1, 0)
	put(client.AutoPartition, []byte("a"), []byte("first"), 0, 1)
	put(client.AutoPartition, []byte("a"), []byte("second"), 0, 2)
	put(0, []byte{128, 0}, []byte{0, 255, 1}, 0, 3)
	_, err := c.Produce(ctx, "missing", 0, nil, nil)
	status(err, client.StatusTopicNotFound)
	_, err = c.Produce(ctx, "orders", 2, nil, nil)
	status(err, client.StatusInvalidPartition)
	_, err = c.Fetch(ctx, client.FetchRequest{Topic: "orders", MaxRecords: 1, MaxBytes: 51})
	status(err, client.StatusFetchTooSmall)
	_, err = c.Fetch(ctx, client.FetchRequest{Topic: "orders", Offset: math.MaxUint64, MaxRecords: 1, MaxBytes: 64})
	status(err, client.StatusOffsetOutOfRange)
	if one := fetch(0, 0, 4, 52); len(one.Records) != 1 || one.NextOffset != 1 {
		t.Fatal(one)
	}
	if two := fetch(0, 1, 2, 256); len(two.Records) != 2 || two.NextOffset != 3 {
		t.Fatal(two)
	}
	all := fetch(0, 0, 10, math.MaxUint32)
	if len(all.Records) != 4 || all.NextOffset != 4 || all.Records[0].Key != nil || len(all.Records[0].Value) != 0 {
		t.Fatal(all)
	}
	for i, r := range all.Records {
		if r.Offset != uint64(i) || r.TimestampMS <= 0 {
			t.Fatal(r)
		}
	}
	emptyKey := fetch(1, 0, 1, 54).Records[0]
	if emptyKey.Key == nil || len(emptyKey.Key) != 0 || !bytes.Equal(emptyKey.Value, []byte{0, 255}) {
		t.Fatal(emptyKey)
	}
	if end := fetch(0, 4, 1, 28); len(end.Records) != 0 || end.NextOffset != 4 {
		t.Fatal(end)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	stop()
	c, _ = startBroker(t, dir)
	after := fetch(0, 0, 10, 256)
	if !reflect.DeepEqual(all, after) || !bytes.Equal(all.Records[3].Value, []byte{0, 255, 1}) {
		t.Fatal(all, after)
	}
	after.Records[3].Value[0] = 42
	if all.Records[3].Value[0] != 0 || fetch(0, 3, 1, 256).Records[0].Value[0] != 0 {
		t.Fatal("aliased responses")
	}
	put(0, nil, []byte("again"), 0, 4)
	if got := fetch(0, 4, 1, 256); got.NextOffset != 5 || string(got.Records[0].Value) != "again" {
		t.Fatal(got)
	}
}
