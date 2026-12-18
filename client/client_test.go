package client

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	p "github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

const testWait = 4 * time.Second

var codec = p.Codec{MaxRequestSize: 2 << 20, MaxResponseSize: 4 << 20}

func check(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestConfigAndDial(t *testing.T) {
	d := DefaultConfig()
	if d != (Config{"127.0.0.1:7101", 5 * time.Second, 10 * time.Second, 2 << 20, 4 << 20, 64 << 10, 1 << 20}) {
		t.Fatal(d)
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.Address = ":1" }, func(c *Config) { c.Address = "localhost:0" }, func(c *Config) { c.Address = "bad port:80" },
		func(c *Config) { c.Address = "localhost:65536" }, func(c *Config) { c.DialTimeout = 0 }, func(c *Config) { c.RequestTimeout = -1 },
		func(c *Config) { c.MaxRequestSize = 15 }, func(c *Config) { c.MaxResponseSize = 17 },
		func(c *Config) { c.MaxResponseSize = math.MaxUint32 + 1 }, func(c *Config) { c.MaxKeySize = 0 }, func(c *Config) { c.MaxValueSize = -1 },
	} {
		cfg := d
		change(&cfg)
		c, err := Dial(t.Context(), cfg)
		if c != nil {
			c.Close()
			t.Fatal("dialed invalid config")
		}
		check(t, err, ErrConfig)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Dial(ctx, d)
	check(t, err, context.Canceled)
	ctx, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	_, err = Dial(ctx, d)
	check(t, err, context.DeadlineExceeded)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err, nil)
	d.Address = ln.Addr().String()
	ln.Close()
	_, err = Dial(t.Context(), d)
	check(t, err, ErrConnection)
}

// Every scripted peer is joined at cleanup and has a finite I/O deadline.
func pipeClient(t *testing.T, cfg Config, script func(net.Conn)) *Client {
	t.Helper()
	conn, peer := net.Pipe()
	c := newClient(cfg, conn)
	check(t, peer.SetDeadline(time.Now().Add(testWait)), nil)
	done := make(chan struct{})
	go func() { defer close(done); defer peer.Close(); script(peer) }()
	t.Cleanup(func() {
		c.Close()
		peer.Close()
		select {
		case <-done:
		case <-time.After(testWait):
			t.Error("peer leaked")
		}
	})
	return c
}

func reply(r p.Request, b []byte) p.Response {
	return p.Response{Version: p.Version, Operation: r.Operation, CorrelationID: r.CorrelationID, Payload: b}
}

func TestArgumentsAndClose(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxRequestSize = 32
	cfg.MaxKeySize, cfg.MaxValueSize = 2, 4
	c := pipeClient(t, cfg, func(peer net.Conn) {
		r, err := codec.ReadRequest(peer)
		if err != nil || r.Operation != p.OpListTopics || r.CorrelationID != 1 {
			t.Error("unexpected first request", r, err)
			return
		}
		if err := codec.WriteResponse(peer, reply(r, []byte{0, 0})); err != nil {
			t.Error(err)
		}
	})
	ctx := t.Context()
	for _, name := range []string{"", "CON", "../a", "nul", "a.b"} {
		check(t, c.CreateTopic(ctx, name, 1), ErrInvalidArgument)
	}
	for _, n := range []uint16{0, 65} {
		check(t, c.CreateTopic(ctx, "a", n), ErrInvalidArgument)
	}
	for _, input := range []p.Produce{
		{Topic: "A"}, {Topic: "a", Partition: 64}, {Topic: "a", Key: make([]byte, 3)}, {Topic: "a", Value: make([]byte, 5)},
		{Topic: "a", Key: []byte("ab"), Value: []byte("abc")},
	} {
		_, err := c.Produce(ctx, input.Topic, input.Partition, input.Key, input.Value)
		check(t, err, ErrInvalidArgument)
	}
	for _, f := range []FetchRequest{{"a", AutoPartition, 0, 1, 100}, {"a", 0, 1, 1025, 100}, {"a", 0, 1, 0, 20}, {"a", 0, 1, 1, 0}} {
		_, err := c.Fetch(ctx, f)
		check(t, err, ErrInvalidArgument)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err := c.CreateTopic(canceled, "a", 1)
	check(t, err, context.Canceled)
	if errors.Is(err, ErrUncertain) {
		t.Fatal("canceled before write")
	}
	_, err = c.ListTopics(ctx)
	check(t, err, nil)
	check(t, c.Close(), nil)
	check(t, c.Close(), nil)
	_, err = c.ListTopics(ctx)
	check(t, err, ErrClosed)
	check(t, c.CreateTopic(ctx, "a", 1), ErrClosed)
	_, err = c.Fetch(ctx, FetchRequest{})
	check(t, err, ErrClosed)
	_, err = c.Produce(ctx, "a", 0, nil, nil)
	check(t, err, ErrClosed)
}

func TestFragmentationAndWrap(t *testing.T) {
	c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
		for _, id := range []uint64{math.MaxUint64, 0, 1} {
			req, err := codec.ReadRequest(peer)
			if err != nil || req.CorrelationID != id {
				t.Error(err, req.CorrelationID)
				return
			}
			wire, _ := codec.EncodeResponse(reply(req, []byte{0, 1, 1, 'a', 0, 2}))
			for i := range wire {
				if _, err := peer.Write(wire[i : i+1]); err != nil {
					t.Error(err)
					return
				}
			}
		}
	})
	c.id = math.MaxUint64 - 1
	for range 3 {
		ctx, cancel := context.WithCancel(t.Context())
		topics, err := c.ListTopics(ctx)
		cancel()
		if err != nil || len(topics) != 1 || topics[0] != (Topic{"a", 2}) {
			t.Fatal(topics, err)
		}
	}
}

func TestInvalidResponse(t *testing.T) {
	for _, kind := range []string{"id", "operation", "unknown", "version", "status", "length", "oversize", "truncated", "eof", "error payload", "list count", "list ordering", "trailing", "create", "ack", "partition"} {
		t.Run(kind, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.MaxResponseSize = 40
			c := pipeClient(t, cfg, func(peer net.Conn) {
				req, err := codec.ReadRequest(peer)
				if err != nil {
					t.Error(err)
					return
				}
				resp := reply(req, []byte{0, 0})
				switch kind {
				case "id":
					resp.CorrelationID++
				case "operation":
					resp.Operation = p.OpFetch
				case "error payload":
					resp.Status = p.StatusTopicExists
				case "list count":
					resp.Payload = []byte{255, 255}
				case "list ordering":
					resp.Payload = []byte{0, 2, 1, 'z', 0, 1, 1, 'a', 0, 1}
				case "trailing":
					resp.Payload = []byte{0, 0, 0}
				case "partition":
					resp.Payload = make([]byte, 10)
					resp.Payload[1] = 1
				case "eof":
					return
				}
				wire, _ := codec.EncodeResponse(resp)
				switch kind {
				case "unknown":
					wire[7] = 255
				case "version":
					wire[5] = 2
				case "status":
					wire[17] = 255
				case "length":
					wire[3] = 13
				case "oversize":
					wire = []byte{0, 0, 0, 37}
				case "truncated":
					wire = wire[:19]
				}
				peer.Write(wire)
			})
			var err error
			switch kind {
			case "create":
				err = c.CreateTopic(t.Context(), "a", 1)
			case "ack", "partition":
				var result ProduceResult
				result, err = c.Produce(t.Context(), "a", 0, nil, nil)
				if result != (ProduceResult{}) {
					t.Fatal(result)
				}
			default:
				_, err = c.ListTopics(t.Context())
			}
			if kind == "truncated" || kind == "eof" {
				check(t, err, io.ErrUnexpectedEOF)
				check(t, err, ErrConnection)
			} else {
				check(t, err, ErrProtocol)
			}
			if errors.Is(err, ErrUncertain) != (kind == "create" || kind == "ack" || kind == "partition") {
				t.Fatal(err)
			}
			_, err = c.ListTopics(t.Context())
			check(t, err, ErrClosed)
		})
	}
}

func TestInvalidRecordCollection(t *testing.T) {
	for _, kind := range []string{"count", "key", "value", "offset", "next", "budget", "corrupt", "empty next", "trailing"} {
		t.Run(kind, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.MaxKeySize, cfg.MaxValueSize = 1, 1
			f := FetchRequest{"a", 0, 5, 1, 100}
			records := []p.Message{{Offset: 5}}
			switch kind {
			case "count":
				records = append(records, p.Message{Offset: 6})
			case "key":
				records[0].Key = []byte("xx")
			case "value":
				records[0].Value = []byte("xx")
			case "offset":
				f.Offset = 4
			case "empty next":
				records = nil
				f.Offset = 0
			case "budget":
				f.MaxBytes = 51
			}
			next := uint64(5 + len(records))
			n, err := p.FetchSize(next, records)
			check(t, err, nil)
			b := make([]byte, n)
			check(t, p.PutFetch(b, next, records), nil)
			switch kind {
			case "next":
				b[7]++
			case "corrupt":
				b[len(b)-1] = 255
			case "trailing":
				b = append(b, 0)
			}
			c := pipeClient(t, cfg, func(peer net.Conn) {
				req, err := codec.ReadRequest(peer)
				if err != nil {
					t.Error(err)
					return
				}
				codec.WriteResponse(peer, reply(req, b))
			})
			result, err := c.Fetch(t.Context(), f)
			check(t, err, ErrProtocol)
			if result.Records != nil || result.NextOffset != 0 {
				t.Fatal(result)
			}
			_, err = c.ListTopics(t.Context())
			check(t, err, ErrClosed)
		})
	}
}

func TestBrokerErrors(t *testing.T) {
	c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
		for status := p.StatusInvalidRequest; status <= p.StatusConsensusUncertain; status++ {
			r, err := codec.ReadRequest(peer)
			if err != nil {
				t.Error(err)
				return
			}
			resp := reply(r, nil)
			resp.Status = status
			if err := codec.WriteResponse(peer, resp); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for status := StatusInvalidRequest; status <= StatusConsensusUncertain; status++ {
		err := c.CreateTopic(t.Context(), "a", 1)
		var be *BrokerError
		if !errors.As(err, &be) || be.Status != status || be.Error() == "" {
			t.Fatal(err)
		}
		if errors.Is(err, ErrUncertain) != (status == StatusStorageFailure || status == StatusInternalError || status == StatusConsensusUncertain) {
			t.Fatal(err)
		}
	}
}

func TestConcurrentAssociation(t *testing.T) {
	const calls = 32
	c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
		for id := 1; id <= calls; id++ {
			r, err := codec.ReadRequest(peer)
			if err != nil || r.CorrelationID != uint64(id) {
				t.Error("request", err, r.CorrelationID)
				return
			}
			input, err := p.DecodeProduce(r.Payload)
			if err != nil || len(input.Value) != 1 {
				t.Error(err)
				return
			}
			data := make([]byte, 10)
			if err := p.PutProduceResult(data, input.Partition, uint64(input.Value[0])); err != nil {
				t.Error(err)
				return
			}
			if err := codec.WriteResponse(peer, reply(r, data)); err != nil {
				t.Error(err)
				return
			}
		}
	})
	var wg sync.WaitGroup
	for i := range calls {
		wg.Go(func() {
			got, err := c.Produce(t.Context(), "a", uint16(i), nil, []byte{byte(i)})
			if err != nil || got.Offset != uint64(i) || got.Partition != uint16(i) {
				t.Error(i, got, err)
			}
		})
	}
	wg.Wait()
}
