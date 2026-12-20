package integration

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

type publisher struct {
	cli     *client.Client
	value   []byte
	next    uint64
	metrics func() broker.Metrics
	nodes   []*replication.Node
}

func standalonePublisher(t testing.TB) *publisher {
	t.Helper()
	cfg := config.RegisterFlags(flag.NewFlagSet("standalone", flag.ContinueOnError))
	cfg.DataDir = t.TempDir()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	tc.Check(t, err)
	t.Cleanup(func() { ln.Close() })
	cfg.ListenAddr = ln.Addr().String()
	m, err := broker.OpenTopicManager(*cfg)
	tc.Check(t, err)
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	s, err := server.New(*cfg, m.Handle)
	tc.Check(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	t.Cleanup(func() {
		s.Shutdown()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})
	return newPublisher(t, *cfg, m.Metrics, nil)
}

func replicatedPublisher(t testing.TB) *publisher {
	t.Helper()
	cfg := tc.Configs(t)
	var nodes [3]*replication.Node
	for _, i := range []int{1, 2, 0} {
		n, err := replication.Open(cfg[i])
		tc.Check(t, err)
		nodes[i] = n
		t.Cleanup(func() {
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	leader := tc.Leader(t, nodes, 0, 1, 2)
	return newPublisher(t, cfg[leader], nodes[leader].Metrics, nodes[:])
}

func newPublisher(t testing.TB, c config.Config, metrics func() broker.Metrics, nodes []*replication.Node) *publisher {
	t.Helper()
	cli := tc.Dial(t, c)
	tc.Check(t, cli.CreateTopic(t.Context(), "orders", 1))
	p := &publisher{cli: cli, value: bytes.Repeat([]byte{0xa5}, 1024), metrics: metrics, nodes: nodes}
	p.verify(t, 0)
	return p
}

func (p *publisher) publish(ctx context.Context) error {
	ack, err := p.cli.Produce(ctx, "orders", 0, nil, p.value)
	if err != nil {
		return err
	}
	if ack.Partition != 0 || ack.Offset != p.next {
		return fmt.Errorf("unexpected acknowledgement %+v at %d", ack, p.next)
	}
	p.next++
	return nil
}

// Fetch at most the final record and one unexpected extra. All read fences
// and waiting for follower application are outside the timed publish loop.
func (p *publisher) verify(t testing.TB, want uint64) {
	t.Helper()
	if p.next != want {
		t.Fatalf("acknowledged %d, want %d", p.next, want)
	}
	start := uint64(0)
	if want > 0 {
		start = want - 1
	}
	got, err := p.cli.Fetch(t.Context(), client.FetchRequest{Topic: "orders", Offset: start, MaxRecords: 2, MaxBytes: 4096})
	tc.Check(t, err)
	if got.NextOffset != want || uint64(len(got.Records)) != want-start || (want > 0 && !bytes.Equal(got.Records[0].Value, p.value)) {
		t.Fatalf("unexpected tail at %d: count %d, next %d", start, len(got.Records), got.NextOffset)
	}
	m := p.metrics()
	retained := want * uint64(len(p.value))
	if m.Topics != 1 || m.Partitions != 1 || m.RetainedBytes != retained || m.Operations["produce"] != (broker.Counts{Success: want}) {
		t.Fatal("incorrect publish totals", m)
	}
	if len(p.nodes) == 0 {
		return
	}
	tc.Until(t, "replica payload accounting", func() bool {
		for _, n := range p.nodes {
			tc.Healthy(t, n)
			stats := n.Metrics()
			if stats.RetainedBytes != retained || stats.Topics != 1 || stats.Partitions != 1 {
				return false
			}
		}
		return true
	})
}

func measurePublish(b *testing.B, p *publisher) {
	ctx := b.Context()
	b.SetBytes(int64(len(p.value)))
	b.ReportAllocs()
	for b.Loop() {
		if err := p.publish(ctx); err != nil {
			b.Fatal(err)
		}
	}
	p.verify(b, uint64(b.N))
}

func BenchmarkStandalonePublish(b *testing.B) {
	b.Run("value=1024/tcp=loopback/clients=1/partitions=1/sync=each", func(b *testing.B) {
		measurePublish(b, standalonePublisher(b))
	})
}

func BenchmarkReplicatedPublish(b *testing.B) {
	b.Run("value=1024/tcp=loopback/clients=1/partitions=1/sync=each/quorum=2of3", func(b *testing.B) {
		measurePublish(b, replicatedPublisher(b))
	})
}

func TestBenchmarkPublish(t *testing.T) {
	for _, tcSetup := range []struct {
		name  string
		setup func(testing.TB) *publisher
	}{
		{"standalone", standalonePublisher}, {"raft", replicatedPublisher},
	} {
		t.Run(tcSetup.name, func(t *testing.T) {
			p := tcSetup.setup(t)
			for range 5 {
				tc.Check(t, p.publish(t.Context()))
			}
			p.verify(t, 5)
			tc.Check(t, p.cli.Close())
			if err := p.publish(t.Context()); err == nil || p.next != 5 {
				t.Fatal("failed publish counted", err, p.next)
			}
		})
	}
}
