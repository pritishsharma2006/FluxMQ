package broker

import (
	"context"
	"errors"
	"testing"

	"github.com/pritishsharma2006/FluxMQ/client"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
)

// Hold the final reply until the SDK has abandoned its connection.
type observedExecutor struct {
	Executor
	applied chan command.Command
	release chan struct{}
	cancel  context.CancelFunc
}

func (o *observedExecutor) Execute(ctx context.Context, c command.Command) (Result, error) {
	r, err := o.Executor.Execute(ctx, c)
	if err == nil && r.Rejection == nil {
		o.applied <- c
		if _, ok := c.(command.CommitOffset); ok {
			o.cancel()
			select {
			case <-o.release:
			case <-ctx.Done():
			}
		}
	}
	return r, err
}

func TestExecutorLostAcknowledgement(t *testing.T) {
	cfg := settings(t)
	m, err := OpenTopicManager(cfg)
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	obs := &observedExecutor{m.executor, make(chan command.Command, 3), make(chan struct{}), cancel}
	m.executor = obs
	a := serveAPI(t, cfg, m)
	dial := func(addr string) *client.Client {
		cc := client.DefaultConfig()
		cc.Address = addr
		c, err := client.Dial(t.Context(), cc)
		must(t, err)
		t.Cleanup(func() { c.Close() })
		return c
	}
	c := dial(a.addr)
	must(t, c.CreateTopic(ctx, "x", 1))
	_, err = c.Produce(ctx, "x", 0, nil, []byte("first"))
	must(t, err)
	err = c.CommitOffset(ctx, "pay", "x", 0, 1)
	close(obs.release)
	if !errors.Is(err, client.ErrUncertain) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	a.stop()
	if len(obs.applied) != 3 {
		t.Fatal("mutation bypassed executor")
	}
	if _, ok := (<-obs.applied).(command.CreateTopic); !ok {
		t.Fatal("expected CreateTopic")
	}
	p, ok := (<-obs.applied).(command.Produce)
	if !ok || p.TimestampMS == 0 {
		t.Fatal("missing explicit timestamp")
	}
	if _, ok := (<-obs.applied).(command.CommitOffset); !ok {
		t.Fatal("expected CommitOffset")
	}
	c = dial(startAPI(t, cfg).addr)
	n, found, err := c.GetCommittedOffset(t.Context(), "pay", "x", 0)
	if err != nil || !found || n != 1 {
		t.Fatal(n, found, err)
	}
	b, err := c.Fetch(t.Context(), client.FetchRequest{Topic: "x", MaxRecords: 2, MaxBytes: 1024})
	if err != nil || len(b.Records) != 1 || b.Records[0].TimestampMS != p.TimestampMS || string(b.Records[0].Value) != "first" {
		t.Fatal(b, err)
	}
}
