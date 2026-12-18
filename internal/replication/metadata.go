package replication

import (
	"context"
	"errors"
	"net"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

// The only path to a distributed broker transition is the committed FSM callback.
func brokerTransition(m *broker.TopicManager) transition {
	return func(cmd command.Command, _ *raft.Log, _ Result) (Result, error) {
		logical, err := m.Apply(cmd)
		return Result{Logical: logical}, err
	}
}

func (n *Node) startClients(cfg config.Config) error {
	s, err := server.New(cfg, n.manager.Handle)
	if err != nil {
		return err
	}
	n.clients = s // Close also owns a server whose listener fails to bind.
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}
	n.served = make(chan struct{})
	go func() {
		n.serveErr = s.Serve(ln)
		close(n.served)
	}()
	// Never wait for shutdown from inside Raft's own application goroutine.
	go func() {
		select {
		case <-n.served:
		case <-n.Failed():
		case <-n.manager.Stopped():
		case <-n.stopping:
			return
		}
		n.Close()
	}()
	return nil
}

func (n *Node) Done() <-chan struct{} { return n.done }

// Prepare establishes readiness before the broker reserves and timestamps
// a Produce. Execute rechecks admission in case leadership changed.
func (n *Node) Prepare(ctx context.Context) error { return n.ready(ctx, false) }

func (n *Node) ready(ctx context.Context, read bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-n.stopping:
		return broker.ErrNotReady
	case <-n.Failed():
		return broker.ErrNotReady
	case <-n.manager.Stopped():
		return broker.ErrNotReady
	default:
	}
	if n.raft().State() != raft.Leader {
		return broker.ErrNotLeader
	}
	term := n.raft().CurrentTerm()
	if read || n.readyTerm.Load() != term {
		if _, err := n.submit(ctx, command.ReadFence{}); err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				return broker.ErrNotLeader
			}
			return errors.Join(broker.ErrNotReady, err)
		}
		if n.raft().State() != raft.Leader || term != n.raft().CurrentTerm() {
			return broker.ErrNotLeader
		}
		n.readyTerm.Store(term)
	}
	return nil
}

// Every read waits for its own committed fence before taking broker locks.
func (n *Node) Execute(ctx context.Context, cmd command.Command) (broker.Result, error) {
	_, read := cmd.(command.ReadFence)
	if err := n.ready(ctx, read); err != nil || read {
		return broker.Result{}, err
	}
	r, err := n.submit(ctx, cmd)
	switch {
	case err == nil:
		return r.Logical, nil
	case errors.Is(err, ErrUncertain):
		return broker.Result{}, errors.Join(broker.ErrConsensusUncertain, err)
	case err == command.ErrPartition:
		return broker.Result{Rejection: broker.ErrInvalidPartitionID}, nil
	case err == command.ErrTooLarge:
		return broker.Result{Rejection: broker.ErrResourceLimit}, nil
	case err == command.ErrInvalid, err == command.ErrType:
		return broker.Result{Rejection: err}, nil
	case err == context.Canceled, err == context.DeadlineExceeded:
		return broker.Result{}, err
	case errors.Is(err, raft.ErrNotLeader):
		return broker.Result{}, broker.ErrNotLeader
	case errors.Is(err, ErrBusy), errors.Is(err, raft.ErrEnqueueTimeout):
		return broker.Result{}, broker.ErrNotReady
	default:
		// Includes a committed entry whose local application failed.
		return broker.Result{}, errors.Join(broker.ErrConsensusUncertain, err)
	}
}
