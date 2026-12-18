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

var ErrUnavailable = errors.New("only metadata commands are enabled")

func metadataCommand(cmd command.Command) bool {
	switch cmd.(type) {
	case command.CreateTopic, command.ReadFence:
		return true
	default:
		return false
	}
}

// The only path to a distributed broker transition is the committed FSM callback.
func metadataTransition(m *broker.TopicManager) transition {
	return func(cmd command.Command, _ *raft.Log, _ Result) (Result, error) {
		if !metadataCommand(cmd) {
			return Result{}, ErrUnavailable
		}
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
		case <-n.stopping:
			return
		}
		n.Close()
	}()
	return nil
}

func (n *Node) Done() <-chan struct{} { return n.done }

// Execute implements broker.Executor. No manager lock is held here. A
// successful fence establishes that all preceding committed entries have
// finished application. Never reuse a fence to authorize another read.
func (n *Node) Execute(ctx context.Context, cmd command.Command) (broker.Result, error) {
	if err := ctx.Err(); err != nil {
		return broker.Result{}, err
	}
	if !metadataCommand(cmd) {
		return broker.Result{}, ErrUnavailable
	}
	select {
	case <-n.stopping:
		return broker.Result{}, broker.ErrNotReady
	case <-n.Failed():
		return broker.Result{}, broker.ErrNotReady
	default:
	}
	if n.r.State() != raft.Leader {
		return broker.Result{}, broker.ErrNotLeader
	}
	term := n.r.CurrentTerm()
	_, read := cmd.(command.ReadFence)
	if read || n.readyTerm.Load() != term {
		fence, err := entryCodec.Encode(command.ReadFence{})
		if err != nil {
			return broker.Result{}, err
		}
		if _, err = n.propose(ctx, fence); err != nil {
			// The client's mutation has not been submitted.
			if errors.Is(err, raft.ErrNotLeader) {
				return broker.Result{}, broker.ErrNotLeader
			}
			return broker.Result{}, errors.Join(broker.ErrNotReady, err)
		}
		if n.r.State() != raft.Leader || term != n.r.CurrentTerm() {
			return broker.Result{}, broker.ErrNotLeader
		}
		n.readyTerm.Store(term)
		if read {
			return broker.Result{}, nil
		}
	}
	data, err := entryCodec.Encode(cmd)
	if err != nil {
		return broker.Result{}, err
	}
	r, err := n.propose(ctx, data)
	switch {
	case err == nil:
		return r.Logical, nil
	case errors.Is(err, ErrUncertain):
		return broker.Result{}, errors.Join(broker.ErrConsensusUncertain, err)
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
