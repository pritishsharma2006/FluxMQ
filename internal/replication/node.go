package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

const (
	MaxPending      = 32
	proposalTimeout = 5 * time.Second
)

var (
	ErrBusy      = errors.New("pending proposal limit reached")
	ErrUncertain = errors.New("proposal outcome uncertain")
)

// Node owns only consensus resources. The verification path is internal.
type Node struct {
	r         *raft.Raft
	transport *raft.NetworkTransport
	db        *store
	fsm       *verifier
	pending   chan struct{}
	mu        sync.Mutex
	stopping  chan struct{}
	workers   sync.WaitGroup
	once      sync.Once
	closeErr  error
}

// Open never opens the standalone broker. Bind before claiming a new root
// so a listener conflict cannot consume bootstrap authorization.
func Open(cfg config.Config) (*Node, error) {
	return open(cfg, raft.DefaultConfig(), nil)
}

func open(cfg config.Config, rc *raft.Config, output io.Writer) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Mode != "raft" {
		return nil, errors.New("Raft requires -mode raft")
	}
	members, err := cfg.Voters()
	if err != nil {
		return nil, err
	}
	var peers raft.Configuration
	var bind string
	identity := "raft-v1\n" + cfg.BrokerID + "\n"
	for _, v := range members {
		identity += v.ID + "=" + v.Address + "\n"
		peers.Servers = append(peers.Servers, raft.Server{ID: raft.ServerID(v.ID), Address: raft.ServerAddress(v.Address), Suffrage: raft.Voter})
		if v.ID == cfg.BrokerID {
			bind = v.Address
		}
	}
	rc.LocalID = raft.ServerID(cfg.BrokerID)
	rc.SnapshotThreshold = math.MaxUint64
	rc.LogLevel = "INFO"
	rc.LogOutput = output
	if err := raft.ValidateConfig(rc); err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", bind)
	if err != nil {
		return nil, fmt.Errorf("bind Raft: %w", err)
	}
	fresh, err := config.ClaimDirectory(cfg.DataDir, identity)
	if err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	if cfg.Bootstrap && !fresh {
		return nil, errors.Join(raft.ErrCantBootstrap, listener.Close())
	}
	db, err := openStore(cfg.DataDir, identity, fresh, peers)
	if err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	trans := raft.NewNetworkTransport(&streams{Listener: listener, active: make(map[*inbound]struct{})}, 3, 2*time.Second, output)
	n := &Node{transport: trans, db: db, fsm: newVerifier(), pending: make(chan struct{}, MaxPending), stopping: make(chan struct{})}
	existing, err := raft.HasExistingState(db, db, noSnapshots{})
	if err == nil && cfg.Bootstrap {
		if existing {
			err = raft.ErrCantBootstrap
		} else {
			err = raft.BootstrapCluster(rc, db, db, noSnapshots{}, trans, peers)
		}
	}
	// Publish identity last. Interrupted initialization fails closed on reopen.
	if err == nil && fresh {
		err = db.Set(identityKey, []byte(identity))
	}
	if err == nil {
		n.r, err = raft.NewRaft(rc, n.fsm, db, db, noSnapshots{}, trans)
	}
	if err != nil {
		return nil, errors.Join(err, n.Close())
	}
	return n, nil
}

func (n *Node) Failed() <-chan struct{} { return n.fsm.failed }
func (n *Node) Status() (Result, error) { return n.fsm.status() }
func (n *Node) Leader() string          { _, id := n.r.LeaderWithID(); return string(id) }
func (n *Node) LastIndex() uint64       { return n.r.LastIndex() }

type outcome struct {
	result Result
	err    error
}

// Propose is for in-process consensus verification only. Apply's timeout
// bounds enqueue, not commitment. The slot remains charged after caller
// cancellation until the actual future resolves.
func (n *Node) Propose(ctx context.Context, data []byte) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if _, err := decode(data); err != nil {
		return Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, proposalTimeout)
	defer cancel()
	n.mu.Lock()
	select {
	case <-n.stopping:
		n.mu.Unlock()
		return Result{}, raft.ErrRaftShutdown
	default:
	}
	select {
	case <-n.Failed():
		n.mu.Unlock()
		_, err := n.Status()
		return Result{}, err
	default:
	}
	if n.r.State() != raft.Leader {
		n.mu.Unlock()
		return Result{}, raft.ErrNotLeader
	}
	select {
	case n.pending <- struct{}{}:
	default:
		n.mu.Unlock()
		return Result{}, ErrBusy
	}
	n.workers.Add(1)
	n.mu.Unlock()

	reply := make(chan outcome, 1)
	input := slices.Clone(data)
	go func() {
		defer n.workers.Done()
		defer func() { <-n.pending }()
		if err := ctx.Err(); err != nil {
			reply <- outcome{err: err}
			return
		}
		deadline, _ := ctx.Deadline()
		wait := time.Until(deadline)
		if wait <= 0 {
			reply <- outcome{err: context.DeadlineExceeded}
			return
		}
		future := n.r.Apply(input, wait)
		if err := future.Error(); err != nil {
			if !errors.Is(err, raft.ErrNotLeader) && !errors.Is(err, raft.ErrEnqueueTimeout) {
				err = errors.Join(ErrUncertain, err)
			}
			reply <- outcome{err: err}
			return
		}
		switch v := future.Response().(type) {
		case error:
			reply <- outcome{err: v}
		case Result:
			if v.Index != future.Index() {
				reply <- outcome{err: errors.Join(ErrUncertain, errors.New("application index mismatch"))}
				return
			}
			reply <- outcome{result: v}
		default:
			reply <- outcome{err: errors.Join(ErrUncertain, errors.New("missing application result"))}
		}
	}()
	select {
	case <-ctx.Done():
		return Result{}, errors.Join(ErrUncertain, ctx.Err())
	case <-n.stopping:
		return Result{}, errors.Join(ErrUncertain, raft.ErrRaftShutdown)
	case out := <-reply:
		select {
		case <-n.Failed():
			_, err := n.Status()
			return Result{}, err
		default:
		}
		return out.result, out.err
	}
}

func (n *Node) Close() error {
	n.once.Do(func() {
		n.mu.Lock()
		close(n.stopping)
		n.mu.Unlock()
		// Drain admitted futures while Raft can still finish applying committed
		// entries or step down on loss of its lease.
		n.workers.Wait()
		if n.r != nil {
			n.closeErr = n.r.Shutdown().Error() // waits, then closes the transport
		} else {
			n.closeErr = n.transport.Close()
		}
		n.transport.CloseStreams()
		n.closeErr = errors.Join(n.closeErr, n.db.Close())
	})
	return n.closeErr
}
