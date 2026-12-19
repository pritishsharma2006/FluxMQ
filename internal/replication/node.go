package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"

	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/pritishsharma2006/FluxMQ/internal/broker"
	"github.com/pritishsharma2006/FluxMQ/internal/command"
	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/server"
)

const (
	MaxPending      = 32
	MaxPendingBytes = 64 << 20
	proposalTimeout = 5 * time.Second
)

var (
	ErrBusy      = errors.New("pending proposal limit reached")
	ErrUncertain = errors.New("proposal outcome uncertain")
)

// Node owns the client service, Raft runtime and one fresh materialization.
type Node struct {
	rc           *raft.Config
	transport    *raft.NetworkTransport
	db           *store
	fsm          *machine
	manager      *broker.TopicManager
	readyTerm    atomic.Uint64
	restoring    atomic.Bool
	clients      *server.Server
	served       chan struct{}
	serveErr     error
	done         chan struct{}
	pending      chan struct{}
	pendingBytes int
	mu           sync.Mutex
	stopping     chan struct{}
	workers      sync.WaitGroup
	once         sync.Once
	closeErr     error
}

// Open starts a broker node with a fresh committed-entry target.
func Open(cfg config.Config) (*Node, error) {
	return OpenWithDialer(cfg, net.DialTimeout)
}

// DialPeer opens a Raft connection before the mandatory compatibility handshake.
type DialPeer func(network, address string, timeout time.Duration) (net.Conn, error)

// OpenWithDialer routes only outbound consensus connections through dial.
func OpenWithDialer(cfg config.Config, dial DialPeer) (*Node, error) {
	return openWithDialer(cfg, raft.DefaultConfig(), nil, nil, dial)
}

func openNode(cfg config.Config, rc *raft.Config, output io.Writer, testApply transition) (*Node, error) {
	return openWithDialer(cfg, rc, output, testApply, net.DialTimeout)
}

func openWithDialer(cfg config.Config, rc *raft.Config, output io.Writer, testApply transition, dial DialPeer) (*Node, error) {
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
	if err := safeRoot(cfg.DataDir); err != nil {
		return nil, err
	}
	codec := proposalCodec(cfg)
	if codec.MaxEncodedSize() > MaxPendingBytes {
		return nil, fmt.Errorf("%w: maximum command %d exceeds pending budget %d", ErrSize, codec.MaxEncodedSize(), MaxPendingBytes)
	}
	// Bound catch-up batches by the configured worst-case entry size.
	rc.MaxAppendEntries = min(rc.MaxAppendEntries, max(1, (4<<20)/int(codec.MaxEncodedSize())))
	purpose := "messaging-v1"
	if testApply != nil {
		purpose = "verification-v1"
	}
	compat := compatibility{digest: fingerprint(cfg, members, purpose)}
	identity := fmt.Sprintf("raft-v3\n%s\n%x\n", cfg.BrokerID, compat.digest)
	for i, v := range members {
		compat.peers[i] = raft.ServerAddress(v.Address)
		identity += v.ID + "=" + v.Address + "\n"
		peers.Servers = append(peers.Servers, raft.Server{ID: raft.ServerID(v.ID), Address: raft.ServerAddress(v.Address), Suffrage: raft.Voter})
		if v.ID == cfg.BrokerID {
			bind = v.Address
			compat.local = byte(i)
		}
	}
	rc.LocalID = raft.ServerID(cfg.BrokerID)
	rc.SnapshotThreshold = math.MaxUint64
	if testApply == nil {
		rc.SnapshotThreshold, rc.TrailingLogs, rc.SnapshotInterval = cfg.SnapshotThreshold, cfg.TrailingLogs, cfg.SnapshotInterval
	}
	rc.LogLevel = "INFO"
	if output == nil {
		output = log.Default().Writer()
	}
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
	db, err := openStore(cfg, identity, fresh, peers, codec, compat.digest, testApply == nil)
	if err != nil {
		return nil, errors.Join(err, listener.Close())
	}
	trans := raft.NewNetworkTransport(&streams{Listener: listener, compatibility: compat, dial: dial, active: make(map[*peerConn]struct{})}, 3, 2*time.Second, output)
	n := &Node{rc: rc, transport: trans, db: db, done: make(chan struct{}), pending: make(chan struct{}, MaxPending), stopping: make(chan struct{})}
	if testApply == nil {
		n.manager, err = materialize(cfg, identity, n)
		if err != nil {
			return nil, errors.Join(err, n.Close())
		}
		n.fsm = newBrokerMachine(codec, compat.digest, n.manager)
	} else {
		n.fsm = newMachine(codec, testApply)
	}
	var snapshots raft.SnapshotStore = noSnapshots{}
	var fsm raft.FSM = n.fsm
	if db.images != nil {
		db.images.fsm = n.fsm
		db.images.node = n
		snapshots = db.images
		fsm = &liveFSM{n.fsm, n, db.images}
	}
	existing, err := raft.HasExistingState(db, db, snapshots)
	if err == nil && cfg.Bootstrap {
		if existing {
			err = raft.ErrCantBootstrap
		} else {
			err = raft.BootstrapCluster(rc, db, db, snapshots, trans, peers)
		}
	}
	// Publish identity last. Interrupted initialization fails closed on reopen.
	if err == nil && fresh {
		err = db.Set(identityKey, []byte(identity))
	}
	if err == nil {
		err = n.startRaft(fsm, snapshots)
	}
	if err != nil {
		return nil, errors.Join(err, n.Close())
	}
	if n.manager != nil {
		if err := n.startClients(cfg); err != nil {
			return nil, errors.Join(err, n.Close())
		}
	}
	return n, nil
}

// The node owns the network transport across runtime replacement.
// Preserve pre-vote, but do not let a shutdown future close the listener.
type nodeTransport struct {
	raft.Transport
	raft.WithPreVote
}

func (n *Node) startRaft(fsm raft.FSM, snapshots raft.SnapshotStore) error {
	r, err := raft.NewRaft(n.rc, fsm, n.db, n.db, snapshots, nodeTransport{n.transport, n.transport})
	if err == nil {
		n.db.runtime.Store(r)
	}
	return err
}

func (n *Node) raft() *raft.Raft { return n.db.runtime.Load() }

func (n *Node) Failed() <-chan struct{} { return n.fsm.failed }
func (n *Node) Status() (Result, error) { return n.fsm.status() }
func (n *Node) Leader() string          { _, id := n.raft().LeaderWithID(); return string(id) }
func (n *Node) LastIndex() uint64       { return n.raft().LastIndex() }

type outcome struct {
	result Result
	err    error
}

// Apply's timeout bounds enqueue only. The slot remains charged after caller
// cancellation until the actual future resolves.
func (n *Node) submit(ctx context.Context, cmd command.Command) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	size, err := n.fsm.codec.EncodedSize(cmd)
	if err != nil {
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
	runtime := n.raft()
	if runtime.State() != raft.Leader {
		n.mu.Unlock()
		return Result{}, raft.ErrNotLeader
	}
	if size > MaxPendingBytes-n.pendingBytes {
		n.mu.Unlock()
		return Result{}, ErrBusy
	}
	select {
	case n.pending <- struct{}{}:
		n.pendingBytes += size
	default:
		n.mu.Unlock()
		return Result{}, ErrBusy
	}
	n.workers.Add(1)
	n.mu.Unlock()

	release := func() {
		n.mu.Lock()
		n.pendingBytes -= size
		<-n.pending
		n.mu.Unlock()
		n.workers.Done()
	}
	// Encode synchronously while the caller still owns the request frame.
	// Only this exact-size buffer crosses into the asynchronous worker.
	input, err := n.fsm.codec.Encode(cmd)
	if err != nil {
		release()
		return Result{}, err
	}
	reply := make(chan outcome, 1)
	go func() {
		defer release()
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
		future := runtime.Apply(input, wait)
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
		if n.stopping != nil {
			close(n.stopping)
		}
		n.mu.Unlock()
		if n.clients != nil {
			n.clients.Shutdown()
		}
		if n.served != nil {
			<-n.served
			if !errors.Is(n.serveErr, net.ErrClosed) {
				n.closeErr = errors.Join(n.closeErr, n.serveErr)
			}
		}
		// Cut both directions, including pooled and pipelined connections.
		// The three-voter leader must lose its lease and reject uncommitted
		// futures even if peers were answering heartbeats but not replicating.
		// Raft 1.8 can abandon queued FSM batches on Shutdown, so keep its
		// application loop alive until all admitted Apply futures resolve.
		if n.transport != nil {
			n.closeErr = errors.Join(n.closeErr, n.transport.Close())
			n.transport.CloseStreams()
		}
		n.workers.Wait()
		if n.db != nil && n.raft() != nil {
			n.closeErr = errors.Join(n.closeErr, n.raft().Shutdown().Error())
		}
		if n.db != nil {
			n.closeErr = errors.Join(n.closeErr, n.db.Close())
		}
		if n.manager != nil {
			n.closeErr = errors.Join(n.closeErr, n.manager.Close())
		}
		if n.fsm != nil && n.manager != nil {
			_, failure := n.Status()
			if failure == nil {
				failure = n.manager.Failure()
			}
			n.closeErr = errors.Join(n.closeErr, failure)
		}
		if n.done != nil {
			close(n.done)
		}
	})
	return n.closeErr
}
