package cluster

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/replication"
	tc "github.com/pritishsharma2006/FluxMQ/tests/internal/testcluster"
)

var errPartition = errors.New("voters disconnected")

// Every TCP stream has exactly one dialing end. Closing it also cuts
// replies, including heartbeats sent over connections pooled before a split.
type network struct {
	mu     sync.Mutex
	groups [3]int
	links  map[*link]struct{}
	peers  map[string]int
}

type link struct {
	net.Conn
	from, to int
	network  *network
}

func (l *link) Close() error {
	n := l.network
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.links[l]; !ok {
		return nil
	}
	delete(n.links, l)
	return l.Conn.Close()
}

func (n *network) dialer(from int) replication.DialPeer {
	return func(network, address string, timeout time.Duration) (net.Conn, error) {
		to, ok := n.peers[address]
		if !ok {
			return nil, errors.New("unknown voter")
		}
		n.mu.Lock()
		blocked := n.groups[from] != n.groups[to]
		n.mu.Unlock()
		if blocked {
			return nil, errPartition
		}
		conn, err := net.DialTimeout(network, address, timeout)
		if err != nil {
			return nil, err
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		// A split can race the TCP handshake.
		if n.groups[from] != n.groups[to] {
			conn.Close()
			return nil, errPartition
		}
		l := &link{conn, from, to, n}
		n.links[l] = struct{}{}
		return l, nil
	}
}

func (n *network) split(groups [3]int) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.groups = groups
	closed := 0
	for l := range n.links {
		if groups[l.from] != groups[l.to] {
			l.Conn.Close()
			delete(n.links, l)
			closed++
		}
	}
	return closed
}

func TestPartitionCutsPooledConnections(t *testing.T) {
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	tc.Check(t, e)
	defer ln.Close()
	addr := ln.Addr().String()
	n := network{peers: map[string]int{addr: 1}, links: make(map[*link]struct{})}
	connect := func(from int) net.Conn {
		conn, e := n.dialer(from)("tcp", addr, time.Second)
		tc.Check(t, e)
		t.Cleanup(func() { conn.Close() })
		peer, e := ln.Accept()
		tc.Check(t, e)
		t.Cleanup(func() { peer.Close() })
		tc.Check(t, peer.SetDeadline(time.Now().Add(3*time.Second)))
		return peer
	}
	old, kept := connect(0), connect(2)
	if n.split([3]int{1, 0, 0}) != 1 {
		t.Fatal("expected one interrupted link")
	}
	var b [1]byte
	if _, e = old.Read(b[:]); !errors.Is(e, io.EOF) {
		t.Fatal("existing connection survived", e)
	}
	if conn, e := n.dialer(0)("tcp", addr, time.Second); !errors.Is(e, errPartition) {
		if conn != nil {
			conn.Close()
		}
		t.Fatal(e)
	}
	// The other side of the cut still has a working link.
	for l := range n.links {
		_, e = l.Write([]byte{9})
		tc.Check(t, e)
	}
	_, e = io.ReadFull(kept, b[:])
	tc.Check(t, e)
	if b[0] != 9 {
		t.Fatal(b)
	}
	n.split([3]int{})
	connect(0)
}
