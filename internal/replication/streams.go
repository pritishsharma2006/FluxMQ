package replication

import (
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// HashiCorp NetworkTransport owns the RPC protocol and outbound pool.
// Track both directions so shutdown also interrupts active RPCs and handshakes.
type streams struct {
	net.Listener
	compatibility
	dial   DialPeer
	mu     sync.Mutex
	active map[*peerConn]struct{}
}

type peerConn struct {
	net.Conn
	owner *streams
}

func (c *peerConn) Close() error {
	c.owner.mu.Lock()
	// Shutdown takes ownership of every connection still in the map.
	// A handler returning from a blocked read must not close it again.
	if _, ok := c.owner.active[c]; !ok {
		c.owner.mu.Unlock()
		return nil
	}
	delete(c.owner.active, c)
	c.owner.mu.Unlock()
	return c.Conn.Close()
}

func (s *streams) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	if timeout <= 0 || timeout > 2*time.Second {
		timeout = 2 * time.Second
	}
	s.mu.Lock()
	closed := s.active == nil
	s.mu.Unlock()
	if closed {
		return nil, net.ErrClosed
	}
	deadline := time.Now().Add(timeout)
	dial := s.dial
	if dial == nil {
		dial = net.DialTimeout
	}
	raw, err := dial("tcp", string(address), timeout)
	if err != nil {
		return nil, err
	}
	c, err := s.track(raw)
	if err != nil {
		return nil, err
	}
	if err := s.exchange(c, address, deadline); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func (s *streams) Accept() (net.Conn, error) {
	for {
		c, err := s.accept()
		if err != nil {
			return nil, err
		}
		if err := s.exchange(c, "", time.Now().Add(2*time.Second)); err == nil {
			return c, nil
		}
		c.Close()
	}
}

func (s *streams) accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return s.track(c)
}

func (s *streams) track(c net.Conn) (net.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		c.Close()
		return nil, net.ErrClosed
	}
	conn := &peerConn{c, s}
	s.active[conn] = struct{}{}
	return conn, nil
}

func (s *streams) Close() error {
	err := s.Listener.Close()
	s.mu.Lock()
	active := s.active
	s.active = nil
	s.mu.Unlock()
	for c := range active {
		c.Conn.Close()
	}
	return err
}
