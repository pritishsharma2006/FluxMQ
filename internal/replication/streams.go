package replication

import (
	"net"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// HashiCorp NetworkTransport owns the RPC protocol and outbound pool.
// Close accepted sockets too, including idle peers blocked in a read.
type streams struct {
	net.Listener
	mu     sync.Mutex
	active map[*inbound]struct{}
}

type inbound struct {
	net.Conn
	owner *streams
}

func (c *inbound) Close() error {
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
	return net.DialTimeout("tcp", string(address), timeout)
}
func (s *streams) Accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		c.Close()
		return nil, net.ErrClosed
	}
	conn := &inbound{c, s}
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
