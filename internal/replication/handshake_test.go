package replication

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// Simulate a broken writer that returns a short count without an error.
type shortHello struct {
	net.Conn
	written int
}

func (c shortHello) Write([]byte) (int, error) { return c.written, nil }

type onePeer struct {
	net.Listener
	peer net.Conn
}

func (l *onePeer) Accept() (net.Conn, error) {
	if l.peer == nil {
		return nil, net.ErrClosed
	}
	c := l.peer
	l.peer = nil
	return c, nil
}

func TestShortHandshake(t *testing.T) {
	for _, written := range []int{0, 1, 36} {
		a, b := net.Pipe()
		defer b.Close()
		c := shortHello{a, written}
		if err := (compatibility{}).exchange(c, "", time.Now().Add(time.Second)); !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(written, err)
		}
		s := &streams{Listener: &onePeer{peer: c}, active: make(map[*peerConn]struct{})}
		if accepted, err := s.Accept(); accepted != nil || !errors.Is(err, net.ErrClosed) || len(s.active) != 0 {
			t.Fatal(accepted, err)
		}
		var buf [1]byte
		if _, err := b.Read(buf[:]); !errors.Is(err, io.EOF) {
			t.Fatal("short handshake left peer open", err)
		}
	}
}

func TestOutboundHandshake(t *testing.T) {
	for _, name := range []string{"wrong voter", "bad digest", "truncated", "compatible"} {
		t.Run(name, func(t *testing.T) {
			peer, err := net.Listen("tcp", "127.0.0.1:0")
			check(t, err)
			defer peer.Close()
			local, err := net.Listen("tcp", "127.0.0.1:0")
			check(t, err)
			defer local.Close()
			address := raft.ServerAddress(peer.Addr().String())
			s := &streams{Listener: local, active: make(map[*peerConn]struct{})}
			s.peers[1] = address
			done := make(chan error, 1)
			go func() {
				c, err := peer.Accept()
				if err != nil {
					done <- err
					return
				}
				defer c.Close()
				if err = c.SetDeadline(time.Now().Add(4 * time.Second)); err != nil {
					done <- err
					return
				}
				var hello [37]byte
				if _, err = io.ReadFull(c, hello[:]); err != nil {
					done <- err
					return
				}
				hello[36] = 1
				size := len(hello)
				switch name {
				case "wrong voter":
					hello[36] = 2
				case "bad digest":
					hello[4] ^= 1
				case "truncated":
					size--
				}
				if _, err = c.Write(hello[:size]); err != nil {
					done <- err
					return
				}
				if size < len(hello) {
					if err = c.(*net.TCPConn).CloseWrite(); err != nil {
						done <- err
						return
					}
				}
				_, err = c.Read(hello[:])
				done <- err
			}()
			conn, err := s.Dial(address, 2*time.Second)
			if name == "compatible" {
				check(t, err)
				if len(s.active) != 1 {
					t.Fatal("untracked outbound connection")
				}
				check(t, s.Close())
				check(t, conn.Close())
				if _, err = s.Dial(address, time.Second); !errors.Is(err, net.ErrClosed) {
					t.Fatal(err)
				}
			} else if err == nil || conn != nil || len(s.active) != 0 {
				t.Fatal("failed exchange escaped", err)
			}
			select {
			case err := <-done:
				if !errors.Is(err, io.EOF) {
					t.Fatal("expected remote closure", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("peer left open")
			}
		})
	}
}
