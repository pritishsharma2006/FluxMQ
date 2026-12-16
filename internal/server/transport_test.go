package server

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// Observe the real socket write, including its error, without relying on how
// much data the peer's kernel delivers after a timed-out connection closes.
type writeProbe struct {
	net.Conn
	started chan struct{}
	result  chan error
}

func (p *writeProbe) Write(b []byte) (int, error) {
	if len(b) == protocol.ResponseHeaderSize {
		return p.Conn.Write(b)
	}
	// Windows loopback can queue a single large send even with a small
	// SO_SNDBUF. Split it into socket writes under the same deadline.
	close(p.started)
	for n := 0; n < len(b); {
		written, err := p.Conn.Write(b[n:min(n+4096, len(b))])
		n += written
		if err != nil {
			p.result <- err
			return n, err
		}
	}
	p.result <- nil
	return len(b), nil
}

type probeListener struct {
	net.Listener
	started chan struct{}
	result  chan error
}

func (l probeListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if err := c.(*net.TCPConn).SetWriteBuffer(4096); err != nil {
		c.Close()
		return nil, err
	}
	return &writeProbe{c, l.started, l.result}, nil
}

func TestBlockedResponse(t *testing.T) {
	for _, action := range []string{"timeout", "disconnect", "shutdown"} {
		t.Run(action, func(t *testing.T) {
			cfg := defaults()
			if action == "timeout" {
				cfg.WriteTimeout = 250 * time.Millisecond
			}
			s, err := New(cfg, func(_ context.Context, r protocol.Request, alloc func(int) ([]byte, error)) (protocol.Status, error) {
				_, err := alloc(int(cfg.MaxResponseSize) - protocol.ResponseHeaderSize)
				return 0, err
			})
			if err != nil {
				t.Fatal(err)
			}
			ln := probeListener{listen(t), make(chan struct{}), make(chan error, 1)}
			done := make(chan error, 1)
			go func() { done <- s.Serve(ln) }()
			defer func() {
				s.Shutdown()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			c := dial(t, ln.Addr().String()).(*net.TCPConn)
			if err := c.SetReadBuffer(1024); err != nil {
				t.Fatal(err)
			}
			send(t, s, c, 1)
			select {
			case <-ln.started:
			case <-time.After(wait):
				t.Fatal("payload write never started")
			}
			state(t, s, 1, cfg.MaxResponseSize+19)
			switch action {
			case "disconnect":
				c.SetLinger(0)
				c.Close()
			case "shutdown":
				s.Shutdown()
			}
			select {
			case err := <-ln.result:
				if err == nil {
					t.Fatal("unexpected complete write")
				}
				var ne net.Error
				if action == "timeout" && (!errors.As(err, &ne) || !ne.Timeout()) {
					t.Fatalf("expected write timeout: %v", err)
				}
			case <-time.After(wait):
				t.Fatal("blocked write did not terminate")
			}
			state(t, s, 0, 0)
		})
	}
}

// Delay returning an already accepted socket until Shutdown closes the listener.
type gatedListener struct {
	net.Listener
	accepted chan struct{}
	stopped  chan struct{}
}

func (l gatedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		close(l.accepted)
		<-l.stopped
	}
	return c, err
}
func (l gatedListener) Close() error {
	err := l.Listener.Close()
	close(l.stopped)
	return err
}

func TestAcceptRacingShutdown(t *testing.T) {
	s, _ := New(defaults(), echo)
	ln := gatedListener{listen(t), make(chan struct{}), make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	defer s.Shutdown()
	c := dial(t, ln.Addr().String())
	select {
	case <-ln.accepted:
	case <-time.After(wait):
		t.Fatal("accept timeout")
	}
	s.Shutdown()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	closed(t, c)
	state(t, s, 0, 0)
}

func TestShutdownBeforeServe(t *testing.T) {
	s, _ := New(defaults(), echo)
	s.Shutdown()
	if err := s.Serve(listen(t)); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	s.Shutdown()
}
