package server

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

const wait = 4 * time.Second

func defaults() config.Config {
	return *config.RegisterFlags(flag.NewFlagSet("server", flag.ContinueOnError))
}

func echo(_ context.Context, r protocol.Request, alloc func(int) ([]byte, error)) (protocol.Status, error) {
	b, err := alloc(len(r.Payload))
	copy(b, r.Payload)
	return protocol.StatusOK, err
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func start(t *testing.T, cfg config.Config, h Handler) (*Server, string) {
	t.Helper()
	s, err := New(cfg, h)
	if err != nil {
		t.Fatal(err)
	}
	ln := listen(t)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	t.Cleanup(func() {
		s.Shutdown()
		if err := <-done; err != nil {
			t.Error(err)
		}
		state(t, s, 0, 0)
	})
	return s, ln.Addr().String()
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, wait)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetDeadline(time.Now().Add(wait)); err != nil {
		t.Fatal(err)
	}
	return c
}

func state(t *testing.T, s *Server, clients int, used int64) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		s.mu.Lock()
		n, b := len(s.active), s.used
		s.mu.Unlock()
		if n == clients && b == used {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("clients=%d used=%d, want %d/%d", n, b, clients, used)
		}
		time.Sleep(time.Millisecond)
	}
}

func closed(t *testing.T, c net.Conn) {
	t.Helper()
	var b [1]byte
	n, err := c.Read(b[:])
	var ne net.Error
	if n != 0 || err == nil || (errors.As(err, &ne) && ne.Timeout()) {
		t.Fatalf("expected peer close, got %d, %v", n, err)
	}
}

func request(id uint64) protocol.Request {
	return protocol.Request{Version: 1, Operation: protocol.OpFetch, CorrelationID: id, Payload: []byte{0, 1, 255}}
}

func send(t *testing.T, s *Server, c net.Conn, id uint64) {
	t.Helper()
	if err := s.codec.WriteRequest(c, request(id)); err != nil {
		t.Fatal(err)
	}
}

func receive(t *testing.T, s *Server, c net.Conn, id uint64) {
	t.Helper()
	r, err := s.codec.ReadResponse(c)
	if err != nil || r.Version != 1 || r.Operation != protocol.OpFetch || r.CorrelationID != id || r.Status != protocol.StatusOK || !bytes.Equal(r.Payload, request(id).Payload) {
		t.Fatalf("reply %+v, %v", r, err)
	}
}

func TestOrderedTCP(t *testing.T) {
	s, addr := start(t, defaults(), echo)
	c := dial(t, addr)
	a, _ := s.codec.EncodeRequest(request(math.MaxUint64))
	b, _ := s.codec.EncodeRequest(request(0))
	for _, piece := range [][]byte{a[:1], a[1:9], a[9:17], append(a[17:], b...)} {
		if _, err := c.Write(piece); err != nil {
			t.Fatal(err)
		}
	}
	receive(t, s, c, math.MaxUint64)
	receive(t, s, c, 0)
	state(t, s, 1, 0)
}

func TestSlots(t *testing.T) {
	cfg := defaults()
	cfg.MaxConnections = 1
	s, addr := start(t, cfg, echo)
	c := dial(t, addr)
	send(t, s, c, 1)
	receive(t, s, c, 1)
	for range 3 {
		closed(t, dial(t, addr))
	}
	state(t, s, 1, 0)
	c.Close()
	state(t, s, 0, 0)
	c = dial(t, addr)
	send(t, s, c, 2)
	receive(t, s, c, 2)
}

func TestConcurrentBudget(t *testing.T) {
	cfg := defaults()
	// Two full exchanges exactly fit: 16+3 request and 18+3 reply each.
	cfg.FrameBudget = 80
	unblock := make(chan struct{})
	entered := make(chan int, 2)
	s, addr := start(t, cfg, func(ctx context.Context, r protocol.Request, alloc func(int) ([]byte, error)) (protocol.Status, error) {
		b, err := alloc(3)
		if err != nil {
			return 0, err
		}
		copy(b, r.Payload)
		entered <- cap(b) + cap(r.Payload)
		select {
		case <-unblock:
		case <-ctx.Done():
		}
		return 0, nil
	})
	clients := []net.Conn{dial(t, addr), dial(t, addr)}
	for i, c := range clients {
		send(t, s, c, uint64(i))
	}
	for range clients {
		select {
		case n := <-entered:
			if n != 6 {
				t.Fatal(n)
			}
		case <-time.After(wait):
			t.Fatal("handlers did not overlap")
		}
	}
	state(t, s, 2, 80)
	extra := dial(t, addr)
	send(t, s, extra, 3)
	closed(t, extra)
	state(t, s, 2, 80)
	close(unblock)
	for i, c := range clients {
		receive(t, s, c, uint64(i))
	}
	state(t, s, 2, 0)
}

func TestResponseFailure(t *testing.T) {
	for _, kind := range []string{"budget", "oversize", "error", "invalid status", "double allocation"} {
		t.Run(kind, func(t *testing.T) {
			cfg := defaults()
			cfg.FrameBudget = 39
			s, addr := start(t, cfg, func(_ context.Context, r protocol.Request, alloc func(int) ([]byte, error)) (protocol.Status, error) {
				switch kind {
				case "budget":
					if _, err := alloc(3); !errors.Is(err, ErrBudget) {
						t.Error(err)
					}
				case "oversize":
					if _, err := alloc(math.MaxInt); !errors.Is(err, protocol.ErrFrameTooLarge) {
						t.Error(err)
					}
				case "error":
					alloc(2)
					return 0, errors.New("handler error")
				case "invalid status":
					return 65535, nil
				case "double allocation":
					alloc(1)
					alloc(1)
				}
				return 0, nil
			})
			c := dial(t, addr)
			send(t, s, c, 1)
			if kind == "error" {
				r, err := s.codec.ReadResponse(c)
				if err != nil || r.Status != protocol.StatusInternalError || r.CorrelationID != 1 || len(r.Payload) != 0 {
					t.Fatal(r, err)
				}
				c.Close()
			} else {
				closed(t, c)
			}
			state(t, s, 0, 0)
		})
	}
}

func TestReservationArithmetic(t *testing.T) {
	cfg := defaults()
	cfg.FrameBudget = math.MaxInt64
	s, err := New(cfg, echo)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()
	if !s.reserve(math.MaxInt64) || s.reserve(1) || s.reserve(-1) {
		t.Fatal("budget overflow")
	}
	s.release(math.MaxInt64)
	state(t, s, 0, 0)
}

func TestInvalidFrames(t *testing.T) {
	s, addr := start(t, defaults(), func(context.Context, protocol.Request, func(int) ([]byte, error)) (protocol.Status, error) {
		t.Error("invalid request dispatched")
		return 0, nil
	})
	valid, _ := s.codec.EncodeRequest(request(0))
	version, op := bytes.Clone(valid), bytes.Clone(valid)
	version[5] = 2
	op[7] = 0
	for _, bad := range [][]byte{{0, 0, 0, 1}, {255, 255, 255, 255}, version, op, valid[:2], valid[:10], valid[:17]} {
		c := dial(t, addr)
		if _, err := c.Write(bad); err != nil {
			t.Fatal(err)
		}
		if len(bad) != 4 {
			c.(*net.TCPConn).CloseWrite()
		}
		closed(t, c)
		state(t, s, 0, 0)
	}
}

func TestExpiredAllocator(t *testing.T) {
	saved := make(chan func(int) ([]byte, error), 1)
	s, addr := start(t, defaults(), func(_ context.Context, _ protocol.Request, alloc func(int) ([]byte, error)) (protocol.Status, error) {
		saved <- alloc
		return protocol.StatusUnsupportedOperation, nil
	})
	c := dial(t, addr)
	send(t, s, c, 1)
	r, err := s.codec.ReadResponse(c)
	if err != nil || r.Status != protocol.StatusUnsupportedOperation {
		t.Fatal(r, err)
	}
	if _, err := (<-saved)(10); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	state(t, s, 1, 0)
}

func TestTricklingPayload(t *testing.T) {
	cfg := defaults()
	cfg.ReadTimeout = 200 * time.Millisecond
	s, addr := start(t, cfg, echo)
	c := dial(t, addr)
	req := request(1)
	req.Payload = make([]byte, 100)
	b, _ := s.codec.EncodeRequest(req)
	if _, err := c.Write(b[:16]); err != nil {
		t.Fatal(err)
	}
	state(t, s, 1, 134)
	// Continue sending well inside the read timeout. A sliding deadline
	// would leave the connection alive beyond the client's one-second bound.
	if err := c.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for range 50 {
			<-ticker.C
			if _, err := c.Write([]byte{1}); err != nil {
				return
			}
		}
	}()
	closed(t, c)
	c.Close()
	<-done
	state(t, s, 0, 0)
}

func TestReadDeadline(t *testing.T) {
	cfg := defaults()
	cfg.ReadTimeout = 150 * time.Millisecond
	s, addr := start(t, cfg, echo)
	b, _ := s.codec.EncodeRequest(request(1))
	for _, n := range []int{0, 2, 9, 17} {
		c := dial(t, addr)
		if n > 0 {
			if _, err := c.Write(b[:n]); err != nil {
				t.Fatal(err)
			}
		}
		if n == 17 {
			state(t, s, 1, 37)
		}
		closed(t, c)
		state(t, s, 0, 0)
	}
}

type brokenListener struct{ net.Listener }

func (b brokenListener) Accept() (net.Conn, error) { return nil, io.ErrUnexpectedEOF }

func TestListenerExit(t *testing.T) {
	if _, err := New(defaults(), nil); err == nil {
		t.Fatal("nil handler accepted")
	}
	if _, err := New(config.Config{}, echo); err == nil {
		t.Fatal("invalid config accepted")
	}
	s, _ := New(defaults(), echo)
	if err := s.Serve(brokenListener{listen(t)}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	s.Shutdown()
	s, _ = New(defaults(), echo)
	ln := listen(t)
	ln.Close()
	if err := s.Serve(ln); err != nil {
		t.Fatal(err)
	}
	s.Shutdown()
}

func TestShutdown(t *testing.T) {
	entered := make(chan struct{})
	s, addr := start(t, defaults(), func(ctx context.Context, r protocol.Request, alloc func(int) ([]byte, error)) (protocol.Status, error) {
		alloc(3)
		close(entered)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	idle, partial, active := dial(t, addr), dial(t, addr), dial(t, addr)
	b, _ := s.codec.EncodeRequest(request(1))
	if _, err := partial.Write(b[:17]); err != nil {
		t.Fatal(err)
	}
	send(t, s, active, 2)
	select {
	case <-entered:
	case <-time.After(wait):
		t.Fatal("handler did not start")
	}
	state(t, s, 3, 77)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(s.Shutdown)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(wait):
		t.Fatal("shutdown blocked")
	}
	for _, c := range []net.Conn{idle, partial, active} {
		closed(t, c)
	}
	state(t, s, 0, 0)
}
