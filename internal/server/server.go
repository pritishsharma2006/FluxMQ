// Package server serves ordered FluxMQ exchanges over bounded TCP connections.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// Handler runs synchronously, once per request, concurrently across clients.
// Borrow the request until return. For a nonempty reply call allocate once,
// synchronously, and fill the returned exact-length slice. Never retain the
// allocator or either buffer. Observe cancellation and bound private work.
// An error discards any payload and produces an empty internal-error response.
type Handler func(ctx context.Context, req protocol.Request, allocate func(int) ([]byte, error)) (protocol.Status, error)

var ErrBudget = errors.New("frame budget exhausted")

// Server owns a single listener and all accepted connections. mu protects
// admission, shutdown and byte accounting, never network I/O or dispatch.
type Server struct {
	cfg      config.Config
	codec    protocol.Codec
	handle   Handler
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	listener net.Listener
	active   map[net.Conn]struct{}
	used     int64
	stopped  bool
	done     chan struct{}
	workers  sync.WaitGroup
}

func New(cfg config.Config, h Handler) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if h == nil {
		return nil, errors.New("missing request handler")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		cfg:    cfg,
		codec:  protocol.Codec{MaxRequestSize: cfg.MaxRequestSize, MaxResponseSize: cfg.MaxResponseSize},
		handle: h,
		ctx:    ctx,
		cancel: cancel,
		active: make(map[net.Conn]struct{}),
		done:   make(chan struct{}),
	}, nil
}

// Serve takes ownership of ln. The caller can use ln.Addr for the bound
// address. A single accept loop rejects excess clients without starting work.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.stopped || s.listener != nil {
		stopped := s.stopped
		s.mu.Unlock()
		ln.Close()
		if stopped {
			return net.ErrClosed
		}
		return errors.New("server already serving")
	}
	s.listener = ln
	s.mu.Unlock()
	defer func() {
		s.stop()
		s.workers.Wait()
		close(s.done)
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || s.ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept: %w", err)
		}
		s.mu.Lock()
		if s.stopped || len(s.active) >= s.cfg.MaxConnections {
			s.mu.Unlock()
			conn.Close()
			continue
		}
		s.active[conn] = struct{}{}
		s.mu.Unlock()
		s.workers.Go(func() { s.serveConn(conn) })
	}
}

func (s *Server) serveConn(conn net.Conn) {
	defer func() {
		conn.Close()
		s.mu.Lock()
		delete(s.active, conn)
		s.mu.Unlock()
	}()
	for s.ctx.Err() == nil {
		if err := s.exchange(conn); err != nil {
			return
		}
	}
}

// Only the accept loop waits on workers, after its last admission. Shutdown
// waits for that loop, so even an Accept racing shutdown cannot leak a slot.
func (s *Server) stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	ln := s.listener
	conns := make([]net.Conn, 0, len(s.active))
	for conn := range s.active {
		conns = append(conns, conn)
	}
	s.mu.Unlock()
	s.cancel()
	if ln == nil {
		close(s.done)
		return
	}
	ln.Close()
	for _, conn := range conns {
		conn.Close()
	}
}

// Shutdown cancels handlers, interrupts I/O and waits for all workers.
// It is safe to repeat. Call outside handlers, which must cooperate with
// cancellation. No attempt is made to drain or replay in-flight frames.
func (s *Server) Shutdown() {
	s.stop()
	<-s.done
}

// Reserve never waits for other exchanges to free memory. Subtraction
// keeps the comparison safe even with a budget of MaxInt64.
func (s *Server) reserve(n int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || n < 0 || n > s.cfg.FrameBudget-s.used {
		return false
	}
	s.used += n
	return true
}

func (s *Server) release(n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n < 0 || n > s.used {
		panic("server: invalid frame reservation release")
	}
	s.used -= n
}

// exchange charges both headers and exact payload capacities. Before
// admission only a fixed 16-byte parser scratch per connection is needed.
// No growing slices, buffered streams or second encoding copies are used.
func (s *Server) exchange(conn net.Conn) error {
	if err := conn.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeout)); err != nil {
		return err
	}
	req, n, err := s.codec.ReadRequestHeader(conn)
	if err != nil {
		return err
	}
	held := int64(n) + protocol.RequestHeaderSize + protocol.ResponseHeaderSize
	if !s.reserve(held) {
		return ErrBudget
	}
	defer func() { s.release(held) }()
	req.Payload = make([]byte, n)
	if _, err := io.ReadFull(conn, req.Payload); err != nil {
		return err
	}

	var payload []byte
	var allocErr error
	// Seal the callback at handler return so even an accidentally saved
	// allocator cannot charge new bytes after this exchange releases them.
	var allocMu sync.Mutex
	finished := false
	allocate := func(size int) ([]byte, error) {
		allocMu.Lock()
		defer allocMu.Unlock()
		if finished {
			return nil, net.ErrClosed
		}
		if allocErr != nil {
			return nil, allocErr
		}
		switch {
		case payload != nil:
			allocErr = errors.New("response already allocated")
		case size < 0 || size > math.MaxInt-protocol.ResponseHeaderSize || int64(size) > s.cfg.MaxResponseSize-protocol.ResponseHeaderSize:
			allocErr = protocol.ErrFrameTooLarge
		case !s.reserve(int64(size)):
			allocErr = ErrBudget
		default:
			held += int64(size)
			payload = make([]byte, size)
			return payload, nil
		}
		return nil, allocErr
	}
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	status, err := s.handle(ctx, req, allocate)
	allocMu.Lock()
	finished = true
	allocMu.Unlock()
	if allocErr != nil {
		return allocErr
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		status, payload = protocol.StatusInternalError, nil
	}
	// A handler may reserve a success reply before a durable operation fails.
	// Keep the reservation until return, but send only the error header.
	if status != protocol.StatusOK {
		payload = nil
	}
	if err := conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout)); err != nil {
		return err
	}
	return s.codec.WriteResponse(conn, protocol.Response{Version: req.Version, Operation: req.Operation, CorrelationID: req.CorrelationID, Status: status, Payload: payload})
}
