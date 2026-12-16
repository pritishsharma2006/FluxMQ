package client

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

func waitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testWait):
		t.Fatal("synchronization timeout")
	}
}
func waitError(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(testWait):
		t.Fatal("operation did not terminate")
		return nil
	}
}

func TestCancellationWaiting(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
		for i := range 2 {
			req, err := codec.ReadRequest(peer)
			if err != nil {
				t.Error(err)
				return
			}
			if i == 0 {
				close(entered)
				select {
				case <-release:
				case <-time.After(testWait):
					return
				}
			}
			if err := codec.WriteResponse(peer, reply(req, []byte{0, 0})); err != nil {
				t.Error(err)
				return
			}
		}
	})
	done := make(chan error, 1)
	go func() { _, err := c.ListTopics(t.Context()); done <- err }()
	waitSignal(t, entered)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	err := c.CreateTopic(ctx, "a", 1)
	check(t, err, context.DeadlineExceeded)
	if errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	close(release)
	check(t, waitError(t, done), nil)
	_, err = c.ListTopics(t.Context())
	check(t, err, nil)
}

func TestCancelBlockedIO(t *testing.T) {
	for _, kind := range []string{"read", "write", "close", "deadline", "timeout"} {
		t.Run(kind, func(t *testing.T) {
			entered := make(chan struct{})
			finished := make(chan struct{})
			defer close(finished)
			cfg := DefaultConfig()
			if kind == "timeout" {
				cfg.RequestTimeout = 200 * time.Millisecond
			}
			ctx, cancel := context.WithCancel(t.Context())
			if kind == "deadline" {
				cancel()
				ctx, cancel = context.WithTimeout(t.Context(), 200*time.Millisecond)
			}
			defer cancel()
			c := pipeClient(t, cfg, func(peer net.Conn) {
				if kind == "write" {
					// Read one byte of the request header and leave the write blocked.
					if _, err := io.ReadFull(peer, make([]byte, 1)); err != nil {
						t.Error(err)
						return
					}
					close(entered)
					// The peer must not unblock the write by closing on cancellation.
					select {
					case <-finished:
					case <-time.After(testWait):
						return
					}
					return
				}
				if _, err := codec.ReadRequest(peer); err != nil {
					t.Error(err)
					return
				}
				close(entered)
				var b [1]byte
				if n, err := peer.Read(b[:]); n != 0 || err == nil {
					t.Error("unexpected retry")
				}
			})
			done := make(chan error, 1)
			go func() {
				result, err := c.Produce(ctx, "a", 0, nil, []byte("v"))
				if result != (ProduceResult{}) {
					t.Error("unexpected success data")
				}
				done <- err
			}()
			waitSignal(t, entered)
			want := error(context.Canceled)
			switch kind {
			case "close":
				var wg sync.WaitGroup
				for range 4 {
					wg.Go(func() { c.Close() })
				}
				wg.Wait()
				want = ErrClosed
			case "deadline", "timeout":
				want = context.DeadlineExceeded
			default:
				cancel()
			}
			err := waitError(t, done)
			check(t, err, want)
			check(t, err, ErrUncertain)
			_, err = c.ListTopics(t.Context())
			check(t, err, ErrClosed)
		})
	}
}

// A late deadline callback races a valid reply. Hold it until the read has
// completed to exercise the join before releasing exchange ownership.
type deadlineRace struct {
	net.Conn
	started, resume, read chan struct{}
}

func (d *deadlineRace) SetDeadline(at time.Time) error {
	if !at.IsZero() && !at.After(time.Now()) {
		close(d.started)
		select {
		case <-d.resume:
		case <-time.After(testWait):
			return io.ErrClosedPipe
		}
	}
	return d.Conn.SetDeadline(at)
}
func (d *deadlineRace) Read(b []byte) (int, error) {
	n, err := d.Conn.Read(b)
	if len(b) == 2 && n == 2 {
		select {
		case <-d.read:
		default:
			close(d.read)
		}
	}
	return n, err
}

func TestCancellationCallbackRace(t *testing.T) {
	sent, respond := make(chan struct{}), make(chan struct{})
	c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
		for i := range 2 {
			req, err := codec.ReadRequest(peer)
			if err != nil {
				t.Error(err)
				return
			}
			if i == 0 {
				close(sent)
				select {
				case <-respond:
				case <-time.After(testWait):
					return
				}
			}
			if err := codec.WriteResponse(peer, reply(req, []byte{0, 0})); err != nil {
				t.Error(err)
				return
			}
		}
	})
	d := &deadlineRace{c.conn, make(chan struct{}), make(chan struct{}), make(chan struct{})}
	c.conn = d
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := c.ListTopics(ctx); done <- err }()
	waitSignal(t, sent)
	cancel()
	waitSignal(t, d.started)
	close(respond)
	waitSignal(t, d.read)
	select {
	case <-done:
		t.Fatal("released before callback returned")
	default:
	}
	close(d.resume)
	check(t, waitError(t, done), nil)
	_, err := c.ListTopics(t.Context())
	check(t, err, nil)
}

type shortConn struct {
	net.Conn
	n     int
	err   error
	calls int
}

func (c *shortConn) Write([]byte) (int, error) { c.calls++; return c.n, c.err }

func TestMutationTransmission(t *testing.T) {
	for _, tc := range []struct {
		n         int
		err, want error
	}{{0, io.ErrClosedPipe, io.ErrClosedPipe}, {1, nil, io.ErrShortWrite}, {3, io.ErrClosedPipe, io.ErrClosedPipe}} {
		conn, peer := net.Pipe()
		w := &shortConn{Conn: conn, n: tc.n, err: tc.err}
		c := newClient(DefaultConfig(), w)
		err := c.CreateTopic(t.Context(), "a", 1)
		peer.Close()
		check(t, err, tc.want)
		check(t, err, ErrConnection)
		if errors.Is(err, ErrUncertain) != (tc.n > 0) || w.calls != 1 {
			t.Fatal(err, w.calls)
		}
		check(t, c.CreateTopic(t.Context(), "a", 1), ErrClosed)
	}
	for _, create := range []bool{true, false} {
		c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
			if _, err := codec.ReadRequest(peer); err != nil {
				t.Error(err)
			}
			// Simulate the broker closing after consuming a complete mutation.
		})
		var err error
		if create {
			err = c.CreateTopic(t.Context(), "a", 1)
		} else {
			_, err = c.Produce(t.Context(), "a", 0, nil, nil)
		}
		check(t, err, ErrUncertain)
		check(t, err, io.ErrUnexpectedEOF)
		check(t, c.CreateTopic(t.Context(), "a", 1), ErrClosed)
	}
}
