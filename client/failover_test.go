package client

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

func endpoint(t *testing.T, count *atomic.Int32, serve func(net.Conn, p.Request)) string {
	t.Helper()
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	check(t, e, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, e := ln.Accept()
		if e != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(testWait))
		r, e := codec.ReadRequest(conn)
		if e != nil {
			t.Error(e)
			return
		}
		count.Add(1)
		serve(conn, r)
	}()
	t.Cleanup(func() { ln.Close(); <-done })
	return ln.Addr().String()
}
func multi(t *testing.T, addresses ...string) *Client {
	t.Helper()
	c, e := NewFailover(DefaultConfig(), addresses...)
	check(t, e, nil)
	t.Cleanup(func() { c.Close() })
	return c
}
func accepted(conn net.Conn, r p.Request) {
	var payload []byte
	if r.Operation == p.OpListTopics {
		payload = []byte{0, 0}
	}
	codec.WriteResponse(conn, reply(r, payload))
}

func TestFailoverUncertainty(t *testing.T) {
	ctx := t.Context()
	for _, mutate := range []func(*Client) error{
		func(c *Client) error { return c.CreateTopic(ctx, "a", 1) },
		func(c *Client) error { _, e := c.Produce(ctx, "a", 0, nil, nil); return e },
		func(c *Client) error { return c.CommitOffset(ctx, "g", "a", 0, 0) },
	} {
		for _, status := range []p.Status{p.StatusOK, p.StatusStorageFailure, p.StatusConsensusUncertain, p.StatusInternalError} {
			var n atomic.Int32
			a := endpoint(t, &n, func(conn net.Conn, r p.Request) {
				if status == p.StatusOK {
					return
				} // consume request, lose acknowledgement
				resp := reply(r, nil)
				resp.Status = status
				codec.WriteResponse(conn, resp)
			})
			c := multi(t, a, endpoint(t, &n, accepted))
			check(t, mutate(c), ErrUncertain)
			if n.Load() != 1 {
				t.Fatal("mutation replay", n.Load())
			}
		}
	}
	for _, sent := range []int{0, 1} {
		var n atomic.Int32
		c := multi(t, "localhost:1", endpoint(t, &n, accepted))
		conn, peer := net.Pipe()
		w := &shortConn{Conn: conn, n: sent, err: io.ErrClosedPipe}
		c.pool.active = newClient(DefaultConfig(), w)
		err := c.CreateTopic(ctx, "a", 1)
		peer.Close()
		if w.calls != 1 || sent == 1 && (!errors.Is(err, ErrUncertain) || n.Load() != 0) || sent == 0 && (err != nil || n.Load() != 1) {
			t.Fatal(sent, w.calls, n.Load(), err)
		}
	}
}

func TestFailoverRetry(t *testing.T) {
	ctx := t.Context()
	for _, addresses := range [][]string{nil, {"bad"}, {"localhost:1", "localhost:1"}, make([]string, 17)} {
		_, e := NewFailover(DefaultConfig(), addresses...)
		check(t, e, ErrConfig)
	}
	var n atomic.Int32
	closed, e := net.Listen("tcp", "127.0.0.1:0")
	check(t, e, nil)
	unavailable := closed.Addr().String()
	a := endpoint(t, &n, func(conn net.Conn, r p.Request) {
		resp := reply(r, nil)
		resp.Status = p.StatusNotLeader
		codec.WriteResponse(conn, resp)
	})
	b := endpoint(t, &n, accepted)
	closed.Close()
	check(t, multi(t, unavailable, a, b).CreateTopic(ctx, "a", 1), nil)
	if n.Load() != 2 {
		t.Fatal(n.Load())
	}
	_, e = multi(t, endpoint(t, &n, func(net.Conn, p.Request) {}), endpoint(t, &n, accepted)).ListTopics(ctx)
	check(t, e, nil)
	if n.Load() != 4 {
		t.Fatal(n.Load())
	}
	_, e = multi(t, unavailable).ListTopics(ctx)
	check(t, e, ErrConnection)
}

func TestFailoverStaleLeaderSocket(t *testing.T) {
	var requests atomic.Int32
	leader := endpoint(t, &requests, accepted)
	follower := endpoint(t, &requests, func(conn net.Conn, r p.Request) {
		resp := reply(r, nil)
		resp.Status = p.StatusNotLeader
		codec.WriteResponse(conn, resp)
	})
	c := multi(t, leader, follower)
	stale, peer := net.Pipe()
	peer.Close()
	c.pool.active = newClient(DefaultConfig(), stale)
	_, err := c.ListTopics(t.Context())
	check(t, err, nil)
	if requests.Load() != 2 {
		t.Fatal("expected a fresh leader dial after the follower", requests.Load())
	}
}

func TestFailoverCancellation(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel", "close"} {
		var n atomic.Int32
		entered := make(chan struct{}, 2)
		block := func(conn net.Conn, r p.Request) { entered <- struct{}{}; io.Copy(io.Discard, conn) }
		c := multi(t, endpoint(t, &n, block), endpoint(t, &n, block))
		ctx, cancel := context.WithTimeout(t.Context(), 800*time.Millisecond)
		start := time.Now()
		done := make(chan error, 1)
		go func() { _, e := c.ListTopics(ctx); done <- e }()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("no request")
		}
		switch mode {
		case "close":
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() { c.Close() })
			}
			wg.Wait()
			check(t, <-done, ErrClosed)
		case "cancel":
			cancel()
			check(t, <-done, context.Canceled)
		case "deadline":
			check(t, <-done, context.DeadlineExceeded)
			if time.Since(start) > 1400*time.Millisecond || n.Load() != 2 {
				t.Fatal("deadline", n.Load())
			}
		}
		cancel()
	}
}
