// Package client provides single-address and bounded failover clients.
// The transport is unauthenticated TCP.
package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// Config limits include the frame headers. Start with DefaultConfig and
// adjust the limits to match the broker. All sizes are in bytes.
type Config struct {
	Address                         string
	DialTimeout, RequestTimeout     time.Duration
	MaxRequestSize, MaxResponseSize int64
	MaxKeySize, MaxValueSize        int64
}

// DefaultConfig returns loopback settings for the standalone broker.
func DefaultConfig() Config {
	return Config{
		Address:         "127.0.0.1:7101",
		DialTimeout:     5 * time.Second,
		RequestTimeout:  10 * time.Second,
		MaxRequestSize:  2 << 20,
		MaxResponseSize: 4 << 20,
		MaxKeySize:      64 << 10,
		MaxValueSize:    1 << 20,
	}
}

func (cfg Config) validate() error {
	host, port, err := net.SplitHostPort(cfg.Address)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, " \t\r\n\x00/\\") || portErr != nil || n == 0 {
		return fmt.Errorf("%w: expected host:port", ErrConfig)
	}
	if cfg.DialTimeout <= 0 || cfg.RequestTimeout <= 0 {
		return fmt.Errorf("%w: timeouts must be positive", ErrConfig)
	}
	maxFrame := min(int64(math.MaxUint32), int64(math.MaxInt))
	if cfg.MaxRequestSize < protocol.RequestHeaderSize || cfg.MaxRequestSize > maxFrame ||
		cfg.MaxResponseSize < protocol.ResponseHeaderSize || cfg.MaxResponseSize > maxFrame {
		return fmt.Errorf("%w: invalid frame size", ErrConfig)
	}
	if cfg.MaxKeySize <= 0 || cfg.MaxKeySize >= math.MaxUint32 || cfg.MaxValueSize <= 0 || cfg.MaxValueSize > math.MaxUint32 {
		return fmt.Errorf("%w: invalid key or value size", ErrConfig)
	}
	return nil
}

// Client owns one connection. Methods are safe for concurrent use. Do not
// copy a Client or use its zero value.
type Client struct {
	cfg      Config
	conn     net.Conn
	pool     *failover
	gate     chan struct{}
	closed   chan struct{}
	once     sync.Once
	closeErr error
	id       uint64 // guarded by gate
}

// Dial connects once using the earlier of the caller and configured deadlines.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", cfg.Address)
	if err != nil {
		return nil, transportError(ctx, err)
	}
	return newClient(cfg, conn), nil
}

func newClient(cfg Config, conn net.Conn) *Client {
	return &Client{cfg: cfg, conn: conn, gate: make(chan struct{}, 1), closed: make(chan struct{})}
}

// Close is idempotent. It interrupts active I/O without waiting for the gate.
func (c *Client) Close() error {
	c.once.Do(func() {
		close(c.closed)
		if c.pool != nil {
			c.closeErr = c.pool.close()
		} else {
			c.closeErr = c.conn.Close()
		}
	})
	return c.closeErr
}

func transportError(ctx context.Context, err error) error {
	cause := ctx.Err()
	var ne net.Error
	if cause == nil && errors.As(err, &ne) && ne.Timeout() {
		cause = context.DeadlineExceeded
	}
	return errors.Join(ErrConnection, cause, err)
}

// exchange holds the gate through validation, including operation-specific
// decoding. IDs start at one and wrap through zero. Only one is outstanding.
func (c *Client) exchange(ctx context.Context, op protocol.Operation, limit int64, encode func() ([]byte, error), decode func([]byte) error) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	select {
	case <-c.closed:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	case c.gate <- struct{}{}:
	}
	defer func() { <-c.gate }()
	select {
	case <-c.closed:
		return ErrClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.pool != nil {
		return c.pool.exchange(ctx, op, limit, encode, decode)
	}
	payload, err := encode()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	codec := protocol.Codec{MaxRequestSize: c.cfg.MaxRequestSize, MaxResponseSize: min(limit, c.cfg.MaxResponseSize)}
	req := protocol.Request{Version: protocol.Version, Operation: op, CorrelationID: c.id + 1, Payload: payload}
	header, err := codec.RequestHeader(req)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	finish, err := c.watch(ctx)
	if err != nil {
		return c.fail(ctx, err, false)
	}
	defer finish()
	if err := ctx.Err(); err != nil {
		return err
	}
	c.id = req.CorrelationID
	mutation := op == protocol.OpProduce || op == protocol.OpCreateTopic || op == protocol.OpCommitOffset
	sent := false
	for _, part := range [][]byte{header[:], payload} {
		if len(part) == 0 {
			continue
		}
		n, err := c.conn.Write(part)
		sent = sent || n > 0
		if err == nil && n != len(part) {
			err = io.ErrShortWrite
		}
		if err != nil {
			return c.fail(ctx, err, mutation && sent)
		}
	}
	resp, err := codec.ReadResponse(c.conn)
	if err != nil {
		if errors.Is(err, protocol.ErrInvalidLength) || errors.Is(err, protocol.ErrFrameTooLarge) ||
			errors.Is(err, protocol.ErrUnsupportedVersion) || errors.Is(err, protocol.ErrInvalidOperation) || errors.Is(err, protocol.ErrInvalidStatus) {
			return c.violation(err, mutation)
		}
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return c.fail(ctx, err, mutation)
	}
	if resp.Operation != op || resp.CorrelationID != req.CorrelationID {
		return c.violation(errors.New("response operation or correlation ID mismatch"), mutation)
	}
	if resp.Status != protocol.StatusOK {
		if len(resp.Payload) != 0 {
			return c.violation(errors.New("nonempty error payload"), mutation)
		}
		brokerErr := &BrokerError{Status: Status(resp.Status)}
		// Publication or synchronization may have failed after writing data.
		if mutation && (resp.Status == protocol.StatusStorageFailure || resp.Status == protocol.StatusInternalError || resp.Status == protocol.StatusConsensusUncertain) {
			return errors.Join(ErrUncertain, brokerErr)
		}
		return brokerErr
	}
	if err := decode(resp.Payload); err != nil {
		return c.violation(err, mutation)
	}
	return nil
}

// watch replaces any prior deadline before the first write. Join any running
// cancellation callback before releasing the gate, even if a valid response
// won the race. A stopped callback never launches a goroutine.
func (c *Client) watch(ctx context.Context) (func(), error) {
	deadline, _ := ctx.Deadline()
	if err := c.conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		if err := c.conn.SetDeadline(time.Now()); err != nil {
			c.Close()
		}
	})
	return func() {
		if !stop() {
			<-interrupted
		}
	}, nil
}

func (c *Client) fail(ctx context.Context, err error, uncertain bool) error {
	select {
	case <-c.closed:
		err = errors.Join(ErrClosed, err)
	default:
	}
	c.Close()
	err = transportError(ctx, err)
	if uncertain {
		return errors.Join(ErrUncertain, err)
	}
	return err
}

func (c *Client) violation(err error, mutation bool) error {
	c.Close()
	if mutation {
		return errors.Join(ErrUncertain, ErrProtocol, err)
	}
	return errors.Join(ErrProtocol, err)
}
