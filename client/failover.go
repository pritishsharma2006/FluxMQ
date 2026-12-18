package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

// NewFailover validates one to sixteen endpoints. Connections are opened
// lazily. Each operation dials an endpoint at most once, starting with the
// last usable endpoint. Check ErrUncertain before retrying any mutation.
func NewFailover(cfg Config, addresses ...string) (*Client, error) {
	if len(addresses) == 0 || len(addresses) > 16 {
		return nil, fmt.Errorf("%w: expected 1..16 endpoints", ErrConfig)
	}
	for i, a := range addresses {
		if slices.Contains(addresses[:i], a) {
			return nil, fmt.Errorf("%w: duplicate endpoint", ErrConfig)
		}
		cfg.Address = a
		if err := cfg.validate(); err != nil {
			return nil, err
		}
	}
	c := newClient(cfg, nil)
	ctx, cancel := context.WithCancel(context.Background())
	c.pool = &failover{addresses: slices.Clone(addresses), cfg: cfg, ctx: ctx, cancel: cancel}
	return c, nil
}

// The parent Client gate serializes operations. Only Close races the active
// connection, and never waits on the gate or a dial.
type failover struct {
	addresses []string
	cfg       Config
	ctx       context.Context
	cancel    context.CancelFunc
	next      int
	mu        sync.Mutex
	active    *Client
}

func (p *failover) close() error {
	p.cancel()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active != nil {
		return p.active.Close()
	}
	return nil
}

func (p *failover) exchange(parent context.Context, op protocol.Operation, limit int64, encode func() ([]byte, error), decode func([]byte) error) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(p.ctx, cancel)
	defer stop()
	deadline, _ := ctx.Deadline()
	var err error
	addressCount := len(p.addresses)
	attempts := addressCount
	for i := 0; i < attempts; i++ {
		if p.ctx.Err() != nil {
			return ErrClosed
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		p.mu.Lock()
		child := p.active
		p.mu.Unlock()
		reused := child != nil
		// Reserve time for the remaining endpoints when dialing or reading.
		share := time.Until(deadline) / time.Duration(attempts-i)
		if child == nil {
			cfg := p.cfg
			cfg.Address = p.addresses[p.next]
			dialCtx, end := context.WithTimeout(ctx, share)
			child, err = Dial(dialCtx, cfg)
			end()
			if err != nil {
				p.next = (p.next + 1) % addressCount
				continue
			}
			p.mu.Lock()
			if p.ctx.Err() != nil {
				p.mu.Unlock()
				child.Close()
				return ErrClosed
			}
			p.active = child
			p.mu.Unlock()
		}
		attempt := ctx
		var end context.CancelFunc
		if op == protocol.OpFetch || op == protocol.OpGetCommittedOffset || op == protocol.OpListTopics {
			attempt, end = context.WithTimeout(ctx, time.Until(deadline)/time.Duration(attempts-i))
		}
		err = child.exchange(attempt, op, limit, encode, decode)
		if end != nil {
			end()
		}
		if err == nil {
			return nil
		}
		var reply *BrokerError
		retry := errors.Is(err, ErrConnection) || errors.As(err, &reply) && (reply.Status == StatusNotLeader || reply.Status == StatusNotReady)
		uncertain := errors.Is(err, ErrUncertain)
		if !retry && !uncertain && !errors.Is(err, ErrProtocol) {
			return err
		}
		child.Close()
		p.mu.Lock()
		p.active = nil
		p.mu.Unlock()
		p.next = (p.next + 1) % addressCount
		// On Close or cancellation the uncertainty marker must still reach callers.
		if uncertain || !retry {
			return err
		}
		// A cached socket can belong to a previous broker process. On a
		// safe transport failure, try that address fresh after the others.
		if reused && errors.Is(err, ErrConnection) {
			attempts++
		}
	}
	if p.ctx.Err() != nil {
		return errors.Join(ErrClosed, err)
	}
	return err
}
