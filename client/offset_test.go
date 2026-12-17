package client

import (
	"context"
	"errors"
	"net"
	"testing"

	p "github.com/pritishsharma2006/FluxMQ/internal/protocol"
)

func TestOffsetSDK(t *testing.T) {
	for _, scenario := range []string{"malformed", "correlation", "unexpected payload", "cancel", "disconnect", "storage"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := pipeClient(t, DefaultConfig(), func(peer net.Conn) {
				r, err := codec.ReadRequest(peer)
				if err != nil || r.CorrelationID != 1 {
					t.Error(r, err)
					return
				}
				resp := reply(r, nil)
				switch scenario {
				case "malformed":
					resp.Payload = []byte{0, 0, 0, 0, 0, 0, 0, 0, 1}
				case "correlation":
					resp.CorrelationID++
				case "unexpected payload":
					resp.Payload = []byte{1}
				case "cancel":
					cancel()
					var b [1]byte
					peer.Read(b[:])
					return
				case "disconnect":
					return
				case "storage":
					resp.Status = p.StatusStorageFailure
				}
				codec.WriteResponse(peer, resp)
			})
			check(t, c.CommitOffset(ctx, "", "x", 0, 0), ErrInvalidArgument)
			_, _, err := c.GetCommittedOffset(ctx, "a", "!", 0)
			check(t, err, ErrInvalidArgument)
			check(t, c.CommitOffset(ctx, "a", "x", 64, 0), ErrInvalidArgument)
			canceled, stop := context.WithCancel(ctx)
			stop()
			check(t, c.CommitOffset(canceled, "a", "x", 0, 0), context.Canceled)
			if scenario == "malformed" {
				n, found, err := c.GetCommittedOffset(ctx, "a", "x", 0)
				check(t, err, ErrProtocol)
				if found || n != 0 || errors.Is(err, ErrUncertain) {
					t.Fatal(n, found, err)
				}
				return
			}
			err = c.CommitOffset(ctx, "a", "x", 0, 0)
			check(t, err, ErrUncertain)
			switch scenario {
			case "cancel":
				check(t, err, context.Canceled)
			case "disconnect":
				check(t, err, ErrConnection)
			case "storage":
				var be *BrokerError
				if !errors.As(err, &be) || be.Status != StatusStorageFailure {
					t.Fatal(err)
				}
			default:
				check(t, err, ErrProtocol)
			}
		})
	}
}
