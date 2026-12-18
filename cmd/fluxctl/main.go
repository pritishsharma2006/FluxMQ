// Command fluxctl performs one operation using the public FluxMQ SDK.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/pritishsharma2006/FluxMQ/client"
)

func main() {
	// Let a closed output pipe reach the writer error path on Unix.
	signal.Ignore(syscall.SIGPIPE)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, out, diag io.Writer) int {
	o, help, err := parse(args)
	if err != nil {
		fmt.Fprintln(diag, err)
		return 2
	}
	if help != "" {
		if _, err := io.WriteString(out, help); err != nil {
			fmt.Fprintln(diag, "write help:", err)
			return 1
		}
		return 0
	}
	// Dial validates the SDK configuration before touching the network.
	// The SDK bounds both phases with their own context deadlines.
	var c *client.Client
	if strings.Contains(o.cfg.Address, ",") {
		c, err = client.NewFailover(o.cfg, strings.Split(o.cfg.Address, ",")...)
	} else {
		c, err = client.Dial(ctx, o.cfg)
	}
	if err != nil {
		return failure(diag, err)
	}
	result, err := o.execute(ctx, c)
	closeErr := c.Close()
	if err != nil {
		return failure(diag, err)
	}
	data, err := json.Marshal(result)
	if err == nil {
		data = append(data, '\n')
		var n int
		n, err = out.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
	}
	if err = errors.Join(err, closeErr); err != nil {
		fmt.Fprintf(diag, "%s succeeded at broker, output or connection close failed: %v\n", o.command, err)
		return 1
	}
	return 0
}

func failure(diag io.Writer, err error) int {
	code := 1
	switch {
	case errors.Is(err, client.ErrUncertain):
		code = 3
		fmt.Fprintln(diag, "Mutation may have succeeded. Do not retry blindly. Check broker state first.")
	case errors.Is(err, client.ErrConfig), errors.Is(err, client.ErrInvalidArgument):
		code = 2
	}
	var brokerErr *client.BrokerError
	if errors.As(err, &brokerErr) {
		fmt.Fprintf(diag, "broker status %d: ", brokerErr.Status)
	}
	fmt.Fprintln(diag, err)
	return code
}

func (o options) execute(ctx context.Context, c *client.Client) (any, error) {
	id := uint16(o.partition)
	switch o.command {
	case "create-topic":
		count := uint16(o.partitions)
		err := c.CreateTopic(ctx, o.topic, count)
		return client.Topic{Name: o.topic, Partitions: count}, err
	case "list-topics":
		return c.ListTopics(ctx)
	case "produce":
		var key []byte
		if o.hasKey {
			key = []byte(o.key)
		}
		return c.Produce(ctx, o.topic, id, key, []byte(o.value))
	case "fetch":
		return c.Fetch(ctx, client.FetchRequest{Topic: o.topic, Partition: id, Offset: o.offset, MaxRecords: uint16(o.records), MaxBytes: uint32(o.maxBytes)})
	case "commit-offset":
		err := c.CommitOffset(ctx, o.consumer, o.topic, id, o.offset)
		return struct{ NextOffset uint64 }{o.offset}, err
	case "get-offset":
		n, found, err := c.GetCommittedOffset(ctx, o.consumer, o.topic, id)
		return struct {
			Found      bool
			NextOffset uint64
		}{found, n}, err
	default:
		panic("unvalidated command")
	}
}
