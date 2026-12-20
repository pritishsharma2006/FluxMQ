# Using the FluxMQ clients

[Quick start and examples](../README.md) · [Protocol and statuses](protocol.md) · [Offset storage](architecture.md#offset-storage-and-recovery)

## Command-line client

Run the binaries from the checkout root. Use `./fluxctl.exe` on Windows and
`./fluxctl` on Linux. Each invocation makes one SDK call and closes the
connection. Put the command before its flags. Use `./fluxctl help fetch`
to inspect a command.

Every command accepts the following options.

| Flag | Default and meaning |
|---|---|
| `--addr HOST:PORT` | Explicit flag wins over nonempty `FLUXMQ_ADDR`, then `127.0.0.1:7101` |
| `--dial-timeout DURATION` | 5s to connect |
| `--request-timeout DURATION` | 10s for the exchange |

Use positive Go durations such as `500ms` or `3s`. Ctrl+C cancels the operation.

Topic names and required arguments are described in command help. The
following options control routing and request size.

- Produce defaults to automatic partition selection. An omitted key routes to
  partition 0. A supplied key uses the broker's hash, including `--key=`
  for an empty key. Use `--value=` for a required but empty value. Input
  comes from command arguments, subject to shell and OS length and encoding
  limits. The SDK permits 64 KiB keys and 1 MiB values.
- Fetch defaults to `--max-records 10` (1–1024) and `--max-bytes 4194304`
  (positive u32, capped at 4 MiB by the SDK). The byte limit covers the whole
  binary response frame. JSON output may be larger.

Use unsigned decimal numbers. Topic creation takes 1–64 partitions. IDs
are zero-based and offsets are u64. Fetch never polls or commits automatically.

### Output and failures

Each successful command writes one JSON line to stdout. List returns a
name-sorted array (`[]` when empty). Produce returns `Partition` and `Offset`.
Fetch returns `Records` and `NextOffset`. Each record has an `Offset`,
`TimestampMS` in Unix milliseconds, and base64 `Key` and `Value` strings.
An absent key is JSON `null`. Empty byte strings encode as `""`. This keeps
arbitrary binary data and terminal control sequences out of the display.
An empty fetch succeeds with an empty array. Commit returns `NextOffset`.
Get returns `{"Found":false,"NextOffset":0}` for missing state and
`{"Found":true,"NextOffset":0}` for an explicit zero.

Diagnostics go to stderr and include the broker status when available.

| Exit | Meaning |
|---|---|
| 0 | Success or requested help |
| 1 | Broker, connection, output or cleanup failure |
| 2 | Invalid command, arguments or client configuration |
| 3 | Uncertain mutation outcome |

**Exit 3 means CreateTopic, Produce or CommitOffset may have succeeded.**
Check the relevant topic, messages or committed position before retrying.
Blind retries can duplicate records or overwrite progress. Output failures
after acknowledgement leave the broker mutation in effect. The CLI never
retries an uncertain mutation or batches requests.

## Manual consumption

Each case-sensitive consumer identity has a separate **next offset to fetch**
per topic and partition. Use 1–64 ASCII bytes matching
`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`. Identities are labels shared across
connections. Anyone with broker access can update one. There is no membership,
partition assignment or exclusive ownership. Coordinate writers yourself.
The last successful commit wins, including backward commits for replay.
Both topic and partition must exist. Commit any position from zero through
the current log end inclusive. Produce and Fetch never change this state.

1. Call GetCommittedOffset. If missing, explicitly choose a start (usually zero).
2. Fetch from that position and process records in order.
3. Commit the next offset after the successfully processed contiguous prefix.
   Use the batch's NextOffset only when the whole batch succeeded.

For at-least-once processing, complete each side effect before committing.
A crash in between can repeat work, so make side effects idempotent.
Committing first can skip unprocessed records. There is no transaction
between your application and the broker. After an uncertain commit,
reconnect and check the stored position before deciding how to resume.

## Failover

Use 1–16 distinct client addresses from one trusted cluster. They override
`Config.Address`. Connections open lazily, with one active at a time.
An operation starts at the last usable address and dials each address at most once.
A safe failure on a cached socket leaves that address eligible for a fresh
dial after the other endpoints.
The caller deadline and request timeout cover the queue, dials and all attempts.
Dials and reads share remaining time across remaining addresses. A mutation
can use the full remaining time. Elections can outlast this budget.

A connection failure before any request byte, or a validated NotLeader or
NotReady rejection, allows another attempt. Reads can also retry a broken
exchange. Invalid replies stop the operation. After possible submission,
lost replies, partial sends and storage, internal or consensus uncertainty
errors return `client.ErrUncertain` for all three mutations. Inspect state
before deciding how to proceed. There is no exactly-once guarantee.

For the CLI, pass a comma-separated list of client endpoints in `--addr`
or `FLUXMQ_ADDR`. With the SDK pass each client endpoint separately to
`client.NewFailover`. Use the client ports in the
[cluster example](../README.md#three-node-raft-cluster). Never mix endpoints
from different clusters.

## Go SDK

### SDK reference

```go
func DefaultConfig() Config
func Dial(ctx context.Context, cfg Config) (*Client, error)
func NewFailover(cfg Config, addresses ...string) (*Client, error)
func (c *Client) Close() error
func (c *Client) CreateTopic(ctx context.Context, name string, partitions uint16) error
func (c *Client) ListTopics(ctx context.Context) ([]Topic, error)
func (c *Client) CommitOffset(ctx context.Context, consumer, topic string, partition uint16, nextOffset uint64) error
func (c *Client) GetCommittedOffset(ctx context.Context, consumer, topic string, partition uint16) (offset uint64, found bool, err error)
func (c *Client) Produce(ctx context.Context, topic string, partition uint16, key, value []byte) (ProduceResult, error)
func (c *Client) Fetch(ctx context.Context, f FetchRequest) (FetchResult, error)
```

- Start with `DefaultConfig()`. The address is `127.0.0.1:7101`, dial timeout
  5 seconds, and request timeout 10 seconds including waiting for the connection.
  `MaxRequestSize`, `MaxResponseSize`, `MaxKeySize` and `MaxValueSize` default
  to 2 MiB, 4 MiB, 64 KiB and 1 MiB. Match custom broker limits explicitly.
  Sizes are bytes. The earlier of the caller and SDK deadlines applies.
- One client owns at most one active TCP connection. Concurrent operations serialize
  through response validation. Use separate clients for parallel exchanges.
  IDs start at 1 and wrap from the largest uint64 to 0. Only one is in flight.
  Closing is safe to repeat and interrupts I/O. Cancellation before sending
  leaves the connection available. A failed exchange retires it on transport
  or protocol errors. A validated reply wins a race with cancellation.
- `Topic` contains Name and Partitions. `ProduceResult` contains Partition and
  Offset. Supply a zero-based partition or `client.AutoPartition`. Pass nil for
  an absent key and `[]byte{}` for a present-empty one. The broker chooses
  automatic routing, timestamps and offsets. Keep inputs unchanged until return.
- `FetchResult` contains Records and NextOffset. Each `Record` contains Offset,
  TimestampMS, Key and Value. Use NextOffset in the next explicit Fetch.
  MaxBytes is capped at the client's response limit. The SDK keeps no consumer
  position. Returned data survives later operations and Close. A retained slice
  can keep its whole response buffer alive. Copy small fields for long-term use.
  Each client bounds frames independently. Allow for slice growth, decoded
  descriptors, caller-retained results and other clients outside the broker's
  aggregate frame budget.
- Use `errors.Is` with `ErrConfig`, `ErrInvalidArgument`, `ErrClosed`,
  `ErrConnection`, `ErrProtocol`, `context.Canceled` or `context.DeadlineExceeded`.
  Use `errors.As` with `*client.BrokerError` for a validated status (see [protocol](protocol.md)).
  Such replies keep the connection usable. A rejected duplicate has status
  `client.StatusTopicExists`.
- **Check `client.ErrUncertain` first for Produce, CreateTopic and CommitOffset.** Before any
  bytes are written these operations can fail without changing broker state.
  Once any bytes are sent, a missing or invalid reply leaves the outcome
  uncertain. Storage, consensus uncertainty or internal failure replies also carry this marker
  because writes or publication may already have occurred. A successful
  Produce acknowledges a synchronized append and, in Raft mode, quorum commitment. With `Dial`, reconnect explicitly after a broken connection.
  `NewFailover` follows the bounded retry rules above.

### Resume after restart

Run this example against the standalone quick start, using a fresh topic
called `payments`. Save it as `resume.go` in the parent directory of
the checkout. From the FluxMQ root run `go run ../resume.go`. The default
client address is used unless `FLUXMQ_ADDR` contains a single broker address.
Run twice with a restart between runs to observe the saved position.

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "log"
    "os"
    "time"

    "github.com/pritishsharma2006/FluxMQ/client"
)

func main() {
    if err := run(); err != nil {
        if errors.Is(err, client.ErrUncertain) {
            log.Print("Mutation may have succeeded. Check broker state before retrying.")
        }
        log.Fatal(err)
    }
}

func run() error {
    cfg := client.DefaultConfig()
    if addr := os.Getenv("FLUXMQ_ADDR"); addr != "" {
        cfg.Address = addr
    }
    cfg.RequestTimeout = 5 * time.Second
    ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
    defer cancel()

    c, err := client.Dial(ctx, cfg)
    if err != nil {
        return err
    }
    defer c.Close()

    err = c.CreateTopic(ctx, "payments", 2)
    var brokerErr *client.BrokerError
    if err != nil && (!errors.As(err, &brokerErr) || brokerErr.Status != client.StatusTopicExists) {
        return err
    }
    topics, err := c.ListTopics(ctx)
    if err != nil {
        return err
    }
    fmt.Println("topics", topics)

    ack, err := c.Produce(ctx, "payments", client.AutoPartition, []byte("a"), []byte("paid"))
    if err != nil {
        return err
    }
    const consumer = "payment-service"
    start, found, err := c.GetCommittedOffset(ctx, consumer, "payments", ack.Partition)
    if err != nil {
        return err
    }
    if !found {
        start = 0
    }
    fmt.Println("resume", start, "found", found)
    batch, err := c.Fetch(ctx, client.FetchRequest{
        Topic: "payments", Partition: ack.Partition, Offset: start,
        MaxRecords: 1, MaxBytes: 4096,
    })
    if err != nil {
        return err
    }
    if len(batch.Records) != 1 {
        return errors.New("expected one record")
    }
    record := batch.Records[0]
    if _, err := fmt.Printf("partition %d offset %d value %s next %d\n",
        ack.Partition, record.Offset, record.Value, batch.NextOffset); err != nil {
        return err
    }
    return c.CommitOffset(ctx, consumer, "payments", ack.Partition, batch.NextOffset)
}
```
