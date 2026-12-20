# Using the FluxMQ clients

[Independent application](#build-an-independent-go-application) · [Quick start and examples](../README.md) · [Protocol and statuses](protocol.md) · [Offset storage](architecture.md#offset-storage-and-recovery)

## Build an independent Go application

Use Go 1.25.5 or later. Start the [standalone broker](../README.md#standalone-quick-start)
on `127.0.0.1:7101`. Only the broker needs a data directory. The following
application runs in a separate directory, with no local module replacement.

In a terminal **outside the FluxMQ checkout**, create a new module. If you
already have a Go module, run just the `go get` command in it.

```sh
mkdir order-app
cd order-app
go mod init example.com/order-app
go get github.com/pritishsharma2006/FluxMQ/client@v0.1.0
```

Save the following as `main.go` in `order-app`. Run the commands below from
that directory. The example uses one topic, one partition and a single
worker per consumer identity. Each consume invocation processes at most
one event so the restart position is easy to see.

```go
package main

import (
    "context"
    "errors"
    "flag"
    "fmt"
    "log"

    "github.com/pritishsharma2006/FluxMQ/client"
)

const topic = "order-paid"

func main() {
    cluster := flag.Bool("cluster", false, "use the local three-voter cluster")
    flag.Parse()
    if err := run(context.Background(), *cluster); err != nil {
        if errors.Is(err, client.ErrUncertain) {
            log.Print("Check broker state before retrying this mutation.")
        }
        log.Fatal(err)
    }
}

func run(ctx context.Context, cluster bool) error {
    cfg := client.DefaultConfig()
    var c *client.Client
    var err error
    if cluster {
        c, err = client.NewFailover(cfg,
            "127.0.0.1:7201", "127.0.0.1:7202", "127.0.0.1:7203")
    } else {
        c, err = client.Dial(ctx, cfg)
    }
    if err != nil {
        return err
    }
    defer c.Close()

    switch flag.Arg(0) {
    case "create":
        return c.CreateTopic(ctx, topic, 1)
    case "publish":
        id := flag.Arg(1)
        if id == "" {
            return errors.New("provide an order ID")
        }
        ack, err := c.Produce(ctx, topic, 0, []byte(id), []byte("paid"))
        if err != nil {
            return err
        }
        fmt.Println("published", id, "at offset", ack.Offset)
        return nil
    case "consume":
        return consume(ctx, c, flag.Arg(1))
    default:
        return errors.New("use create, publish ORDER_ID or consume CONSUMER")
    }
}

func consume(ctx context.Context, c *client.Client, consumer string) error {
    start, found, err := c.GetCommittedOffset(ctx, consumer, topic, 0)
    if err != nil {
        return err
    }
    if !found {
        start = 0
    }
    batch, err := c.Fetch(ctx, client.FetchRequest{
        Topic: topic, Partition: 0, Offset: start, MaxRecords: 1, MaxBytes: 4096,
    })
    if err != nil {
        return err
    }
    if len(batch.Records) == 0 {
        fmt.Println("caught up at offset", start)
        return nil
    }
    record := batch.Records[0]
    if string(record.Value) != "paid" || len(record.Key) == 0 {
        return fmt.Errorf("invalid payment at offset %d", record.Offset)
    }
    // Replace this output with the service's durable, idempotent action.
    if _, err := fmt.Printf("%s processed %q at offset %d\n",
        consumer, record.Key, record.Offset); err != nil {
        return err
    }
    return c.CommitOffset(ctx, consumer, topic, 0, batch.NextOffset)
}
```

### Publish and process events

Use a fresh `order-paid` topic. Run `create` once per broker or cluster.
If the topic exists, check its partition count with `ListTopics` before
reusing it. A duplicate create returns `client.StatusTopicExists`.

```sh
go mod tidy
go mod verify
go list -m github.com/pritishsharma2006/FluxMQ
go run . create
go run . publish order-101
go run . publish order-102
go run . consume fulfillment
```

The module listing should end in `v0.1.0`. The two publish acknowledgements
return offsets 0 and 1. Fulfillment processes `order-101` at offset 0 and
commits 1, the next offset to fetch.

### Restart the consumer

Each command starts a new application process. To check broker persistence
too, stop and restart the standalone broker with the same data directory
before running these commands.

```sh
go run . consume fulfillment
go run . consume fulfillment
go run . consume notifications
```

Fulfillment resumes at `order-102` (offset 1), then reports
`caught up at offset 2`. Notifications starts at `order-101` because it
has its own position. A long-running worker can reuse the client and
repeat the fetch loop with a delay on empty results. Fetch does not block
waiting for new data.

### Connect to three voters

Start the [three-node cluster](../README.md#three-node-raft-cluster) and
wait for an election. The cluster has its own storage. The `-cluster` flag
selects `client.NewFailover` in the same program. Supply the **client TCP**
ports, never Raft or HTTP ports.

```sh
go run . -cluster create
go run . -cluster publish order-201
go run . -cluster consume fulfillment
```

Find the leader via [metrics](../README.md#health-and-metrics). Stop that
voter and wait for the remaining two to elect a replacement. Leave all
three addresses in the application configuration.

```sh
go run . -cluster publish order-202
go run . -cluster consume fulfillment
```

Expect offset 1 for both operations. Restart the stopped voter with its
original directory and **without** `-bootstrap`. These commands exercise
endpoint selection with a voter offline. The [leader crash test](../tests/fault/leader_test.go)
also exercises an existing SDK connection across a leader change.

## Order events across services

A checkout service publishes payment events to `order-paid`.
Fulfillment and notifications can progress independently, even if one
service is offline.

```mermaid
flowchart LR
    A["Checkout"] -->|Publish| T[("FluxMQ · order-paid")]
    T -->|Fetch| F["Fulfillment"]
    T -->|Fetch| N["Notifications"]
    F -->|Commit fulfillment offset| T
    N -->|Commit notifications offset| T
```

- **Checkout** records the payment and an outgoing event in one application
  database transaction. An application-owned outbox worker publishes the
  event with an order key and a stable event ID in the payload.
- **Fulfillment** records the event ID and shipment request together before
  committing its next offset. A repeated event can then be recognized.
- **Notifications** uses a separate consumer identity and passes the event
  ID to an email provider that supports idempotency, or handles duplicates
  in its own application logic.

The example above uses a short text value for clarity. Services must agree
on their payload schema. Outbox delivery, schema management and duplicate
suppression are application responsibilities. With multiple partitions,
use a consistent order key for routing and track each partition separately.
Coordinate workers externally so only one writer advances each consumer's
position for a partition. Ordering applies within a partition. The sample
uses explicit partition 0 and does not distribute work across partitions.

### Delivery and errors

| Situation | Application response |
|---|---|
| Processing fails | Leave the failed record uncommitted. Resume from the last successful position. |
| Processing succeeds but the worker exits before commit | Expect redelivery. Make side effects idempotent for at-least-once processing. |
| A mutation returns `client.ErrUncertain` | Check this first with `errors.Is`. Inspect the topic, event history or saved position before deciding whether to retry. |
| A read fails during an election | Allow the election to finish. Retry with a bounded deadline and backoff. Reconnect a broken single-address client. |
| A broker rejects a request | Use `errors.As` with `*client.BrokerError` and inspect its status. Correct invalid arguments or exhausted capacity before retrying. |

FluxMQ provides no automatic consumer groups, transaction spanning your
application and the broker, or exactly-once guarantee. See [manual consumption](#manual-consumption)
and [failover](#failover) for the precise retry and ordering rules.

### Language support

The release includes a Go SDK. Other runtimes can invoke `fluxctl` as a
subprocess and parse its JSON output and exit codes, or implement the
[versioned TCP protocol](protocol.md). The monitoring HTTP listener does
not accept messaging requests. Use trusted network boundaries because
the broker provides neither authentication nor TLS.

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

### Publish from a local checkout

With the standalone broker running and `orders` created, save this as `publish.go` in the parent directory of the checkout. Run `go run ../publish.go` from the repository root to use the local module.

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/pritishsharma2006/FluxMQ/client"
)

func main() {
    ctx := context.Background()
    c, err := client.Dial(ctx, client.DefaultConfig())
    if err != nil {
        log.Fatal(err)
    }
    defer c.Close()
    ack, err := c.Produce(ctx, "orders", 0, nil, []byte("shipped"))
    if err != nil {
        log.Print(err)
        return
    }
    fmt.Println(ack.Partition, ack.Offset)
}
```

See the [runnable resume example](#resume-after-restart) for fetching and committing.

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
