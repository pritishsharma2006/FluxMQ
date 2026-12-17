# FluxMQ

FluxMQ defaults to a standalone Go message broker with persistent partition
logs. Use the Go SDK or `fluxctl` to manage topics, produce and fetch messages,
and save manual consumer offsets. CP-15 adds an experimental Raft runtime
for consensus verification only. **Broker data is still standalone.**

## Build and test

Install Go 1.25.5 or later. From the repository root, run

```sh
go build ./cmd/fluxmq
go test ./...
go run ./cmd/fluxmq -help
```

## Run the broker

```sh
go run ./cmd/fluxmq -broker-id broker-2 -listen 127.0.0.1:7102 -data-dir data/broker-2
```

The default address is `127.0.0.1:7101`. Use an IPv4 address, bracketed
IPv6 address, or `localhost` with a port from 1 to 65535. Size flags use bytes.
Use Ctrl+C to stop. Keep this unauthenticated transport on a trusted loopback interface.

The defaults allow 128 connections and a shared 64 MiB frame budget
(`-frame-budget`). Each connection handles one request at a time. The
10-second `-read-timeout` covers an entire request including idle time.
The 10-second `-write-timeout` covers both response header and payload.
Handlers have a separate 10-second cooperative deadline.

After header validation the server charges both headers and the exact
request payload, then charges any response payload before allocating it.
Reservations last through the write. Exhaustion, invalid frames and I/O
errors close that connection. The budget excludes the fixed request parser
scratch before admission, handler-private memory, socket buffers, runtime
overhead and storage. It does not limit total process memory.

Use a dedicated data directory with one owning process. The broker validates
published topics and opens their partitions before listening. On shutdown it
cancels connections and waits for handlers before closing storage. Blocking
disk operations can delay shutdown. Keep backups and monitor disk and file
handles. Topic limits do not bound segment growth or disk use.

## Experimental three-node Raft mode (CP-15)

Use `-mode standalone` (the default) for all client examples. With
`-mode raft`, FluxMQ starts **only** the consensus runtime. It never opens
the topic manager or binds the client listener, even on the leader. No SDK
or CLI operation is available in this mode. There is no standalone fallback.
This experimental cluster has no authentication or TLS. Use trusted,
isolated loopback endpoints. It is unsuitable for production.

### Start a local cluster

From the repository root run `go build -o fluxmq.exe ./cmd/fluxmq`.
Use three PowerShell terminals in the same checkout. Run this assignment
in **each** terminal.

```powershell
$members = 'n0=127.0.0.1:8101,n1=127.0.0.1:8102,n2=127.0.0.1:8103'
```

Run one command per terminal. Start the two waiting voters first.

```powershell
.\fluxmq.exe -mode raft -broker-id n1 -listen 127.0.0.1:7102 -raft-members $members -data-dir data/raft-n1
.\fluxmq.exe -mode raft -broker-id n2 -listen 127.0.0.1:7103 -raft-members $members -data-dir data/raft-n2
.\fluxmq.exe -mode raft -broker-id n0 -listen 127.0.0.1:7101 -raft-members $members -data-dir data/raft-n0 -bootstrap
```

The examples assume new, empty directories. The only voter allowed to
bootstrap is the lexicographically first ID (`n0` here). Pass `-bootstrap`
only on that voter's first start. Bootstrap writes all three voters in the
initial configuration. Peers learn it through normal Raft traffic. Starting
all three with blank stores and no bootstrap cannot elect a leader.

Use Ctrl+C to stop. Restart each voter with its original directory and
membership. **Omit `-bootstrap` on every restart**, including n0.

```powershell
.\fluxmq.exe -mode raft -broker-id n0 -listen 127.0.0.1:7101 -raft-members $members -data-dir data/raft-n0
```

Each node uses the same three unique case-sensitive IDs and three distinct
concrete IP:port endpoints. Voter order in the flag is immaterial. An ID
starts with an ASCII letter or digit and can then contain ASCII letters,
digits, underscores and hyphens (64 characters total). The local
`-broker-id` must occur in the list. Its endpoint doubles as bind and
advertised address. Optional `-raft-bind` must match it. No DNS, wildcard
advertisement or address translation is supported. Reserve a separate
`-listen` address for future client use. Raft uses HashiCorp's TCP network
transport with a two-second RPC timeout and up to three pooled outbound
connections per peer. Unreachable voters can cause warning logs and elections.

### Persistence, bootstrap and recovery

Raft v1.8.0 and raft-boltdb/v2 v2.4.1 support the repository's Go 1.25.5
toolchain. Each root must have one owner. Never use a standalone directory
as a voter directory, share directories, copy one voter's files to another
or change membership in place.

```text
data/raft-n0/
  fluxmq.mode       mode, local ID and canonical static membership
  raft/raft.db      synchronized BoltDB log and stable term/vote store
```

Legacy standalone roots acquire a standalone marker. A new Raft root must
be empty. Existing markers, database identity, term and vote fields, retained
log sequence, logical entry checksums and initial configuration are checked
on reopen. The runtime rejects rebootstrap and incompatible or incomplete
state. It never automatically clears history or retries a failed bootstrap.
Preserve the entire directory for investigation if startup fails.

One group elects one cluster-wide leader. Two votes form a majority.
Leadership alone cannot establish current quorum. The internal verification
path waits for Raft commitment **and** the FSM result. One unavailable voter
allows progress. A minority cannot acknowledge new proposals. Raft may
replace a conflicting uncommitted suffix when connectivity returns.

The verification FSM starts empty on every restart. Raft supplies committed
commands in order as quorum is re-established. Startup never blindly applies
the log tail. The verifier decodes CP-14 bytes, records a rolling SHA-256
digest and command count, and returns the applied index and logical outcome.
CreateTopic-shaped probes are accepted, while other valid commands exercise
logical rejection. No topics, messages or offsets are materialized. Malformed
committed input or invalid application order latches the first error, blocks
further successful application and signals the executable to shut down.

Verification proposals are internal to Go tests. Limits are 64 KiB per
entry, 32 outstanding per node and five seconds per caller, shortened by
the caller's deadline. A timeout, cancellation after submission or leadership
loss can leave an uncertain result. Never infer rollback or retry blindly.
Admission stays charged until the Raft future resolves. Shutdown closes
admission, drains admitted futures, waits for Raft and its transport to stop,
then closes BoltDB. Blocking disk operations can delay shutdown.

The automatic snapshot threshold is set to the maximum u64. The FSM and
snapshot store refuse creation and restoration, and prefix removal is
disabled. **History grows without bound** until complete snapshots are
available. Monitor disk space and allow time to scan retained history.
No production replay, snapshot or compaction guarantee is provided.

Run `go test -v -count=1 -timeout=90s -run TestTCPCluster ./internal/replication`
to exercise real loopback elections, majority commits, leader loss, minority
rejection, catch-up and restart without a public administration endpoint.

## Deterministic application (CP-14)

CreateTopic, Produce and CommitOffset enter one local executor through
`Executor.Execute(ctx, cmd)`. The standalone path passes typed values
directly, avoiding another payload copy. The handler validates framing and
reserves any success payload before submission. It samples the Produce
timestamp once in Unix milliseconds. Application never consults a clock.

The topic manager is the state machine. Its ordered `Apply(cmd)` entry and
the local executor share the same locked transition. It validates commands
against the configured key and value limits, checks catalog and offset limits,
resolves routing, and persists successful changes before returning. Produce
has no caller-supplied log offset. The selected partition assigns its next
offset during append. Automatic routing sends an absent key to partition
zero and uses FNV-1a 64 modulo partition count for every present key.
Empty and absent keys remain distinct. Staging names and index files are
local storage details and never enter a logical result.

### Internal command bytes

One entry spans exactly one supplied byte slice. All integers are big-endian.
The first four bytes are u16 version 1 at byte 0 and u16 command type at
byte 2. The following table lists fields starting at byte 4, with no padding,
trailing bytes, outer length, correlation ID or TCP header. These identifiers
are independent of TCP operation codes.

| Type | Fields in order | Total bytes |
|---|---|---|
| 1 CreateTopic | topic, u16 partition count (1–64) | 7 + T |
| 2 Produce | signed i64 Unix milliseconds, topic, u16 partition, u32 key length, u32 value length, key bytes, value bytes | 23 + T + K + V |
| 3 CommitOffset | consumer, topic, u16 partition, u64 next offset | 16 + C + T |

Topic and consumer each start with a u8 byte length then T or C ASCII
bytes (1–64, using the same validation as the standalone API). IDs are
0–63. Only Produce permits 65535 for automatic routing. The timestamp
uses two's complement. Key length 0xffffffff means absent with K = 0.
Otherwise K is the literal key length. V is the literal value length.
Empty and nil values both encode as zero bytes.

The v1 codec shares the existing payload field encoders. Golden tests pin
their layouts. Produce is bounded by 87 + configured maximum key and value
bytes, also subject to the shared encoder's limit of 27 + T + K + V fitting
both u32 and a Go int. CreateTopic and CommitOffset are bounded by 71 and
144 bytes. Encode owns its output. Decode borrows only capacity-limited
key and value slices. Keep input bytes immutable through application.
Copy before retaining commands beyond the input's lifetime.

### Ordering, cancellation and failures

The local admission gate allows one submitter at a time without a background
queue. Lock order is admission gate, manager write lock, partition, segment.
Offset replacement runs under the same manager write lock after releasing
the partition lock. ListTopics, GetCommittedOffset and Fetch take the manager
read lock while copying state or reading records. Encoding and network writes
use independent results after unlocking. Concurrent reads can proceed together.
Slow disk work on any mutation delays other mutations and authoritative reads.
Shutdown drains handlers before taking the manager lock to close partitions.

- Cancellation before admission or while waiting prevents application. A
  waiter can leave the gate on cancellation. Once admitted it checks again
  after obtaining the manager lock, which may require waiting for a read.
- After that check the transition runs to completion, even during cancellation.
  If the connection disappears before acknowledgement, the mutation may
  already be durable. Check state before retrying. There is no deduplication.
- A logical rejection appears in `Result.Rejection` with a nil execution
  error. Invalid requests, duplicates, missing topics, out-of-range offsets
  and exhausted capacity leave the machine usable. A successful Produce
  returns the assigned partition and offset.
- An authoritative failure latches `ErrStopped` and the first local cause.
  An uncertain publication, failed append or sync, offset persistence error
  or detected log corruption blocks further application and all authoritative
  reads. The standalone process can still answer with storage status 10.
  Investigate and restart with verified storage. A failed derived index
  alone preserves acknowledged records and sequential fallback.

### Future broker integration (CP-16 and CP-17)

There is no distributed broker read or write guarantee today. CP-16 must
connect the command executor to consensus and replace the verifier with
ordered broker application, preserving deterministic rejections and
isolating any failed replica. CP-17 must establish safe recovery before
serving reconstructed state. Every node must materialize all partitions with
identical validation rules and limits (topic count, partition counts, key
and value sizes, segment sizing and offset capacity). Apply committed
entries in order. Acknowledge only after quorum commitment and successful
application. Isolate or terminate a replica on decode or authoritative
application failure. Never skip a committed entry. Leader reads will need
leadership validation and a committed read fence applied locally.

Distributed recovery must rebuild clean materialized state from verified
complete snapshots and subsequent authoritative history. Replaying a log
over existing standalone files could duplicate appends. Complete broker
snapshots remain deferred to CP-18.

## Command-line client

Build from this checkout on Windows (PowerShell) with

```powershell
go build -o fluxctl.exe ./cmd/fluxctl
.\fluxctl.exe --help
```

On Linux use

```sh
go build -o fluxctl ./cmd/fluxctl
./fluxctl --help
```

To install locally on either platform, run `go install ./cmd/fluxctl` from
the checkout and add `go env GOBIN`'s directory to PATH. If GOBIN is empty,
use the bin directory under `go env GOPATH`. The examples use the installed
name. For a local build substitute `.\fluxctl.exe` or `./fluxctl`.

Each invocation makes one SDK call and closes the connection. Use
`fluxctl COMMAND [flags]`, `fluxctl help COMMAND` or `fluxctl COMMAND --help`.
Put all flags **after** the command. Each command accepts these options.

| Flag | Default and meaning |
|---|---|
| `--addr HOST:PORT` | Explicit flag wins over nonempty `FLUXMQ_ADDR`, then `127.0.0.1:7101` |
| `--dial-timeout DURATION` | 5s to connect |
| `--request-timeout DURATION` | 10s for the exchange |

Use positive Go durations such as `500ms` or `3s`. Ctrl+C cancels the operation.
For the broker example on port 7102, use `fluxctl list-topics --addr 127.0.0.1:7102`.

### Produce, process and resume

Start a broker with `go run ./cmd/fluxmq -data-dir data/cli-demo` in another
terminal, using a fresh demo directory and the default address. Run these
commands in order. Here the consumer successfully processes only the first
record of the initial batch before committing.

```sh
fluxctl create-topic --topic orders --partitions 2
fluxctl list-topics
fluxctl produce --topic orders --value "Order created"
fluxctl produce --topic orders --partition 0 --key order-123 --value "Order paid"
fluxctl fetch --topic orders --partition 0 --offset 0 --max-records 10 --max-bytes 4096
fluxctl commit-offset --consumer payment-service --topic orders --partition 0 --offset 1
fluxctl get-offset --consumer payment-service --topic orders --partition 0
```

Stop and restart the broker with the same data directory. Query again and
pass the returned `NextOffset` explicitly to Fetch. Here it is 1.

```sh
fluxctl get-offset --consumer payment-service --topic orders --partition 0
fluxctl fetch --topic orders --partition 0 --offset 1
```

The example flags are required except for the following options.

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
automatically retries, reconnects or batches requests.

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

### Offset storage and recovery

The broker owns its data directory exclusively. It stores a single snapshot
in `offsets/offsets.bin`. No identity appears in a path. The
`-max-offset-entries` limit defaults to 4,096 distinct tuples (1–65,535).
Existing tuples remain writable at capacity. Each commit sorts and rewrites
the bounded map, so frequent commits can be expensive.

The big-endian file contains ASCII `FMOF`, u16 version 1, u16 count, then
that many u16 byte lengths each followed by a v1 CommitOffset payload
(14–140 bytes excluding its length). Entries are strictly ordered by consumer
bytes, topic bytes and numeric partition. A final u32 CRC32C (Castagnoli)
covers every preceding byte. The bound is 12 + 142 × configured entries.
The same tuple and next offset can form a deterministic replicated command,
and a complete future broker snapshot must include this map.

The manager checks the partition end under the application write lock.
A commit exclusively creates a sibling `offsets.bin.tmp`, writes,
syncs and closes it before renaming over the live file. Successful replacement
is the commit point. The broker publishes the map under lock before replying.
A persistence error stops authoritative reads and writes across the broker
until recovery. Shutdown drains handlers before manager close.

Startup opens the logs and validates the complete snapshot, including
references, log ends and capacity, before serving. Only then can it discard
an interrupted temporary file. It refuses corrupt state or a missing file
inside an established directory. An absent directory initializes an empty
store through a staging directory for upgrades. Unpublished `.offsets-*`
directories are ignored. Back up the whole data directory together. Deleting
the entire offsets directory is indistinguishable from first use.
Recovery depends on filesystem replacement semantics. Windows can reject a
rename with open handles, and rename atomicity is platform dependent.
Directory entries are not synced. Power-loss durability is not guaranteed.

## Go SDK

Use Go 1.25.5 or later. Until the SDK is published, use a local checkout
containing `client/`. From the repository root, start the broker in one
terminal using `go run ./cmd/fluxmq`. In a second terminal, create a separate
application directory outside the checkout and run these commands there.
Replace the example path with the absolute path of your local FluxMQ checkout.

```sh
go mod init example.com/orders
go mod edit "-replace=github.com/pritishsharma2006/FluxMQ=/absolute/path/to/FluxMQ"
```

Save this as `main.go`, then run `go mod tidy` and `go run .`. Set
`FLUXMQ_ADDR` if the broker uses a different address. Each run appends a
new message and processes one pending message. Run twice on a fresh broker,
restarting with the same data directory between runs to see the resume point.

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

    err = c.CreateTopic(ctx, "orders", 2)
    var brokerErr *client.BrokerError
    if err != nil && (!errors.As(err, &brokerErr) || brokerErr.Status != client.StatusTopicExists) {
        return err
    }
    topics, err := c.ListTopics(ctx)
    if err != nil {
        return err
    }
    fmt.Println("topics", topics)

    ack, err := c.Produce(ctx, "orders", client.AutoPartition, []byte("a"), []byte("paid"))
    if err != nil {
        return err
    }
    const consumer = "payment-service"
    start, found, err := c.GetCommittedOffset(ctx, consumer, "orders", ack.Partition)
    if err != nil {
        return err
    }
    if !found {
        start = 0
    }
    fmt.Println("resume", start, "found", found)
    batch, err := c.Fetch(ctx, client.FetchRequest{
        Topic: "orders", Partition: ack.Partition, Offset: start,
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
    return c.CommitOffset(ctx, consumer, "orders", ack.Partition, batch.NextOffset)
}
```

### SDK reference

```go
func DefaultConfig() Config
func Dial(ctx context.Context, cfg Config) (*Client, error)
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
- One client owns one persistent TCP connection. Concurrent operations serialize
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
  Use `errors.As` with `*client.BrokerError` for a validated status (codes below).
  Such replies keep the connection usable. A rejected duplicate has status
  `client.StatusTopicExists`.
- **Check `client.ErrUncertain` first for Produce, CreateTopic and CommitOffset.** Before any
  bytes are written these operations can fail without changing broker state.
  Once any bytes are sent, a missing or invalid reply leaves the outcome
  uncertain. Storage or internal failure replies also carry this marker
  because writes or publication may already have occurred. A successful
  Produce acknowledges a synchronized standalone append. There is no automatic
  retry, reconnect, pooling, background polling or exactly-once guarantee.
  Dial a new client explicitly after a broken connection.

## Standalone API v1

All numbers are big-endian and unsigned unless stated otherwise. Offsets
below are byte positions relative to the beginning of the indicated object.
Both frames start with a u32 at 0 counting bytes **after** the prefix, u16
version 1 at 4, u16 operation at 6, and u64 correlation ID at 8. Replies echo
the operation and ID, with u16 status at 16. Payloads start at frame byte 16
for requests and 18 for responses. No padding or trailing bytes are allowed.
The configured frame limits (2 MiB requests, 4 MiB responses by default)
include the prefix and all operation metadata. Smaller custom limits can
restrict otherwise valid messages. Allow 27 + name length + key + value
bytes for Produce and 52 + key + value bytes for a one-record Fetch reply.

A name is a u8 length N at 0 and N ASCII bytes at 1. Let T = 1 + N.
Names match `[a-z0-9][a-z0-9_-]{0,63}` in full. Device names con, prn, aux,
nul, com0–com9 and lpt0–lpt9 are excluded. A pair has u32 key length at 0,
u32 value length at 4, K key bytes at 8 and V value bytes at 8 + K.
Key length 0xffffffff means absent (K = 0), while zero means present-empty.
Values can be empty. Keys and values are arbitrary bytes, by default limited
to 64 KiB and 1 MiB respectively.

| Operation | Request payload | Success payload |
|---|---|---|
| 1 Produce | Name at 0, u16 partition at T, pair at T + 2 | u16 chosen partition at 0, u64 assigned offset at 2 |
| 2 Fetch | Name at 0, u16 partition at T, u64 start offset at T + 2, u16 record limit at T + 10, u32 byte limit at T + 12 | u64 next offset at 0, u16 count at 8, consecutive records at 10 |
| 3 Create Topic | Name at 0, u16 partition count at T | Empty |
| 4 List Topics | Empty | u16 count at 0 followed at 2 by sorted Create Topic payloads, with zero count for an empty catalog |
| 5 CommitOffset | Consumer, name, u16 partition, u64 next offset | Empty |
| 6 GetCommittedOffset | Consumer, name, u16 partition | u8 found at 0, u64 next offset at 1 |

Consumer is a u8 byte length followed by 1–64 identity bytes. Name uses
the existing topic encoding. Maximum payloads are 140 and 132 bytes,
respectively. Missing is exactly (0, 0), committed zero is (1, 0), and
only 1 permits a nonzero offset. Malformed requests return 1, missing topics
2, invalid partitions 3, out-of-range commits 7, capacity exhaustion 9
and storage failures 10. The transport reserves the empty commit reply
header before dispatch.

Each Fetch record has a u64 offset at 0, signed i64 Unix milliseconds at 8
and a pair at 16. Each occupies 24 + K + V bytes. Record limits are 1–1024.
The positive byte limit covers the **whole successful response frame** and
is capped at the configured response limit. An empty result requires 28
bytes. Only complete records are returned. If metadata or the first record
cannot fit, increase the limit (status 8). Next offset equals start plus
count. Starting at the end returns zero records. Starting beyond it returns
status 7. There is no long polling.

Partition IDs start at zero. Only Produce accepts 65535 for automatic routing.
An absent key selects partition zero. Present keys, including empty ones,
use FNV-1a 64 modulo the topic's partition count. Produce reserves the 10-byte
reply before appending. The broker timestamps each record and acknowledges
only after log synchronization. A lost reply or uncertain write may still
leave a durable record. Retrying can duplicate it. File synchronization does
not guarantee survival of every filesystem or hardware failure.

Status codes are 0 success, 1 invalid request, 2 missing topic, 3 invalid
partition, 4 duplicate topic, 5 internal error, 6 unsupported operation,
7 offset beyond end, 8 fetch too small, 9 resource limit and 10 storage
failure. Error replies are empty and the connection can be reused. An
authoritative failure stops the whole state machine. Invalid framing (including
unknown operation codes), frame reservation failure, timeout, transport
failure or shutdown closes the connection. Never assume a mutation failed
solely because the connection closed.

## Resource bounds

Defaults are 128 topics (`-max-topics`, 1–65535), 256 total partitions
(`-max-total-partitions`, positive), and 1–64 partitions per topic. Startup
rejects over-limit catalogs before opening logs. Published directories count
even if loading after rename fails. Unpublished staging directories remain
available for inspection.

Up to eight Fetch handlers may collect storage results concurrently. A ninth
receives status 9 immediately. Each scan allows 10 extra disk bytes per
requested record (34 disk versus 24 wire header bytes), then trims to the
wire budget. With defaults, returned storage buffers total at most
4,194,304 − 28 + 10 × 1,024 = 4,204,516 bytes. One additional record being
examined can occupy 1,114,146 bytes, giving at most 5,318,662 live record
bytes per scan. Also allow up to 1,024 descriptors in each of two slices
(64 bytes per descriptor on amd64, plus slice growth and allocator overhead).
The wire descriptors borrow storage bytes. The handler encodes directly
into one separately charged transport payload. The slot is released before
network writing. Scanning from an earlier index entry may allocate further
short-lived buffers over time. These bounds describe live data, not RSS or
garbage pending collection. Raising configured sizes increases the bounds.
