# FluxMQ

FluxMQ defaults to a standalone Go message broker with persistent partition
logs. Use the Go SDK or `fluxctl` to manage topics, produce and fetch messages,
and save manual consumer offsets. Raft mode replicates topics, messages
and consumer offsets across three voters.

## Build and test

Install Go 1.25.5 or later. From the repository root, run

```sh
go build ./cmd/fluxmq
go test ./...
go run ./cmd/fluxmq -help
```

### Integration, quorum and failover tests

```sh
go test -count=1 -v ./tests/integration/...
go test -count=1 -v -timeout=3m ./tests/cluster/...
go test -count=1 -v -timeout=5m ./tests/fault/...
```

These tests use temporary data directories and loopback TCP. The cluster
suite cuts live Raft connections while keeping client ports reachable.
It checks minority rejection, majority progress and replica convergence
after reconnecting the voters. The fault suite launches a voter in a child
process, kills it after a leader acknowledgement and verifies the surviving
quorum through the same SDK client. No external cluster is required.

## Local health and metrics

The broker writes structured JSON logs to stderr. HTTP monitoring is off
by default. To enable it, give each broker a separate loopback IP and port.
The listener is read-only and unauthenticated. Keep it local.

```sh
go run ./cmd/fluxmq -admin-listen 127.0.0.1:8101
# From another terminal
curl -i http://127.0.0.1:8101/health
curl -i http://127.0.0.1:8101/ready
curl http://127.0.0.1:8101/metrics
```

| GET path | Meaning |
|---|---|
| `/health` | Process liveness. Returns 503 for failed or stopping brokers. Recovery and elections can be live but unready. |
| `/ready` | Returns 200 for an active standalone broker or a leader that has applied a fence in its current term. Otherwise returns 503, including on healthy followers. |
| `/metrics` | Returns JSON with the same local status, storage counts and per-operation success and failure counters. |

Check `state` for `recovering`, `active`, `unavailable` (no known leader),
`failed` or `stopping`. Raft reports role, leader ID, term, commit index,
last completed FSM command or restored snapshot index, and fence status.
Probes never append commands. After each election, send a normal
`list-topics` request directly to the leader to establish readiness if no
client has contacted it yet. Local observations can lag leadership or
quorum loss. All client operations still perform their normal checks.
A failed Raft voter shuts down, so consult its logs after the listener exits.

Counters reset on restart and count completed broker handlers, including
rejections. They exclude framing failures and replay. A successful handler
can still lose its reply. Storage figures cover published topics, partitions,
consumer offset entries and logical key and value bytes, excluding file
overhead and consensus storage.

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

## Three-node Raft mode (CP-19)

All six operations are available on the elected leader. Followers reject
client requests even when their local partitions are caught up. Standalone
mode serves the same API locally without a quorum.
Use trusted loopback connections and dedicated, exclusively owned directories.
Neither TCP service has authentication or TLS. Peer compatibility checks
detect configuration mistakes and cannot defend against dishonest peers.

### Start a local cluster

Build both programs in PowerShell.

```powershell
go build -o fluxmq.exe ./cmd/fluxmq
go build -o fluxctl.exe ./cmd/fluxctl
```

In each of three terminals set the same membership, then run one node
per terminal in the order shown. Use fresh roots for a new cluster. CP-16 metadata
directories are rejected without rewriting markers or consensus history.
Their identity lacks the new payload accounting rules and command bounds.
There is no in-place migration or rolling upgrade. Preserve the old cluster
separately. CP-15 verification roots also remain incompatible.

```powershell
$members = 'n0=127.0.0.1:8101,n1=127.0.0.1:8102,n2=127.0.0.1:8103'
.\fluxmq.exe -mode raft -broker-id n1 -listen 127.0.0.1:7102 -raft-members $members -data-dir data/raft17-n1
.\fluxmq.exe -mode raft -broker-id n2 -listen 127.0.0.1:7103 -raft-members $members -data-dir data/raft17-n2
.\fluxmq.exe -mode raft -broker-id n0 -listen 127.0.0.1:7101 -raft-members $members -data-dir data/raft17-n0 -bootstrap
```

Only the lexicographically first voter can bootstrap, once. For **every
restart** use the same IDs, roots and fixed voter addresses and omit
`-bootstrap`. Start at least two voters. The optional `-raft-bind` must
match the local advertised IP and port. There is no dynamic membership.
Use Ctrl+C for graceful shutdown. Never reinitialize a lost voter as a
shortcut to recovery.

Find the latest election in the broker logs. For example, when n0 is
leader, point the CLI at its client port.

```powershell
.\fluxctl.exe create-topic --addr 127.0.0.1:7101 --topic orders --partitions 2
.\fluxctl.exe list-topics --addr 127.0.0.1:7101
.\fluxctl.exe produce --addr 127.0.0.1:7101 --topic orders --partition 0 --value first
.\fluxctl.exe fetch --addr 127.0.0.1:7101 --topic orders --partition 0 --offset 0
# After processing the record at offset 0
.\fluxctl.exe commit-offset --addr 127.0.0.1:7101 --consumer pay --topic orders --partition 0 --offset 1
.\fluxctl.exe get-offset --addr 127.0.0.1:7101 --consumer pay --topic orders --partition 0
```

### Readiness, commitment and errors

Opening the listener does not establish readiness. A healthy leader must
apply a quorum-committed fence in its current term before admitting the
first mutation. CreateTopic, Produce and CommitOffset each require their
own quorum commitment and successful local application. Healthy followers
apply independently in log order. The leader reserves the Produce response
and samples one timestamp before submission. Replicas select the partition
and assign the next contiguous offset during application, synchronizing the
record before success. Explicit partitions and automatic FNV-1a routing
work as in standalone mode. Logical rejections consume no message offset.

CommitOffset persists the next offset for a consumer, topic and partition.
Application validates the partition end at that point in log order. Explicit
rewinds are allowed. A missing entry differs from a committed zero. Fetch
does not commit. Process each record before committing its successor and
resume from the saved position for at-least-once processing. A consumer
failure between processing and commit can repeat work. Retrying an uncertain
Produce can append a duplicate. There is no deduplication or exactly-once
guarantee.

ListTopics, Fetch and GetCommittedOffset each submit a **fresh** read fence
(hex `00 01 00 04`). The fence
changes no broker state. Ordered application proves that every preceding
committed entry has finished locally. The node rechecks its leadership
and term after application. It takes the manager read lock only after
waiting for Raft and copies the catalog, partition records or offset.
The read linearizes at the applied prefix observed under that lock, at
least through the fence. A concurrent Produce can appear if applied before
the copy. Fetch retains its eight storage slots, record count and byte limits,
sparse lookup, cross-segment reads and explicit next offset. A leadership change detected at the recheck rejects the
read. Later leadership loss need not cancel a valid reply in flight.
The reply makes no claim about leadership or freshness at delivery.
An isolated former leader cannot commit a fresh fence.

| v1 status | Meaning |
|---|---|
| 11 | Not leader. Try the current leader or configure failover. |
| 12 | Reserved for unavailable operations. All six are enabled. |
| 13 | Broker not ready, including failed readiness fences and full admission. |
| 14 | Consensus outcome uncertain. Inspect the affected state before retrying. |

Statuses 11–13 reject a mutation before submission. A lost reply, leadership
loss during replication or local failure after submission can leave it
committed. The SDK flags uncertain mutations with `client.ErrUncertain`
and fluxctl uses exit 3. Failover never retries these uncertain mutations.

### Proposal and retained payload limits

Each node admits up to 32 outstanding proposals and 64 MiB of aggregate
application-owned encoded command buffers. Admission reserves the exact
validated size before encoding. The maximum v1 command in bytes is
`max(144, 87 + maxKeySize + maxMessageSize)`. This includes the maximum
offset commit, a 64-byte topic and 23 fixed Produce bytes. The default
is 1,114,199 bytes. Both uint32 limits are widened before addition. A
Raft configuration requiring more than 64 MiB per command fails startup.
Allow 91 + key + value bytes in the request frame for a 64-byte topic.
TCP frame limits and the frame budget can independently limit clients.
Each caller waits up to five seconds per proposal within its request deadline.
Cancellation before submission prevents application. Once submitted, the
slot and bytes remain reserved until the actual future resolves, even after
timeout. Full admission returns status 13.

HashiCorp Raft v1.8 suggests 512 KiB per entry. The default maximum
exceeds that guidance. Commands stay whole. AppendEntries batches are
limited by a 4 MiB target divided by maximum command size, rounded down
with at least one entry and capped by the library setting. Larger commands
increase serialization, network and disk latency and can delay heartbeats
or cause elections on slow links. The 64 MiB admission budget excludes TCP
frames, Raft queues and copies, transport, BoltDB, storage caches and Go
runtime allocations. It does not cap process memory.

Both modes default to `-max-retained-bytes 67108864` across all topics
and partitions. Each accepted message costs `len(key) + len(value)`.
Absent and present-empty keys both cost zero bytes and remain distinct.
The ordered transition checks remaining capacity before appending and
charges only a successful append. Status 9 rejects overflow. At exactly
the limit an empty payload still fits. Standalone startup totals verified
records during the existing scan. A catalog already over the limit remains
readable and rejects further Produce operations until the limit is raised.
No data is evicted. Record headers, indexes, empty messages and rejected
Raft entries can all use disk beyond this logical budget.

### Compatibility and recovery

The versioned SHA-256 manifest covers sorted voter IDs and addresses,
messaging state-machine and command versions, maximum topics, total and
per-topic partition limits, offset capacity, key and value limits, record
overhead, segment size, proposal limit, retained byte capacity and
`key-value-v1` accounting semantics. Local client
ports, paths, frame sizes, connection budgets and deadlines can differ.
Both peers exchange the digest and voter position before any Raft RPC.
A mismatch prevents voting and replication across that connection. The
root marker and Bolt identity also reject local configuration drift.

```text
data/raft17-n0/
  fluxmq.mode                        node, manifest digest and membership
  raft/raft.db                       authoritative log, votes and stable state
  raft/snapshots/
    fluxmq.mode                      snapshot ownership and identity
    <sha256>.snap                    pinned FMR1 envelope and FMQS image
  materialized/
    fluxmq.mode                      derived directory ownership and identity
    run-<random>/                    fresh generation for each startup
      fluxmq.mode                    derived-v1
      topics/<name>/metadata.json
      topics/<name>/partition-000000/  segment logs and sparse indexes
      offsets/offsets.bin              consumer positions
```

Keep standalone data separate. Avoid parent traversal and nesting roots.
Do not link, share or modify live roots.
Startup checks directory types and ownership, validates retained checksums
and static membership, and builds a fresh generation from the pinned image
when present. Only Raft delivers subsequent committed entries. Replay restores the same
records, timestamps, offsets, segment layouts, sparse indexes, capacity
charges and consumer positions in order. A persisted conflicting
suffix can be replaced before application. Damaged or interrupted old
generations are never replay targets. FluxMQ leaves them on disk for
inspection and never recursively deletes a configured directory.

A committed decode, append, offset persistence or authoritative read failure latches the first cause, blocks
further application and signals a supervisor. It stops clients and disconnects Raft peers.
The leader loses its lease, resolving outstanding uncommitted proposals.
Committed proposals drain while the FSM is still running. The supervisor
then stops Raft and closes stores before the process exits
with an error. Repair the local problem and restart using the original
consensus store. No replica can undo a committed create on other nodes.
No manager lock is held while waiting for Raft. Slow storage can delay
both application and shutdown.

Each fenced read adds a log entry. Snapshot compaction shortens the
consensus log. **Messages and consumer positions remain in the snapshot.**
Monitor disk space for Bolt, snapshots, materialized logs and old generations.
Bolt can reuse freed pages without shrinking its file.

## Deterministic application (CP-14)

In standalone mode CreateTopic, Produce and CommitOffset enter one local executor through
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
| 4 ReadFence | No payload | 4 |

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

### Complete state snapshots and upgrades

On each voter, Raft checks for a snapshot after a randomized delay between
`-snapshot-interval` and twice that interval (default 2m, configurable 1s–24h).
`-snapshot-threshold` defaults to 8192 entries and `-trailing-logs` to 256.
Require `1 <= trailing-logs < snapshot-threshold <= 1073741824`. These
settings are local. For a small demo use `-snapshot-threshold 4 -trailing-logs 1 -snapshot-interval 1s`.

The [snapshot lifecycle](SNAPSHOTS.md) binds the complete FMQS v1 image to
its Raft metadata and pins it in Bolt before compaction. Startup requires
the pinned image and validates the retained log. A follower behind the
compacted prefix installs the leader's image, switches to a verified private
generation and applies the committed suffix. Reads still require fresh fences.
An image over 128 MiB or another snapshot budget leaves history in place.
A missing or corrupt required image stops recovery. Preserve the whole
consensus directory for diagnosis. Never delete the pin or bootstrap again.

For CP-17/18, stop all voters, back up each complete root and restart with
the same IDs, voters, limits and paths without bootstrap. Command v1, the
state-machine manifest and raft-v3 identities are unchanged. The FM19 peer
handshake requires a coordinated upgrade. Older binaries reject the new
directory layout and cannot replay compacted history. No rolling downgrade.

### Client failover

```go
c, err := client.NewFailover(client.DefaultConfig(),
    "127.0.0.1:7101", "127.0.0.1:7102", "127.0.0.1:7103")
if err != nil { return err }
defer c.Close()
topics, err := c.ListTopics(ctx)
```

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

Use the same policy with `fluxctl list-topics --addr 127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103`
or put that comma-separated list in `FLUXMQ_ADDR`. Single addresses keep
the original one-connection behavior. Exit code 3 still means uncertain.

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
and FMQS v1 embeds this complete map.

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
  Use `errors.As` with `*client.BrokerError` for a validated status (codes below).
  Such replies keep the connection usable. A rejected duplicate has status
  `client.StatusTopicExists`.
- **Check `client.ErrUncertain` first for Produce, CreateTopic and CommitOffset.** Before any
  bytes are written these operations can fail without changing broker state.
  Once any bytes are sent, a missing or invalid reply leaves the outcome
  uncertain. Storage, consensus uncertainty or internal failure replies also carry this marker
  because writes or publication may already have occurred. A successful
  Produce acknowledges a synchronized append and, in Raft mode, quorum commitment. With `Dial`, reconnect explicitly after a broken connection.
  `NewFailover` follows the bounded retry rules above.

## Broker API v1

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
