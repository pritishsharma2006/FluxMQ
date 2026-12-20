# Broker architecture and recovery

[Quick start](../README.md) · [Clients](clients.md) · [Protocol](protocol.md) · [Snapshots](../SNAPSHOTS.md)

## Storage and TCP service

A topic contains a fixed number of independent partitions. Each partition
starts at offset zero and rotates to a new segment before an append would
exceed the configured size (4 MiB by default). Files use a 20-digit base
offset and a `.log` extension. Each [record](../SNAPSHOTS.md#topic-and-partition-blocks)
has 34 bytes of fixed overhead. An append synchronizes the log before
acknowledgement.

The `.index` sidecar contains big-endian pairs of 64-bit offsets and file
positions. Each segment samples its first record and the first record at
least 4 KiB beyond the previous sample. Fetch uses binary search to locate
the segment and nearest preceding sample, then verifies records in order.
Index failure leaves sequential reads available. Reopening validates the
logs and reconstructs inconsistent indexes.

Standalone recovery assumes a single interrupted append after a verified
prefix. Only the final segment is eligible for repair. A plausible short
length prefix or a short payload with a complete, consistent header can
be truncated. A partial header after a full prefix is ambiguous. An
invalid checksum, unexpected offset or ambiguous tail stops startup.
CRC32C excludes the length prefix. Back up the whole root before investigating
damage. These checks cannot establish what happened during a power failure.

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
short-lived buffers over time. These estimates exclude garbage pending
collection and other sources of process memory usage. Raising configured
sizes increases the bounds.

## Standalone application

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

## Replicated application

All six operations are available on the elected leader. Followers reject
client requests even when their local partitions are caught up. Standalone
mode serves the same API locally without a quorum.
Use trusted loopback connections and dedicated, exclusively owned directories.
Neither TCP service has authentication or TLS. Peer compatibility checks
detect configuration mistakes and cannot defend against dishonest peers.

Only the lexicographically first voter can bootstrap, once. For **every
restart** use the same IDs, roots and fixed voter addresses and omit
`-bootstrap`. Start at least two voters. The optional `-raft-bind` must
match the local advertised IP and port. There is no dynamic membership.
Use Ctrl+C for graceful shutdown. Never reinitialize a lost voter as a
shortcut to recovery.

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
data/n0/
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
consensus store. No replica can undo a committed mutation on other nodes.
No manager lock is held while waiting for Raft. Slow storage can delay
both application and shutdown.

Each fenced read adds a log entry. Snapshot compaction shortens the
consensus log. **Messages and consumer positions remain in the snapshot.**
Monitor disk space for Bolt, snapshots, materialized logs and old generations.
Bolt can reuse freed pages without shrinking its file.

### Complete state snapshots and upgrades

On each voter, Raft checks for a snapshot after a randomized delay between
`-snapshot-interval` and twice that interval (default 2m, configurable 1s–24h).
`-snapshot-threshold` defaults to 8192 entries and `-trailing-logs` to 256.
Require `1 <= trailing-logs < snapshot-threshold <= 1073741824`. These
settings are local. Lower thresholds increase capture frequency and disk work.

The [snapshot lifecycle](../SNAPSHOTS.md) binds the complete FMQS v1 image to
its Raft metadata and pins it in Bolt before compaction. Startup requires
the pinned image and validates the retained log. A follower behind the
compacted prefix installs the leader's image, switches to a verified private
generation and applies the committed suffix. Reads still require fresh fences.
An image over 128 MiB or another snapshot budget leaves history in place.
A missing or corrupt required image stops recovery. Preserve the whole
consensus directory for diagnosis. Never delete the pin or bootstrap again.

The metadata-only `raft-v2` layout and verification-only roots are incompatible
with messaging clusters. Preserve them separately. There is no in-place
migration. For an uncompacted messaging history with a compatible
`raft-v3` identity, stop all voters, back up each complete root and restart with
the same IDs, voters, limits and paths without bootstrap. Command v1, the
state-machine manifest and raft-v3 identities are unchanged. The FM19 peer
handshake requires a coordinated upgrade. Older binaries reject the new
directory layout and cannot replay compacted history. No rolling downgrade.

## Local monitoring

| GET path | Meaning |
|---|---|
| `/health` | Process liveness. Returns 503 for failed or stopping brokers. Recovery and elections can be live but unready. |
| `/ready` | Returns 200 for an active standalone broker or a leader that has applied a fence in its current term. Otherwise returns 503, including on healthy followers. |
| `/metrics` | Returns JSON with the same local status, storage counts and per-operation success and failure counters. |

The HTTP listener can start before the broker opens storage. During that
window the response contains `state: recovering` and `ready: false`. Wait
for the optional `metrics` and `raft` objects before reading their fields.
Standalone brokers always omit `raft`.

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
