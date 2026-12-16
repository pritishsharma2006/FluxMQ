# FluxMQ

FluxMQ is a standalone Go message broker with persistent partition logs.
CP-10 supports Create Topic, List Topics, single-record Produce and immediate
Fetch over binary TCP. It has no authentication, TLS, replication, consumer
offset tracking, retention or deduplication.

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

Each Fetch record has a u64 offset at 0, signed i64 Unix milliseconds at 8
and a pair at 16. Each occupies 24 + K + V bytes. Record limits are 1–1024.
The positive byte limit covers the **whole successful response frame** and
is capped at the configured response limit. An empty result requires 28
bytes. Only complete records are returned. If metadata or the first record
cannot fit, increase the limit (status 8). Next offset equals start plus
count. Starting at the end returns zero records. Starting beyond it returns
status 7. There is no long polling or persistent consumer state.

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
failure. Error replies are empty and the connection can be reused. A failed
partition can remain unavailable until reopen. Invalid framing (including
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
