# FluxMQ binary protocol

[Quick start](../README.md) · [Client reference](clients.md) · [Application and recovery](architecture.md)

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
failure. Distributed statuses are 11 not leader, 12 operation unavailable
(reserved), 13 not ready and 14 consensus outcome uncertain. See
[readiness and errors](architecture.md#readiness-commitment-and-errors).
Error replies are empty and the connection can be reused. An
authoritative failure stops the whole state machine. Invalid framing (including
unknown operation codes), frame reservation failure, timeout, transport
failure or shutdown closes the connection. Never assume a mutation failed
solely because the connection closed.

## Replicated command encoding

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

See the [storage and snapshot formats](../SNAPSHOTS.md) for the records persisted by the state machine.
