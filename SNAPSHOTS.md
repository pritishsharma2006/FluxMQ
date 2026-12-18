# Complete broker snapshots · FMQS v1

CP-18 provides internal capture, sink persistence and isolated restoration.
A running broker continues to recover from its complete committed Raft log.
There is no snapshot command, administrative endpoint or live restore.

## Binary format

All integers are big-endian. Offsets in the first table are decimal bytes
from the start of the file. Fields are contiguous with no padding.

| Offset | Width | Field |
|---:|---:|---|
| 0 | 4 | ASCII `FMQS` |
| 4 | 2 | u16 snapshot version 1 |
| 6 | 32 | Raw CP-17 SHA-256 compatibility manifest digest |
| 38 | 8 | u64 last applied application-command index |
| 46 | 8 | u64 sum of retained key and value lengths |
| 54 | 2 | u16 topic count |
| 56 | variable | Topic blocks in strictly increasing ASCII name order |
| after topics | 4 | u32 byte length of the complete FMOF block |
| next | variable | FMOF v1 consumer positions, including their CRC |
| final | 32 | Raw SHA-256 of every preceding byte, including all lengths and checksums |

The exact file length comes from the bounded input stream. No bytes may
follow the digest. The snapshot version is independent of command v1,
record v1, topic metadata v1, the `messaging-v1` state machine and
`raft-v3` consensus directory identity. The manifest includes the sorted
voters and deterministic limits. Local data paths and node IDs are absent.

### Topic and partition blocks

Each topic starts with a u8 name length, 1–64 valid ASCII topic bytes,
u16 metadata version 1 and u16 partition count (1–64). Exactly that many
partition blocks follow. Each partition has a u16 ID in ascending order
from zero, a u64 next offset and a u32 record count. The count must equal
the next offset because retained logs start at zero and have no holes.
An empty partition still has its header. No sparse index is serialized.

Each partition contains exactly its declared number of storage v1 records.
The offset below is relative to the record start.

| Offset | Type | Field |
|---:|---|---|
| 0 | u32 | Bytes after this field, 30 + K + V |
| 4 | u32 | CRC32C Castagnoli over bytes from 8 through the end of this record |
| 8 | u8 | Version 1 |
| 9 | u8 | Reserved, must be zero |
| 10 | u64 | Logical offset, consecutive from zero |
| 18 | i64 | Original Unix timestamp in milliseconds, two's complement |
| 26 | u32 | Key length K or 0xffffffff for absent with K = 0 |
| 30 | u32 | Value length V |
| 34 | K then V | Binary key then value, each without padding |

A zero key length denotes a present empty key. Empty values are valid.
All records include their full 34-byte overhead. The outer digest protects
the length prefix as well as the record body.

### Consumer positions

FMOF starts with four ASCII bytes `FMOF`, u16 version 1 and a u16 count.
Each entry has a u16 payload length followed by a u8 consumer length,
consumer ASCII bytes, u8 topic length, topic ASCII bytes, u16 partition
and u64 next offset. Each identifier is 1–64 bytes. Entry payloads are
14–140 bytes. A final u32 CRC32C Castagnoli covers the FMOF bytes preceding
that CRC. Tuples increase strictly by consumer bytes, topic bytes and
numeric partition. Entries must reference existing partitions and cannot
exceed the partition end. Omission means missing. An entry with position
zero records an explicit commit, including a rewind.

## Capture and ownership

The internal capture path locks the same FSM mutex as committed Apply,
then takes the manager read lock, then partition and segment locks in
the existing order. It writes a private temporary file with a 64 KiB
buffer. It checks source record CRCs and offsets and recomputes payload
accounting. Failure reading authoritative records stops the manager and
signals its supervisor. A scratch write or size-limit failure leaves
healthy state usable. Capture pauses application for the scan. It never
waits for a Raft proposal or calls an external sink under application locks.

A successful capture owns the staging file independently of the manager.
Later commands, shutdown and subsequent consumer commits cannot change
its bytes. Persist and Release serialize on the snapshot's own lock.
Persist checks a second digest over the complete file while copying to
the sink. It cancels on write, short write, integrity or close failure and
joins any cancellation error. Success requires successful sink Close.
The staging file is scratch space. Durability comes from the sink contract.
Raft v1.8.0 may close or cancel again, so an eventual production sink must
tolerate repeated finalization.

Always call Release even when Persist was skipped. It closes before
unlinking for Windows compatibility. Repeated cleanup is safe. Release
cannot return errors, so cleanup failures are logged. A failed unlink
keeps admission charged and may be retried. A process crash can leave
private temporary artifacts. They are never startup recovery sources.

## Bounds and validation

| Limit | Reason |
|---|---|
| 128 MiB per staged file, including digest | Allows headroom above the default 64 MiB logical payload limit |
| One outstanding capture per machine, one restore build per process | Limits concurrent staging and rebuild work |
| 1,048,576 records total | Limits work even for empty messages |
| 4,096 partitions and 8,192 reconstructed segments | Bounds directories, segment handles and index reconstruction |
| Configured topic, per-topic partition, total partition, key, value, offset and retained limits | Preserves authoritative acceptance rules |
| FMOF at most 12 + 142 × configured offset entries | Bounds the separately decoded consumer map |

The stricter limit wins. Counts never preallocate untrusted collections.
The reader checks actual remaining bytes, record headers and configured
limits before allocating record buffers. Capture fetches at most 128
records per batch with a byte budget of the larger of 1 MiB and one
maximum record. Validation keeps partition ends, a bounded offset block
and map, and one record at a time. A fresh generation also consumes disk
for the reconstructed logs, metadata and indexes. These bounds do not
set a total process memory or filesystem quota. Oversized valid state
fails capture without truncation or any log deletion.

## Isolated restore and Raft boundary

Restore closes its input and stages at most 128 MiB in private temporary
storage. One pass validates the complete structure, manifest, positions,
record and consumer checksums, payload total, SHA-256 and exact end.
A second verified pass opens a fresh, exclusively owned generation,
creates topics, appends explicit records in order and checks assigned
offsets. The normal storage path reconstructs sparse indexes. The complete
consumer map is persisted once. Only a fully verified result can be returned.
On failure, handles are closed and the private directory is removed after
checking its identity. The owner calls Close after suffix replay or inspection.
The configured data directory and active manager are never replaced.
The isolated executor rejects requests and allows only ordered FSM Apply.

The application index advances on every applied command, including read
fences and logical rejections. It can be zero for an empty machine.
Raft's metadata index and term belong to the surrounding consensus snapshot.
Configuration, barrier and no-op handling can leave gaps in the command
sequence. The application index must be no greater than the supplied Raft
boundary. Subsequent commands must exceed both the recorded application
index and the covered metadata index. The term is not a command index.
The isolated caller supplies trusted metadata. SHA-256 detects corruption
and cannot authenticate the sender or bind an external Raft term.

## Activation restrictions

Manual and automatic snapshots encounter a refusing FSM callback and a
refusing snapshot store. Incoming InstallSnapshot and user restore cannot
create a sink. Restore callbacks refuse input and prefix deletion stays
blocked. The high snapshot threshold alone would be insufficient because
Raft v1.8.0 can compact after a successful manual snapshot. Conflicting
uncommitted suffix repair remains available.

CP-19 must verify durable snapshot publication, binding of index, term,
membership and image, crash-safe restart selection, follower installation,
suffix replay and compaction safety. Live replacement must switch the
manager, FSM, handler and failure supervisor together, retire old handles
and fail-stop after any ambiguous publication. CP-18 deliberately has no
irreversible live publication step.
