# Complete broker snapshots · FMQS v1

Raft mode uses the complete FMQS v1 image for restart, compaction and
InstallSnapshot. The image stays independent of the FMR1 metadata envelope
described below. There is no public manual snapshot or restore endpoint.

## Binary format

All integers are big-endian. Offsets in the first table are decimal bytes
from the start of FMQS. Fields are contiguous with no padding.

| Offset | Width | Field |
|---:|---:|---|
| 0 | 4 | ASCII `FMQS` |
| 4 | 2 | u16 snapshot version 1 |
| 6 | 32 | Raw SHA-256 digest of the messaging compatibility manifest |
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
Raft v1.8.0 may close or cancel again, and the production sink preserves the
first Close result. Cancel after Close is harmless. A canceled sink cannot publish.

Always call Release even when Persist was skipped. It closes before
unlinking for Windows compatibility. Repeated cleanup is safe. Release
cannot return errors, so cleanup failures are logged. A failed unlink
keeps admission charged and may be retried. A process crash can leave
private temporary artifacts. They are never startup recovery sources.

## Bounds and validation

| Limit | Reason |
|---|---|
| 128 MiB per staged file, including digest | Allows headroom above the default 64 MiB logical payload limit |
| One outstanding capture per machine, one live restore per voter and one isolated build per process | Limits concurrent staging and rebuild work |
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

## Production storage and metadata

The voter exclusively owns `raft/snapshots/` beside `raft/raft.db`.
The `fluxmq.mode` marker binds the directory to the local raft-v3 identity.
Only regular `stage-<digits>` files and lowercase 64-hex-digit `.snap`
files are allowed alongside the marker. Keep links and other writers out.
The standard Raft v1.8 file store can skip unreadable metadata during listing
and reap older files during finalization. FluxMQ implements the same
SnapshotStore interface so Bolt controls selection and retirement.

A snapshot is a 100-byte big-endian FMR1 header followed by exactly one
FMQS image. Local files and InstallSnapshot streams have identical bytes.

| Offset | Bytes | Contents |
|---|---:|---|
| 0 | 4 | ASCII FMR1 |
| 4 | 8 | Raft index |
| 12 | 8 | Raft term |
| 20 | 8 | Configuration index 1 |
| 28 | 8 | FMQS byte length including its trailer |
| 36 | 32 | Manifest SHA-256 including sorted voters and application limits |
| 68 | 32 | SHA-256 of header bytes 0–67 followed by SHA-256 of the entire FMQS image |

The final digest supplies the filename. Snapshot version 1 and the exact
three static voters are checked at Create. Local publication checks the
corresponding command and term in the checksummed log. Incoming publication
checks the envelope against RPC metadata, local term and retained overlap.
Raft v1.8 sends this FSM commands only. No-ops can leave gaps between them,
and the sole configuration entry remains at logical index 1. Production
requires equality of the application and snapshot indices. Adding barriers
or dispatching configuration entries would require revisiting that rule.
Integrity checks assume honest peers and trusted exclusive storage.

### Publication and compaction

1. A voter admits one sink at a time. The sink limits incoming bytes, syncs
   the staged file, verifies its full structure and digests and closes it.
   Publication renames the file with write-through on Windows or syncs the
   containing directory after rename on Unix.
2. A synchronous Bolt prefix-guard write pins the current and previous
   headers. A separate activation marker guards against loss of that key
   on a voter with no remaining log. The former third image can then be
   unlinked. Unpinned files left by interruption are ignored. Only the
   current image is advertised. The previous file cannot establish a
   complete suffix by itself.
3. Raft can now compact. The log store rechecks the pin and file, requires
   deletion starting at the first retained index, and enforces both the
   coverage boundary and trailing count. Conflicting tail repair must end
   at the last log and start above the snapshot, applied and commit indices.
   An identical verified retry checks the pin before consulting physical logs,
   since the boundary entry may already be compacted. When a follower has
   only a disconnected older prefix, reconstruction
   verifies complete coverage before dropping it to avoid a gap.
4. Failed staging, exhausted image budgets or failed publication cannot
   authorize a new deletion. A failed trim can leave covered logs on disk.
   A failed authoritative read, ambiguous Bolt publication or irreversible
   restore failure stops the replica. Shutdown drains Raft workers before
   closing Bolt and materialized partitions. Physical I/O may block shutdown.

The scheduling defaults are 8192 entries, a 2m minimum randomized check
interval and 256 trailing entries. See [configuration and upgrades](docs/architecture.md#complete-state-snapshots-and-upgrades).
Manual Raft snapshots take the same path. Oversized state can prevent
future snapshots while consensus history continues growing. There is
no automatic removal of messages or consumer positions.

### Conflicting follower history

A different term at an incoming snapshot's boundary strictly above the
follower's applied and committed indices establishes a divergent tail.
A same-term type mismatch is an invariant violation and is rejected.
Local captures must always match their own log. For a fork, Bolt pins the
verified image and a checksummed pending reset with the old last index in
one write. No successful installation reply is sent at this point.

Raft v1.8.0 keeps its cached last-log index and term during InstallSnapshot.
The node stops and joins that follower runtime, verifies the pin and fork,
then atomically deletes the covered prefix and divergent suffix. It clears
the pending marker before starting a fresh Raft runtime on the same listener,
store and FSM. The leader retries installation. Startup completes interrupted
resets before Raft reads its last log, including a crash after deletion but
before marker clearing. An invalid marker or unexpected log range stops
recovery. Normal matching installations keep the existing runtime.

### Restart and live installation

An uncompacted raft-v3 history can start at index one without a pin.
With a pin, startup requires its exact image and checks the voter identity,
term, votes, membership, log checksums, continuity, term ordering and
snapshot overlap. A missing required file or gap fails startup. Raft
selects the snapshot and delivers subsequent committed commands. A stored
uncommitted suffix has no authority to change application state.

Raft passes only a wrapped reader to Restore. The callback consumes and
closes it, compares its header and digest with the Bolt-pinned image and
reopens the verified file for two-pass reconstruction. A fresh
`materialized/run-*` uses the production Node as executor. It rebuilds
records, positions, indexes and retained accounting before publication.
If an installation reply is lost, an identical verified retransmission can
complete without changing the pin or reapplying state. A conflicting image
at the same index is rejected. Only commands above the restored boundary may apply. Readiness is reset
and leader reads continue to require a committed fence.

Lock order is snapshot store, FSM, manager, partition, segment. Capture
releases application locks before persistence. Publication holds the FSM
and takes the stable manager's write lock to drain reads, replace all
generation-owned fields and close obsolete partitions. The handler,
transition, executor, failure supervisor and shutdown retain one manager
identity. No proposal future is awaited under these locks. Old generation
directories, interrupted staging files and unsuccessful unlinks can
consume disk. Inspect them offline after backing up the complete root.
Never remove a pin, modify live storage or reuse a derived generation.
