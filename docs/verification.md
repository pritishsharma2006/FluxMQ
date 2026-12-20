# Verification and failure demonstrations

Run the [build and test commands](../README.md#tests-and-benchmarks) from
the repository root. The tests use temporary directories and ephemeral
loopback ports. They start their own brokers and child processes. Use a
local filesystem that supports synchronization, replacement and hard links.

## Focused suites

```sh
go test -count=1 -v ./tests/integration/...
go test -count=1 -v -timeout=3m ./tests/cluster/...
go test -count=1 -v -timeout=5m ./tests/fault/...
go test -count=10 -run '^Test(ProposalCompatibility|RecoverySnapshotReplay|RecoveryStandalone|AdminLeadership|IsolatedLeader|IndexFormatAndLookup)$' -timeout=10m ./internal/replication ./internal/storage ./tests/fault ./tests/cluster ./tests/integration
```

| Suite | Evidence to look for |
|---|---|
| Integration | A local offset publication failure stops the leader. The majority elects a successor that serves the committed position. |
| Cluster | Cutting only Raft connections leaves client ports reachable. An isolated leader cannot acknowledge a new write or serve a fresh fenced read. Full isolation prevents progress until connectivity returns. |
| Fault | Child processes exit without graceful shutdown. The tests verify synchronized records, offset recovery, incomplete snapshots and replacement of divergent history. They compare rebuilt metadata, log and offset files across voters. |

The ordinary full suite also interrupts snapshot installation between private
reconstruction and publication. The restart test compares complete state
images and checks the next append. No manual edits to a broker directory
are needed.

## Reproduce the client walkthrough

Use the [standalone](../README.md#standalone-quick-start) and
[three-voter](../README.md#three-node-raft-cluster) commands with fresh
directories. Reserve ports 7101 and 9100 for standalone, and 7201–7203,
8201–8203 and 9201–9203 for the cluster.

1. Check that the standalone CLI returns record 0 and saves position 1.
   Restart with the same root. Fetch again and compare the offset,
   timestamp and value. Run the [SDK resume example](clients.md#resume-after-restart)
   twice across a restart. The second run should resume at 1.
2. Create the replicated topic and save position 1 after reading the first
   record. Inspect the leader ID in the metrics response. Stop that process
   and wait for the two remaining voters to agree on a different leader.
3. Repeat the read and position lookup using the same address list.
   Repeat the Produce command once. The new offset should be 1.
4. Restart the former leader without bootstrap. Wait for all voters to
   report one topic, one partition, eight retained payload bytes (two
   copies of `paid`) and one consumer position. Stop all three.
5. Restart all three from the same directories without bootstrap. Repeat
   List, Fetch from 0 and GetOffset. Expect the original topic, offsets
   0 and 1, and the committed next offset 1. The second message is still
   pending for this consumer.

## Recorded verification

The release checks used Go 1.25.5 on Windows amd64. Module verification,
build, vet, the uncached full suite and the race detector passed. The
focused suites above passed, including ten repetitions of each selected
regression. All 14 Linux amd64 test binaries ran under Ubuntu WSL.
The CLI and Go examples ran against real broker processes on both systems,
including abrupt leader termination and restart of the complete cluster.
These runs exercise process failures on a single host. They cannot
establish hardware power-loss durability or cross-host performance.

## Benchmark method

The [baseline results](../README.md#tests-and-benchmarks) use Go's
adaptive iteration count. Setup, seeding, elections and final checks are
outside the timed loop. The publishing benchmarks check each acknowledgement
on the existing TCP connection. The replicated case waits for follower
accounting after timing. An index error invalidates a storage measurement.
MB/s measures value bytes. Allocation figures include work by other
goroutines in the same process.

For a short operation-count check, run

```sh
go test '-bench=.' '-run=^$' -benchmem -benchtime=7x ./internal/storage ./tests/integration
```

Expect seven operations on each of four rows. Use the adaptive run for
timing comparisons. Keep the filesystem, cache conditions, Go version
and concurrent load consistent. A long publish run can hit the default
64 MiB retained payload limit after 65,536 values.
