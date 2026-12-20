# FluxMQ

**A persistent message broker written in Go, with a custom append-only storage engine and optional three-node Raft replication.**

Publish a message, commit a consumer offset, then stop the leader. With two voters still connected, you can fetch the same message and resume from the saved position on the newly elected leader.

[Build](#build) · [Quick start](#standalone-quick-start) · [Application integration](#using-fluxmq-in-your-application) · [Raft cluster](#three-node-raft-cluster) · [Failure tests](#tested-failure-scenarios) · [Benchmarks](#tests-and-benchmarks) · [Documentation](#documentation)

## Core features

| Area | How it works |
|---|---|
| Storage | Append-only segments with CRC32C checksums, sparse offset indexes and startup validation |
| Messaging | Binary keys and values, ordered offsets within each partition, explicit fetches and persistent consumer positions |
| Replication | One Raft group orders topic creation, messages and consumer commits. Snapshots support recovery and consensus log compaction. |
| Clients | The Go SDK and `fluxctl` share a versioned binary TCP protocol and bounded failover. |
| Observability | Structured JSON logs and optional local HTTP endpoints for health, readiness, operation counts and Raft progress |

FluxMQ is an experimental project for trusted, isolated environments. Review the [deployment limits](#deployment-limits) before running a cluster.

## Architecture

Standalone mode writes directly to local storage. In Raft mode, the elected leader handles client operations. This example shows n0 leading a three-voter cluster.

```mermaid
flowchart TB
    C["Go SDK / fluxctl"] -->|Binary TCP| L
    subgraph group["Raft group · 2 of 3 voters required to commit"]
        L["n0 · Leader"] <-->|Raft| F1["n1 · Follower"]
        L <-->|Raft| F2["n2 · Follower"]
    end
    F1 --> S1[("n1 local storage")]
    L --> S0[("n0 local storage")]
    F2 --> S2[("n2 local storage")]
```

- **Writes** require majority commitment and successful application on the leader before acknowledgement. Each voter applies committed commands in order to its own partition logs, indexes and consumer positions.
- **Reads** require the leader to commit and apply a fresh read fence. An isolated former leader cannot serve a new authoritative read.
- **Recovery** uses the pinned snapshot when present, then replays subsequent committed commands. Uncommitted log entries alone cannot change broker state.

FluxMQ implements message storage in Go. HashiCorp Raft handles consensus, and raft-boltdb persists the Raft log and stable state. The Go standard library provides networking, HTTP, structured logging and checksums.

## Tested failure scenarios

The CLI and SDK walkthroughs ran on Windows and Ubuntu WSL. The automated suites also inject network, storage and process failures.

| Scenario | Verified outcome |
|---|---|
| [Leader process killed](tests/fault/leader_test.go) | The surviving majority elected a replacement and preserved acknowledged records and the committed consumer position. |
| [Network partition or lost quorum](tests/cluster/partition_test.go) | An isolated leader could neither acknowledge a new write nor complete a fresh fenced read. Progress resumed after reconnection. |
| [Local storage failure](tests/integration/admin_test.go) | The failed leader stopped. The client received an uncertain outcome, and the successor served the committed offset. |
| [Divergent history after compaction](tests/fault/replay_test.go) | Recovery replayed the committed suffix, discarded the conflicting write and produced matching metadata, message logs and consumer offsets across voters. |
| [Interrupted snapshot installation](internal/replication/recovery_test.go) | Restart rebuilt matching state on all three voters and preserved the next append offset. |

[Reproduce the failure tests](docs/verification.md#focused-suites) or [try leader failover locally](#try-leader-failover).

## Build

Install Git and Go 1.25.5 or later. The HTTP examples also use curl. From a terminal run

```sh
git clone https://github.com/pritishsharma2006/FluxMQ.git
cd FluxMQ
go build ./cmd/fluxmq
go build ./cmd/fluxctl
```

For an optional user installation, run `go install ./cmd/fluxmq ./cmd/fluxctl` and add Go's binary directory to your PATH.

The demos use local builds from the checkout root, free loopback ports, fresh data directories and no `FLUXMQ_ADDR` override. On Windows use PowerShell and substitute `./fluxmq.exe`, `./fluxctl.exe` and `curl.exe` for the Linux executable names.

## Standalone quick start

**1. Start the broker** in one terminal.

```sh
./fluxmq -data-dir data/standalone -admin-listen 127.0.0.1:9100
```

**2. Publish and fetch** from a second terminal.

```sh
./fluxctl create-topic --topic orders --partitions 2
./fluxctl list-topics
./fluxctl produce --topic orders --partition 0 --key order-1 --value paid
./fluxctl fetch --topic orders --partition 0 --offset 0
```

The first offset is 0. The CLI encodes binary fields as base64, so `paid` appears as `cGFpZA==`.

**3. Save your progress.** After processing the record, commit the **next** offset to fetch.

```sh
./fluxctl commit-offset --consumer billing --topic orders --partition 0 --offset 1
./fluxctl get-offset --consumer billing --topic orders --partition 0
```

**4. Check persistence.** Stop the broker with Ctrl+C, restart it with the same command and repeat `get-offset`. Expect `{"Found":true,"NextOffset":1}`. Fetch never commits automatically.

## Using FluxMQ in Your Application

Run FluxMQ as a separate broker. Your application connects over TCP. For example, an order service can publish payment events to one topic while fulfillment and notifications each track their own progress.

### Go SDK

With Go 1.25.5 or later, run this in your application's Go module. You don't need a FluxMQ checkout to use the SDK.

```sh
go get github.com/pritishsharma2006/FluxMQ/client@v0.1.0
```

Import `github.com/pritishsharma2006/FluxMQ/client`. Use `client.Dial` for a [standalone broker](#standalone-quick-start) or `client.NewFailover` with the [cluster's client ports](#three-node-raft-cluster).

- [Run an independent Go application](docs/clients.md#build-an-independent-go-application) to create a topic, publish, process and commit.
- [Resume after a restart](docs/clients.md#restart-the-consumer) or [try cluster failover](docs/clients.md#connect-to-three-voters).
- [Design an event-driven service](docs/clients.md#order-events-across-services) with independent consumers and idempotent processing.

Go is the only SDK shipped with v0.1.0. Other languages can invoke `fluxctl` or implement the [binary protocol](docs/protocol.md). HTTP endpoints are for monitoring.

> **Uncertain writes** — If a mutation returns `client.ErrUncertain` or CLI exit code 3, check broker state before retrying. The operation may already have succeeded.

## Three-node Raft cluster

### Start the voters

Run **one command per terminal** in the order shown. Only the lowest voter ID bootstraps a fresh cluster.

| Voter | Client TCP | Raft TCP | Admin HTTP | Data directory |
|---|---:|---:|---:|---|
| n1 | 7202 | 8202 | 9202 | `data/n1` |
| n2 | 7203 | 8203 | 9203 | `data/n2` |
| n0 | 7201 | 8201 | 9201 | `data/n0` |

```sh
./fluxmq -mode raft -broker-id n1 -listen 127.0.0.1:7202 -raft-members 'n0=127.0.0.1:8201,n1=127.0.0.1:8202,n2=127.0.0.1:8203' -admin-listen 127.0.0.1:9202 -data-dir data/n1
./fluxmq -mode raft -broker-id n2 -listen 127.0.0.1:7203 -raft-members 'n0=127.0.0.1:8201,n1=127.0.0.1:8202,n2=127.0.0.1:8203' -admin-listen 127.0.0.1:9203 -data-dir data/n2
./fluxmq -mode raft -broker-id n0 -listen 127.0.0.1:7201 -raft-members 'n0=127.0.0.1:8201,n1=127.0.0.1:8202,n2=127.0.0.1:8203' -admin-listen 127.0.0.1:9201 -data-dir data/n0 -bootstrap
```

### Publish through the cluster

Wait for the election. In a fourth terminal, give the client all three addresses. The SDK equivalent is `client.NewFailover` with one address per argument.

```sh
./fluxctl list-topics --addr '127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203'
./fluxctl create-topic --addr '127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203' --topic orders --partitions 1
./fluxctl produce --addr '127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203' --topic orders --partition 0 --value paid
./fluxctl fetch --addr '127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203' --topic orders --partition 0 --offset 0
./fluxctl commit-offset --addr '127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203' --consumer billing --topic orders --partition 0 --offset 1
./fluxctl get-offset --addr '127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203' --consumer billing --topic orders --partition 0
```

### Try leader failover

1. Read `raft.leader_id` from a voter's [metrics](#health-and-metrics).
2. Stop that voter and wait for the remaining two to elect a leader.
3. Repeat the fetch and offset lookup above. Expect the same record and position 1.
4. Restart the stopped voter using its original command **without `-bootstrap`**.

Reuse the same IDs, membership and data directories on every restart. Two voters must be available for progress.

## Health and metrics

The optional HTTP listener accepts loopback IPs only. Inspect n0 below or substitute port 9202, 9203 or 9100 for the other brokers.

```sh
curl -i http://127.0.0.1:9201/health
curl -i http://127.0.0.1:9201/ready
curl http://127.0.0.1:9201/metrics
```

| Endpoint | What to check |
|---|---|
| `/health` | Process liveness. A healthy follower can be live and unready. |
| `/ready` | Returns 503 on followers and until the leader applies a fence in its current term. A normal `list-topics` request establishes that fence. |
| `/metrics` | Local operation counts, storage usage, leader ID, role, term, commit index and applied index |

Probes never submit commands. See [monitoring semantics](docs/architecture.md#local-monitoring).

## Tests and benchmarks

### Reproduce the checks

```sh
go mod verify
go build ./...
go vet ./...
go test -count=1 ./...
go test -race ./...
go test '-bench=.' -benchmem '-run=^$' ./...
```

Race detection requires a supported Go platform, cgo and a compatible C compiler. The [verification guide](docs/verification.md) covers fault injection, repeated runs and the release walkthrough.

### Local benchmark results

| Workload | Approx. ops/s | Mean time/op | Payload MB/s | Allocations/op | Iterations |
|---|---:|---:|---:|---:|---:|
| Durable append | 1,142 | 875.88 µs | 1.17 | 3 | 2,200 |
| Indexed fetch | 23,414 | 42.71 µs | 23.98 | 6 | 30,001 |
| Standalone publish | 673 | 1.49 ms | 0.69 | 35 | 2,047 |
| Replicated publish | 178 | 5.60 ms | 0.18 | 719 | 223 |

Operations per second are the reciprocal of the original, unrounded mean time per operation. The figures come from one local run.

- **Host** — Windows amd64, Intel Core i7-12650H, Go 1.25.5.
- **Workload** — 1,024-byte values without keys. One sequential loopback client published to one partition.
- **Durability** — Each append synchronized its record. Replicated publishes required commitment by two of three voters and successful local application on the leader.
- **Storage** — 4 MiB segments and a 4 KiB sparse index interval. Indexed fetch visited 256 warm records with a stride of 73.

Hardware, caching and network latency affect these results. See the [benchmark method](docs/verification.md#benchmark-method) for timing boundaries and allocation accounting.

## Deployment limits

- Use trusted, isolated environments. Client and peer traffic has no authentication or TLS. Raft membership is fixed. Three processes on one machine share a failure domain.
- Give each broker exclusive ownership of its data directory. Back up the complete root. Process-crash recovery depends on filesystem sync and rename behavior. Power-loss survival is not guaranteed.
- The default retained payload limit is 64 MiB. There is no message eviction. Consensus compaction preserves messages and consumer positions. Monitor disk usage and old materialized generations.
- Consumers manage their own assignments and offsets. Processing can repeat after a crash. There is no automatic group coordination, deduplication or exactly-once delivery.

## Documentation

| Guide | Topics |
|---|---|
| [Architecture and recovery](docs/architecture.md) | Storage layout, ordering, read fences, resource limits and recovery |
| [CLI and Go SDK](docs/clients.md) | Commands, client configuration, manual consumption and safe retry decisions |
| [Binary protocol](docs/protocol.md) | TCP frames, request and response layouts, status codes and replicated commands |
| [Snapshots](SNAPSHOTS.md) | Binary formats, integrity checks, compaction and follower installation |
| [Verification](docs/verification.md) | Test suites, failure demonstrations and benchmark reproduction |

## License

FluxMQ is licensed under the [MIT License](LICENSE). See [third-party notices](THIRD_PARTY_NOTICES.txt) for dependency licenses and source links.
