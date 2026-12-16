# FluxMQ

FluxMQ is a message broker project written in Go. The planned design uses
partitioned, persistent logs and Raft replication.

**Current status (CP-09)** — The executable starts a bounded TCP transport.
Valid requests receive status 6 (unsupported operation) with the original
operation and correlation ID. Broker operations are still unavailable.

## Build and test

Install Go 1.25.5 or later. From the repository root, run

```sh
go build ./cmd/fluxmq
go test ./...
go run ./cmd/fluxmq -help
```

## Run the transport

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
