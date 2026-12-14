# FluxMQ

FluxMQ is a message broker project written in Go. The planned design uses
partitioned, persistent logs and Raft replication.

**Current status (CP-01)** — The executable validates command-line settings
and exits. It does not start a server, create data files, or process messages.

## Build and test

Install Go 1.25.5 or later. From the repository root, run

```sh
go build ./cmd/fluxmq
go test ./...
go run ./cmd/fluxmq -help
```

## Check a configuration

```sh
go run ./cmd/fluxmq -broker-id broker-2 -listen 127.0.0.1:7102 -data-dir data/broker-2
```

The default address is `127.0.0.1:7101`. Use an IPv4 address, bracketed
IPv6 address, or `localhost` with a port from 1 to 65535. Size flags use bytes.
