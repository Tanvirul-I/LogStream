# LogStream Storage MVP

A disk-backed, partitioned commit log storage engine implemented in Go with a Kafka-inspired binary protocol. The focus is on correctness, durability, and simple performance knobs for segment rolling, sparse indexing, retention, and backpressure control.

## Features

### Storage Engine

- **Partitioned Commit Log**: Messages are organized into topics with configurable numbers of partitions
- **Segment File Management**: Each partition stores data in segment files that roll based on size or age thresholds
- **Sparse Indexing**: In-memory index for fast offset lookups with configurable granularity (by message count or bytes)
- **Crash Recovery**: Automatic segment scanning, index rebuilding, and partial record truncation on startup
- **Retention Policies**: Age-based and size-based retention with automatic segment deletion
- **Fsync Control**: Three policies - `FsyncNever`, `FsyncAlways`, `FsyncInterval` for durability tuning
- **CRC32 Checksums**: Optional checksums for data integrity verification on write and read

### Broker Layer

- **Binary TCP Protocol**: Framed message format with 9 API types for produce, fetch, metadata, and consumer group operations
- **Topic/Partition Management**: Create topics, list topics, describe partitions via metadata stored in `metadata.json`
- **Consumer Groups**: Full support for group coordination including:
  - Join/Leave/Sync/Heartbeat group protocol
  - Range and Round-Robin partition assignment strategies
  - Session timeouts and stale member reaping
  - Generation ID tracking for safe rebalances
- **Offset Management**: Commit and fetch consumer offsets with persistent storage in `offsets.json`
- **Backpressure & Throttling**: 
  - Per-connection in-flight request limits
  - Global in-flight append guardrail
  - Disk latency-based throttling with adaptive delays

### Admin & Monitoring

- **Admin HTTP Server**: RESTful API for topic CRUD operations and metrics access
- **Metrics Endpoint**: JSON metrics including bytes in/out, request counts, disk latency, and inflight operations

### CLI Tools

- **Broker Binary** (`cmd/broker`): Main broker entrypoint with TCP and admin HTTP servers
- **Admin CLI** (`cmd/admin`): Topic administration (create, list, describe)
- **Storage Tool** (`cmd/storage-tool`): Log inspection and segment verification

## Layout

```
├── storage/
│   ├── config.go       # Configuration for segments, indexing, retention, fsync
│   ├── record.go       # Record type returned by fetch API
│   ├── segment.go      # Segment file format, append, sparse index, crash recovery
│   ├── partition.go    # Partition management, segment rolling, fetch, retention
│   ├── storage.go      # Public storage API surface
│   └── bench_test.go   # Microbenchmarks for append, seek, recovery
├── broker/
│   ├── server.go           # TCP server with request routing and throttling
│   ├── protocol.go         # Binary protocol encoding/decoding for all API types
│   ├── partition_manager.go# Maps topics/partitions to storage partitions
│   ├── metadata.go         # Topic metadata persistence
│   ├── offsets.go          # Consumer offset persistence
│   ├── group_coordinator.go# Consumer group lifecycle management
│   ├── consumer.go         # Client-side consumer implementation
│   ├── admin.go            # HTTP admin server
│   ├── metrics.go          # Runtime metrics collection
│   └── limiter.go          # Per-connection rate limiting
├── cmd/
│   ├── broker/main.go      # Broker entrypoint
│   ├── admin/main.go       # Admin CLI entrypoint
│   └── storage-tool/main.go# Storage diagnostic tool
└── docs/
    ├── protocol.md     # Binary protocol specification with golden vectors
    ├── config.md       # Configuration reference
    ├── load_test.md    # Backpressure load testing guide
    └── runbook.md      # Operational runbook
```

## Storage APIs

The storage library exposes two core operations:

```go
// Append records to a partition, returns the base offset of the batch
Append(partition string, recordBatch [][]byte) (baseOffset uint64, err error)

// Fetch records starting from offset, respecting maxBytes limit
Fetch(partition string, offset uint64, maxBytes int64) (records []Record, nextOffset uint64, err error)
```

Offsets are monotonically increasing per partition. Fetch uses a sparse index to jump close to the target offset and then scans forward to the exact record.

## Record Format

Each record is encoded as:

```
| offset (uint64) | size (uint32) | payload bytes |
```

When `EnableRecordChecksums` is enabled, a CRC32 checksum follows the payload:

```
| offset (uint64) | size (uint32) | payload bytes | checksum (uint32) |
```

## Broker Protocol

The broker uses a binary framed TCP protocol with 9 API types:

| Key | API Name       | Description                              |
|-----|----------------|------------------------------------------|
| 1   | PRODUCE        | Append records to a topic partition      |
| 2   | FETCH          | Retrieve records from an offset          |
| 3   | METADATA       | List all topics and partitions           |
| 4   | HEARTBEAT      | Consumer group heartbeat                 |
| 5   | COMMIT_OFFSET  | Commit consumer group offset             |
| 6   | FETCH_OFFSET   | Retrieve committed offset                |
| 7   | JOIN_GROUP     | Join a consumer group                    |
| 8   | SYNC_GROUP     | Synchronize partition assignments        |
| 9   | LEAVE_GROUP    | Leave a consumer group                   |

See [docs/protocol.md](docs/protocol.md) for the full specification.

## Quick Start

### Running the Broker

```bash
go run ./cmd/broker --data-dir ./data --addr :9092 --admin-addr :8081
```

Command-line flags:
- `--data-dir`: Root directory for partition data and metadata (default: `./data`)
- `--addr`: TCP address for the binary protocol (default: `:9092`)
- `--admin-addr`: HTTP address for admin API (default: `:8081`)
- `--log-level`: Log level - debug, info, warn, error (default: `info`)

### Admin CLI

```bash
# Create a topic with 4 partitions
go run ./cmd/admin create-topic --name events --partitions 4

# List all topics
go run ./cmd/admin list-topics

# Describe a topic's partitions
go run ./cmd/admin describe-partitions --name events
```

### Storage Tool

```bash
# Dump all records in a segment file
go run ./cmd/storage-tool log-dump --segment ./data/events-0/000000000000.log

# Verify segment integrity (with checksum validation)
go run ./cmd/storage-tool segment-verify --segment ./data/events-0/000000000000.log --checksums

# List segments in a partition
go run ./cmd/storage-tool offset-inspect --partition-dir ./data/events-0
```

## Admin HTTP API

| Endpoint           | Method | Description                          |
|--------------------|--------|--------------------------------------|
| `/topics`          | GET    | List all topics                      |
| `/topics`          | POST   | Create a new topic                   |
| `/topics/{name}`   | GET    | Describe topic with partitions       |
| `/metrics`         | GET    | Get broker metrics snapshot          |

## Running Tests

```bash
go test ./...
```

## Running Benchmarks

```bash
go test -bench . ./storage
```

## Documentation

- [Configuration Reference](docs/config.md) - All storage and server configuration options
- [Protocol Specification](docs/protocol.md) - Binary protocol format with test vectors
- [Load Testing Guide](docs/load_test.md) - Backpressure and spike testing
- [Operational Runbook](docs/runbook.md) - Startup, validation, recovery, and monitoring
