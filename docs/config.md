# Configuration Reference

This document describes all configuration options for the LogStream storage engine and broker server.

## Storage Configuration

The storage layer is configured via the `storage.Config` struct:

| Field | Type | Description | Default |
|-------|------|-------------|---------|
| `DataDir` | `string` | Root directory for partitions and segment files. Each partition creates a subdirectory containing `.log` segment files. | (required) |
| `MaxSegmentBytes` | `int64` | Maximum segment file size before rolling to a new segment. When the active segment exceeds this size, a new segment file is created. | 128 MiB |
| `MaxSegmentAge` | `time.Duration` | Maximum age of a segment before rolling. Triggers a new segment when the active segment's creation time exceeds this duration. | 0 (disabled) |
| `IndexIntervalMessages` | `uint64` | Number of records between sparse index entries. Lower values improve seek performance at the cost of memory. | 1000 |
| `IndexIntervalBytes` | `int64` | Bytes between sparse index entries. Works in conjunction with `IndexIntervalMessages` - an entry is added when either threshold is reached. | 1 MiB |
| `RetentionMaxAge` | `time.Duration` | Age-based retention for segments. Segments older than this duration are deleted on the next append. | 0 (disabled) |
| `RetentionMaxBytes` | `int64` | Size-based retention for segments. When total partition size exceeds this, oldest segments are deleted until under the limit. | 0 (disabled) |
| `FsyncPolicy` | `FsyncPolicy` | Controls when to fsync data to disk. See [Fsync Policies](#fsync-policies) below. | `FsyncNever` |
| `FsyncInterval` | `time.Duration` | Interval for periodic fsync when using `FsyncInterval` policy. | 200ms |
| `EnableRecordChecksums` | `bool` | When true, appends CRC32 checksums to each record and verifies on read and crash recovery. Adds 4 bytes overhead per record. | false |

### Fsync Policies

The `FsyncPolicy` controls durability vs performance tradeoffs:

| Policy | Value | Behavior |
|--------|-------|----------|
| `FsyncNever` | 0 | Never explicitly fsync. Relies on OS page cache and filesystem journaling. Highest throughput but data may be lost on crash. |
| `FsyncAlways` | 1 | Fsync after every append batch. Maximum durability but significant performance impact. |
| `FsyncInterval` | 2 | Fsync periodically based on `FsyncInterval`. Balances durability and performance. Data written within the interval may be lost on crash. |

## Server Configuration

The broker server is configured via `broker.ServerConfig`:

| Field | Type | Description | Default |
|-------|------|-------------|---------|
| `MaxInflightPerConn` | `int64` | Maximum concurrent in-flight requests per TCP connection. When exceeded, new requests receive `THROTTLED` response. | 0 (disabled) |
| `MaxInflightGlobal` | `int64` | Maximum total in-flight append operations across all connections. Provides global backpressure. | 0 (disabled) |
| `MaxDiskLatency` | `time.Duration` | Disk latency threshold for throttling. When the last observed disk operation exceeds this duration, requests are throttled. | 0 (disabled) |
| `BaseThrottle` | `time.Duration` | Baseline throttle delay returned to clients when throttling is triggered. | 50ms |
| `MaxThrottle` | `time.Duration` | Maximum throttle delay. Throttle duration scales up to this limit under sustained load. | 1s |

### Backpressure Behavior

When any throttle condition is triggered:

1. PRODUCE responses return `error_code = THROTTLED` (4) with a non-zero `throttle_ms` field
2. Clients should honor the `throttle_ms` delay before retrying
3. Clients should apply exponential backoff for consecutive throttles
4. Clients should reduce batch sizes when throttled and grow cautiously after `OK` responses

## Topic Configuration

Topics can be created with custom configuration via `broker.TopicConfig`:

| Field | Type | Description | Default |
|-------|------|-------------|---------|
| (future) | - | Reserved for topic-level configuration like replication factor, retention overrides, etc. | - |

Currently, topics inherit storage configuration from the broker. Per-topic configuration is planned for future releases.

## Consumer Group Configuration

Consumer groups are configured per-join via `JoinGroupRequest`:

| Field | Type | Description |
|-------|------|-------------|
| `SessionTimeoutMs` | `uint32` | Time in milliseconds before a member is considered dead if no heartbeat is received. |
| `HeartbeatIntervalMs` | `uint32` | Recommended interval between heartbeats. Clients should heartbeat faster than session timeout. |
| `Assignor` | `string` | Partition assignment strategy: `"range"` or `"roundrobin"`. |

### Assignment Strategies

| Strategy | Behavior |
|----------|----------|
| `range` | Assigns contiguous partition ranges to members. Member 1 gets [0,1], Member 2 gets [2,3], etc. |
| `roundrobin` | Distributes partitions round-robin across members. Member 1 gets [0,2], Member 2 gets [1,3], etc. |

## Broker Command-Line Flags

The `cmd/broker` binary accepts these flags:

| Flag | Description | Default |
|------|-------------|---------|
| `--data-dir` | Root directory for data storage | `./data` |
| `--addr` | TCP address for binary protocol | `:9092` |
| `--admin-addr` | HTTP address for admin API | `:8081` |
| `--log-level` | Log level (debug, info, warn, error) | `info` |

### Example

```bash
go run ./cmd/broker \
  --data-dir /var/lib/logstream \
  --addr :9092 \
  --admin-addr :8081 \
  --log-level info
```

## Programmatic Configuration

### Storage

```go
import "logstream/storage"

cfg := storage.Config{
    DataDir:              "/var/lib/logstream",
    MaxSegmentBytes:      256 * 1024 * 1024, // 256 MiB
    MaxSegmentAge:        time.Hour * 24,
    IndexIntervalMessages: 500,
    IndexIntervalBytes:    512 * 1024, // 512 KiB
    RetentionMaxAge:      time.Hour * 24 * 7, // 7 days
    RetentionMaxBytes:    10 * 1024 * 1024 * 1024, // 10 GiB
    FsyncPolicy:          storage.FsyncInterval,
    FsyncInterval:        100 * time.Millisecond,
    EnableRecordChecksums: true,
}

store, err := storage.Open(cfg)
```

### Server

```go
import "logstream/broker"

serverCfg := broker.ServerConfig{
    MaxInflightPerConn: 32,
    MaxInflightGlobal:  1024,
    MaxDiskLatency:     75 * time.Millisecond,
    BaseThrottle:       50 * time.Millisecond,
    MaxThrottle:        time.Second,
}

server := broker.NewServer(":9092", manager, metrics, logger, serverCfg)
```
