# Operational Runbook

This runbook provides operational guidance for running, monitoring, and troubleshooting LogStream in production.

## Startup Checklist

Before starting the broker, verify the following:

### 1. Storage Configuration

- [ ] Set `DataDir` to durable storage (not ephemeral/tmpfs)
- [ ] Ensure sufficient disk space for expected data volume plus retention buffer
- [ ] Verify filesystem supports the workload (ext4, xfs recommended over NFS)

### 2. Durability Settings

- [ ] Choose an `FsyncPolicy` appropriate for durability requirements:
  - `FsyncNever`: Maximum throughput, data loss possible on crash
  - `FsyncInterval`: Balanced durability/performance (recommended for production)
  - `FsyncAlways`: Maximum durability, significant performance impact

- [ ] If data corruption detection is required, enable `EnableRecordChecksums`

### 3. Resource Limits

- [ ] Set file descriptor limits appropriately: `ulimit -n 65536`
- [ ] Configure TCP buffer sizes if needed
- [ ] Allocate sufficient memory for segment indexes (estimate: 100 bytes per 1000 messages)

### 4. Network Configuration

- [ ] Firewall rules allow TCP traffic on broker port (default: 9092)
- [ ] Firewall rules allow HTTP traffic on admin port (default: 8081)
- [ ] DNS or load balancer configured if needed

## Starting the Broker

### Basic Start

```bash
go run ./cmd/broker \
  --data-dir /var/lib/logstream \
  --addr :9092 \
  --admin-addr :8081 \
  --log-level info
```

### Production Start (with systemd)

```ini
[Unit]
Description=LogStream Broker
After=network.target

[Service]
Type=simple
User=logstream
ExecStart=/usr/local/bin/logstream-broker \
  --data-dir /var/lib/logstream \
  --addr :9092 \
  --admin-addr :8081 \
  --log-level info
Restart=on-failure
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

## Validation & Recovery

### Segment Verification

Verify segment file integrity, optionally with checksum validation:

```bash
go run ./cmd/storage-tool segment-verify \
  --segment /var/lib/logstream/events-0/000000000000.log \
  --checksums
```

**Output:**
- `segment ok` - Segment passes verification
- `checksum mismatch at offset X` - Corruption detected at specified offset

### Log Inspection

Dump all records in a segment for debugging:

```bash
go run ./cmd/storage-tool log-dump \
  --segment /var/lib/logstream/events-0/000000000000.log \
  --checksums
```

**Output format:**
```
[0] offset=0 size=12 payload="hello world"
[1] offset=1 size=15 payload="another message"
...
```

### Offset Inspection

List all segment files in a partition:

```bash
go run ./cmd/storage-tool offset-inspect \
  --partition-dir /var/lib/logstream/events-0
```

**Output:**
```
000000000000.log
000000128000.log
000000256000.log
```

### Manual Recovery

If a segment is corrupted:

1. **Identify the bad segment** using `segment-verify`
2. **Backup the corrupt file** before modification
3. **Truncate at last good record** - the broker does this automatically on startup
4. **Restart the broker** to rebuild indexes

```bash
# Backup
cp /var/lib/logstream/events-0/bad.log /backup/

# Restart broker - will auto-truncate
systemctl restart logstream-broker
```

## Soak Testing

Before production deployment, run extended tests:

```bash
# Run soak suite (may take several minutes)
go test -tags=soak ./broker -run TestSoakAppendFetch -v
```

This test:
- Continuously appends messages at high volume
- Concurrently fetches and verifies data
- Tests segment rolling under load
- Validates retention enforcement

## Monitoring

### Metrics Endpoint

The broker exposes metrics via HTTP:

```bash
curl http://localhost:8081/metrics | jq .
```

**Response:**
```json
{
  "bytes_in": 10485760,
  "bytes_out": 5242880,
  "requests": 15000,
  "disk_latency_ns": 750000000,
  "last_disk_latency_ns": 50000,
  "disk_ops": 10000,
  "inflight_appends": 5
}
```

### Key Metrics

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| `bytes_in` | Total bytes received | Monitor growth rate |
| `bytes_out` | Total bytes sent | Monitor growth rate |
| `requests` | Total request count | Monitor rate |
| `disk_latency_ns` | Cumulative disk latency | N/A (cumulative) |
| `last_disk_latency_ns` | Last disk operation latency | > 100ms |
| `disk_ops` | Total disk operations | N/A |
| `inflight_appends` | Current in-flight appends | Approaching `MaxInflightGlobal` |

### Dashboard Recommendations

Build dashboards around:

- **Request throughput and error rates** - Graph `requests` rate over time
- **Disk latency** - Graph `last_disk_latency_ns` with threshold alerts
- **Inflight operations** - Graph `inflight_appends` vs configured limits
- **Data volume** - Graph `bytes_in` and `bytes_out` rates
- **Segment activity** - Monitor filesystem for segment file creation/deletion

### Log Monitoring

Broker logs are JSON-formatted to stdout:

```json
{"time":"2024-01-15T12:00:00Z","level":"INFO","msg":"broker listening","addr":":9092"}
{"time":"2024-01-15T12:00:00Z","level":"INFO","msg":"admin listening","addr":":8081"}
```

**Log levels:**
- `DEBUG`: Detailed request/response logging
- `INFO`: Startup, shutdown, topic operations
- `WARN`: Throttling, connection issues
- `ERROR`: Failures requiring attention

## Troubleshooting

### Common Issues

#### Broker Won't Start

1. **Check data directory permissions**
   ```bash
   ls -la /var/lib/logstream
   ```

2. **Check port availability**
   ```bash
   netstat -tlnp | grep 9092
   netstat -tlnp | grep 8081
   ```

3. **Check for corrupt metadata**
   ```bash
   cat /var/lib/logstream/metadata.json | jq .
   ```

#### High Latency

1. **Check disk I/O**
   ```bash
   iostat -x 1
   ```

2. **Check inflight operations**
   ```bash
   curl http://localhost:8081/metrics | jq .inflight_appends
   ```

3. **Review Fsync policy** - `FsyncAlways` significantly impacts latency

#### Clients Being Throttled

1. **Check configured limits** in server startup logs
2. **Monitor inflight operations** vs limits
3. **Reduce client concurrency** or increase limits

#### Data Corruption

1. **Run segment verification**
   ```bash
   go run ./cmd/storage-tool segment-verify --segment <path> --checksums
   ```

2. **Enable checksums** for future data:
   ```go
   EnableRecordChecksums: true
   ```

3. **Check for hardware issues** - disk errors, memory errors

### Consumer Group Issues

#### Rebalancing Loop

- Check for session timeout vs heartbeat interval mismatch
- Verify network stability between clients and broker
- Review for clients repeatedly crashing

#### Stuck Consumers

- Check committed offsets:
  ```bash
  cat /var/lib/logstream/offsets.json | jq .
  ```
- Verify topic/partition exists
- Check for offset out of range

## Backup & Restore

### Backup

```bash
# Stop broker or ensure no writes during backup
systemctl stop logstream-broker

# Copy data directory
rsync -av /var/lib/logstream/ /backup/logstream/

# Restart broker
systemctl start logstream-broker
```

### Restore

```bash
# Stop broker
systemctl stop logstream-broker

# Restore data
rsync -av /backup/logstream/ /var/lib/logstream/

# Start broker (will rebuild indexes)
systemctl start logstream-broker
```

## Capacity Planning

### Disk Space

```
Required Space = (messages/day × avg_message_size × retention_days) × 1.1
```

The 1.1 multiplier accounts for:
- Segment file overhead (headers, checksums if enabled)
- Index memory (in-memory, but affects segment files indirectly)
- Temporary space during segment rolling

### Memory

```
Index Memory ≈ (total_messages / IndexIntervalMessages) × 16 bytes per entry
```

Plus:
- Go runtime overhead
- Connection buffers (per-connection)
- Request processing buffers

### Connection Limits

Each client connection uses:
- File descriptors: 1 per connection
- Memory: ~4KB per connection for buffers
- Goroutines: 1 per connection
