# Binary Protocol Specification

This document specifies the binary TCP protocol used by LogStream for client-broker communication.

## Overview

LogStream uses a custom binary protocol over TCP. All communication is framed and multiplexed over a single connection. The protocol supports:

- **Produce/Fetch**: Core messaging operations
- **Metadata**: Topic and partition discovery
- **Consumer Groups**: Coordinated consumption with partition assignment
- **Offset Management**: Commit and fetch consumer offsets

## Framing

Each TCP message is framed as:

```
| header_len (uint32) | header bytes | payload_len (uint32) | payload bytes |
```

- All integers are **big-endian**
- Maximum frame size: 10 MiB
- Maximum header size: 64 KiB

## Request Header

```
| api_key (uint16) | version (uint16) | correlation_id (uint32) | client_id_len (uint16) | client_id bytes |
```

| Field | Type | Description |
|-------|------|-------------|
| `api_key` | uint16 | The API being invoked (see API Keys table) |
| `version` | uint16 | Protocol version (currently 1) |
| `correlation_id` | uint32 | Client-assigned request ID, echoed in response |
| `client_id_len` | uint16 | Length of client ID string |
| `client_id` | bytes | UTF-8 encoded client identifier |

## Response Header

```
| api_key (uint16) | version (uint16) | correlation_id (uint32) |
```

Response headers omit the client ID (implicit from the request context).

## API Keys

| Key | Name | Description |
|-----|------|-------------|
| 1 | PRODUCE | Append records to a topic partition |
| 2 | FETCH | Retrieve records starting from an offset |
| 3 | METADATA | List all topics and their partitions |
| 4 | HEARTBEAT | Consumer group heartbeat |
| 5 | COMMIT_OFFSET | Commit consumer group offset |
| 6 | FETCH_OFFSET | Fetch committed offset for a group |
| 7 | JOIN_GROUP | Join a consumer group |
| 8 | SYNC_GROUP | Synchronize partition assignments after join |
| 9 | LEAVE_GROUP | Leave a consumer group |

## Error Codes

| Code | Name | Description |
|------|------|-------------|
| 0 | OK | Request succeeded |
| 1 | UNKNOWN_TOPIC | Topic does not exist |
| 2 | INVALID_PARTITION | Partition does not exist or is out of range |
| 3 | INVALID_REQUEST | Malformed request |
| 4 | THROTTLED | Request rejected due to backpressure |
| 5 | INTERNAL | Internal broker error |
| 6 | GROUP_NOT_FOUND | Consumer group does not exist |
| 7 | UNKNOWN_MEMBER | Member ID not recognized by group |
| 8 | INVALID_GENERATION | Generation ID doesn't match current generation |
| 9 | REBALANCE_IN_PROGRESS | Group is currently rebalancing |

---

## Requests & Responses

### PRODUCE (API Key 1)

Append a batch of records to a topic partition.

**Request Payload:**

```
| topic_len (uint16) | topic bytes | partition (int32) | acks (int16) |
| record_count (uint32) | records... |
```

**Records:**
```
| record_len (uint32) | record bytes | ...
```

| Field | Type | Description |
|-------|------|-------------|
| `topic` | string | Topic name |
| `partition` | int32 | Partition number |
| `acks` | int16 | Acknowledgment mode (reserved, use 1) |
| `record_count` | uint32 | Number of records in batch |
| `records` | repeated | Length-prefixed record payloads |

**Response Payload:**

```
| base_offset (uint64) | error_code (uint16) | throttle_ms (uint32) |
```

| Field | Type | Description |
|-------|------|-------------|
| `base_offset` | uint64 | First offset assigned to the batch |
| `error_code` | uint16 | 0 on success, see Error Codes |
| `throttle_ms` | uint32 | Suggested delay before next request (when throttled) |

---

### FETCH (API Key 2)

Retrieve records from a topic partition starting at an offset.

**Request Payload:**

```
| topic_len (uint16) | topic bytes | partition (int32) |
| offset (uint64) | max_bytes (uint32) |
```

| Field | Type | Description |
|-------|------|-------------|
| `topic` | string | Topic name |
| `partition` | int32 | Partition number |
| `offset` | uint64 | Starting offset to fetch from |
| `max_bytes` | uint32 | Maximum bytes to return |

**Response Payload:**

```
| high_watermark (uint64) | error_code (uint16) |
| record_count (uint32) | records... |
```

**Records:**
```
| record_len (uint32) | record bytes | ...
```

| Field | Type | Description |
|-------|------|-------------|
| `high_watermark` | uint64 | Next offset to fetch (end of log) |
| `error_code` | uint16 | 0 on success |
| `record_count` | uint32 | Number of records returned |
| `records` | repeated | Length-prefixed record payloads |

---

### METADATA (API Key 3)

Retrieve metadata about all topics and partitions.

**Request Payload:** Empty

**Response Payload:**

```
| error_code (uint16) | topic_count (uint32) | topics... |
```

**Topics:**
```
| topic_len (uint16) | topic bytes | partition_count (int32) |
```

| Field | Type | Description |
|-------|------|-------------|
| `error_code` | uint16 | 0 on success |
| `topic_count` | uint32 | Number of topics |
| `topics` | repeated | Topic name and partition count |

---

### HEARTBEAT (API Key 4)

Send a heartbeat for a consumer group member.

**Request Payload:**

```
| group_len (uint16) | group bytes | member_len (uint16) | member bytes |
| generation_id (int32) |
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group ID |
| `member` | string | Member ID (assigned at join) |
| `generation_id` | int32 | Current generation ID |

**Response Payload:**

```
| error_code (uint16) |
```

| Field | Type | Description |
|-------|------|-------------|
| `error_code` | uint16 | 0 on success, REBALANCE_IN_PROGRESS if rebalancing |

---

### COMMIT_OFFSET (API Key 5)

Commit a consumed offset for a consumer group.

**Request Payload:**

```
| group_len (uint16) | group bytes | topic_len (uint16) | topic bytes |
| partition (int32) | offset (uint64) |
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group ID |
| `topic` | string | Topic name |
| `partition` | int32 | Partition number |
| `offset` | uint64 | Offset to commit |

**Response Payload:**

```
| error_code (uint16) |
```

---

### FETCH_OFFSET (API Key 6)

Fetch the last committed offset for a consumer group.

**Request Payload:**

```
| group_len (uint16) | group bytes | topic_len (uint16) | topic bytes |
| partition (int32) |
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group ID |
| `topic` | string | Topic name |
| `partition` | int32 | Partition number |

**Response Payload:**

```
| offset (uint64) | error_code (uint16) |
```

| Field | Type | Description |
|-------|------|-------------|
| `offset` | uint64 | Last committed offset (0 if none) |
| `error_code` | uint16 | 0 on success |

---

### JOIN_GROUP (API Key 7)

Join or rejoin a consumer group.

**Request Payload:**

```
| group_len (uint16) | group bytes | member_len (uint16) | member bytes |
| client_len (uint16) | client bytes | topic_len (uint16) | topic bytes |
| session_timeout_ms (uint32) | heartbeat_interval_ms (uint32) |
| assignor_len (uint16) | assignor bytes |
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group ID |
| `member` | string | Member ID (empty for new member) |
| `client` | string | Client identifier |
| `topic` | string | Topic to consume |
| `session_timeout_ms` | uint32 | Session timeout in milliseconds |
| `heartbeat_interval_ms` | uint32 | Heartbeat interval in milliseconds |
| `assignor` | string | Assignment strategy: "range" or "roundrobin" |

**Response Payload:**

```
| error_code (uint16) | generation_id (int32) |
| leader_len (uint16) | leader bytes | member_len (uint16) | member bytes |
| member_count (uint32) | members... |
```

**Members:**
```
| member_len (uint16) | member bytes | client_len (uint16) | client bytes | ...
```

| Field | Type | Description |
|-------|------|-------------|
| `error_code` | uint16 | 0 on success |
| `generation_id` | int32 | New generation ID |
| `leader` | string | Leader member ID |
| `member` | string | Assigned member ID for this client |
| `member_count` | uint32 | Total members in group |
| `members` | repeated | List of all group members |

---

### SYNC_GROUP (API Key 8)

Synchronize after join to receive partition assignment.

**Request Payload:**

```
| group_len (uint16) | group bytes | member_len (uint16) | member bytes |
| generation_id (int32) |
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group ID |
| `member` | string | Member ID |
| `generation_id` | int32 | Generation ID from join |

**Response Payload:**

```
| error_code (uint16) | generation_id (int32) |
| topic_len (uint16) | topic bytes |
| partition_count (uint32) | partitions... |
```

**Partitions:**
```
| partition (int32) | ...
```

| Field | Type | Description |
|-------|------|-------------|
| `error_code` | uint16 | 0 on success |
| `generation_id` | int32 | Confirmed generation ID |
| `topic` | string | Assigned topic |
| `partitions` | repeated | Assigned partition numbers |

---

### LEAVE_GROUP (API Key 9)

Leave a consumer group gracefully.

**Request Payload:**

```
| group_len (uint16) | group bytes | member_len (uint16) | member bytes |
```

| Field | Type | Description |
|-------|------|-------------|
| `group` | string | Consumer group ID |
| `member` | string | Member ID |

**Response Payload:**

```
| error_code (uint16) |
```

---

## Backpressure

The broker enforces backpressure through multiple mechanisms:

1. **Per-connection in-flight limit**: Limits concurrent requests per TCP connection
2. **Global in-flight limit**: Limits total concurrent append operations
3. **Disk latency guardrail**: Throttles when disk latency exceeds threshold

When throttled, PRODUCE responses return:
- `error_code = THROTTLED (4)`
- Non-zero `throttle_ms`

### Client Behavior Guidelines

1. **Honor throttle_ms**: Wait at least the specified duration before retrying
2. **Exponential backoff**: Apply backoff for consecutive throttles
3. **Batch reduction**: Reduce batch size when throttled
4. **Gradual recovery**: Grow batch size cautiously after successful responses

---

## Golden Test Vectors

### Produce Request Frame (hex)

Request to produce 2 records ("first", "second") to topic "logs", partition 0:

```
00000014000100010000002a000a70726f64756365722d310000002300046c6f677300000000000100000002000000056669727374000000067365636f6e64
```

**Breakdown:**
- Header length: `00000014` (20 bytes)
- API key: `0001` (PRODUCE)
- Version: `0001`
- Correlation ID: `0000002a` (42)
- Client ID length: `000a`
- Client ID: `70726f64756365722d31` ("producer-1")
- Payload length: `00000023` (35 bytes)
- Topic length: `0004`
- Topic: `6c6f6773` ("logs")
- Partition: `00000000` (0)
- Acks: `0001`
- Record count: `00000002` (2)
- Record 1 length: `00000005`, payload: `6669727374` ("first")
- Record 2 length: `00000006`, payload: `7365636f6e64` ("second")

### Fetch Request Frame (hex)

Request to fetch from topic "logs", partition 0, offset 0, max 1024 bytes:

```
00000014000200010000002b000a636f6e73756d65722d310000001600046c6f677300000000000000000000000000000400
```

### Produce Response Frame (hex)

Success response with base offset 12, no throttle:

```
0000000a000100010000002a00000000000e000000000000000c000000000000
```

**Breakdown:**
- Header length: `0000000a` (10 bytes)
- API key: `0001` (PRODUCE)
- Version: `0001`
- Correlation ID: `0000002a` (42)
- Payload contains:
  - Base offset: `000000000000000c` (12)
  - Error code: `0000` (OK)
  - Throttle ms: `00000000` (0)
