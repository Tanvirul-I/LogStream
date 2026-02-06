# Load Testing Guide

This document describes how to load test the LogStream broker, verify backpressure behavior, and identify performance bottlenecks.

## Built-in Tests

### Backpressure Spike Test

The broker includes a load-focused test that pushes a burst of PRODUCE requests over a single connection to trigger per-connection throttling. It validates that throttled responses are returned during the spike and the broker remains responsive.

```bash
go test ./broker -run TestBackpressureSpike -count=1 -v
```

**What it tests:**
- Sends concurrent PRODUCE requests exceeding `MaxInflightPerConn`
- Verifies `THROTTLED` error codes are returned
- Confirms `throttle_ms` values are set appropriately
- Validates broker stability under burst load

### Soak Test (Append/Fetch)

The soak test continuously appends and fetches records to verify long-running stability:

```bash
go test -tags=soak ./broker -run TestSoakAppendFetch -v
```

**What it tests:**
- Continuous append operations at high volume
- Concurrent fetch operations reading back data
- Segment rolling and retention under load
- Memory stability over extended periods

## Benchmarking

### Storage Microbenchmarks

Measure raw storage layer performance:

```bash
# Run all storage benchmarks
go test -bench . ./storage

# Specific benchmarks with memory allocation stats
go test -bench BenchmarkAppend -benchmem ./storage
go test -bench BenchmarkFetch -benchmem ./storage
go test -bench BenchmarkSeek -benchmem ./storage
go test -bench BenchmarkRecovery -benchmem ./storage
```

### Interpreting Results

```
BenchmarkAppend-8     100000   15234 ns/op   2048 B/op   12 allocs/op
```

- `100000`: Number of iterations
- `15234 ns/op`: Nanoseconds per operation
- `2048 B/op`: Bytes allocated per operation
- `12 allocs/op`: Allocations per operation

## Manual Load Testing

### Simple Producer Load

Create a simple Go program to hammer the broker:

```go
package main

import (
    "fmt"
    "net"
    "sync"
    "time"
)

func main() {
    var wg sync.WaitGroup
    start := time.Now()
    
    for i := 0; i < 10; i++ { // 10 concurrent connections
        wg.Add(1)
        go func(id int) {
            defer wg.Done()
            conn, _ := net.Dial("tcp", "localhost:9092")
            defer conn.Close()
            
            for j := 0; j < 10000; j++ { // 10k messages per connection
                // Send PRODUCE request...
            }
        }(i)
    }
    
    wg.Wait()
    fmt.Printf("Sent 100k messages in %v\n", time.Since(start))
}
```

### Monitoring During Load

While running load tests, monitor the broker metrics:

```bash
# Continuous metrics polling
watch -n 1 'curl -s http://localhost:8081/metrics | jq .'
```

Key metrics to watch:

| Metric | What to Look For |
|--------|-----------------|
| `bytes_in` | Should grow steadily under produce load |
| `bytes_out` | Should grow during fetch load |
| `requests` | Total request count |
| `disk_latency_ns` | Spikes indicate I/O pressure |
| `last_disk_latency_ns` | Current disk latency for throttle decisions |
| `inflight_appends` | Should stay below `MaxInflightGlobal` |

## Throttle Testing

### Triggering Throttles

To test throttle behavior, configure aggressive limits:

```go
serverCfg := broker.ServerConfig{
    MaxInflightPerConn: 5,    // Very low for testing
    MaxInflightGlobal:  10,   // Very low for testing
    MaxDiskLatency:     1 * time.Millisecond, // Very sensitive
    BaseThrottle:       100 * time.Millisecond,
    MaxThrottle:        2 * time.Second,
}
```

Then send a burst of concurrent requests and observe:
1. Initial requests succeed with `error_code = 0`
2. Subsequent requests return `error_code = 4` (THROTTLED)
3. `throttle_ms` increases under sustained pressure

### Client-Side Throttle Handling

Test that your clients properly handle throttle responses:

```go
resp, _ := sendProduce(batch)
if resp.ErrorCode == 4 { // THROTTLED
    time.Sleep(time.Duration(resp.ThrottleMs) * time.Millisecond)
    // Apply exponential backoff for consecutive throttles
    // Reduce batch size
}
```

## Performance Tuning

### Storage Layer

| Symptom | Tuning Action |
|---------|--------------|
| High disk I/O | Increase `MaxSegmentBytes` to reduce file opens |
| Slow seeks | Decrease `IndexIntervalMessages` for denser index |
| Memory pressure | Increase `IndexIntervalMessages` to reduce index size |
| Data loss concerns | Set `FsyncPolicy = FsyncInterval` with small interval |

### Broker Layer

| Symptom | Tuning Action |
|---------|--------------|
| Request queuing | Increase `MaxInflightPerConn` |
| OOM under load | Decrease `MaxInflightGlobal` |
| Premature throttling | Increase `MaxDiskLatency` |
| Slow recovery from spikes | Decrease `BaseThrottle` |

## Profiling

### CPU Profiling

```bash
go test -cpuprofile cpu.prof -bench BenchmarkAppend ./storage
go tool pprof cpu.prof
```

### Memory Profiling

```bash
go test -memprofile mem.prof -bench BenchmarkAppend ./storage
go tool pprof mem.prof
```

### Trace Analysis

```bash
go test -trace trace.out -bench BenchmarkAppend ./storage
go tool trace trace.out
```

## Stress Test Scenarios

### 1. Connection Storm

Test broker behavior when many clients connect simultaneously:

```bash
for i in {1..100}; do
  (echo "connecting..." | nc localhost 9092 &)
done
```

### 2. Large Message Test

Test handling of maximum-size messages:

```go
largePayload := make([]byte, 9*1024*1024) // Near 10MB frame limit
// Send produce request with largePayload
```

### 3. Slow Consumer Test

Test that slow consumers don't block producers:

```go
// Consumer that sleeps between fetches
for {
    records, _ := fetch(offset)
    time.Sleep(5 * time.Second) // Simulate slow processing
    offset = nextOffset
}
```

### 4. Crash Recovery Test

Test recovery performance after simulated crash:

```bash
# Run broker with data
go run ./cmd/broker --data-dir ./data

# Kill broker (simulate crash)
kill -9 $BROKER_PID

# Time the recovery
time go run ./cmd/broker --data-dir ./data
```
