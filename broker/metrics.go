package broker

import (
	"sync/atomic"
	"time"
)

type Metrics struct {
	bytesIn       atomic.Int64
	bytesOut      atomic.Int64
	requests      atomic.Int64
	diskLatencyNs atomic.Int64
	lastDiskNs    atomic.Int64
	diskOps       atomic.Int64
	inflightApps  atomic.Int64
}

func NewMetrics() *Metrics {
	return &Metrics{}
}

func (m *Metrics) AddBytesIn(n int64) {
	m.bytesIn.Add(n)
}

func (m *Metrics) AddBytesOut(n int64) {
	m.bytesOut.Add(n)
}

func (m *Metrics) IncRequests() {
	m.requests.Add(1)
}

func (m *Metrics) ObserveDiskLatency(d time.Duration) {
	m.diskLatencyNs.Add(d.Nanoseconds())
	m.lastDiskNs.Store(d.Nanoseconds())
	m.diskOps.Add(1)
}

func (m *Metrics) IncInflightAppends() {
	m.inflightApps.Add(1)
}

func (m *Metrics) DecInflightAppends() {
	m.inflightApps.Add(-1)
}

func (m *Metrics) InflightAppends() int64 {
	return m.inflightApps.Load()
}

func (m *Metrics) LastDiskLatency() time.Duration {
	return time.Duration(m.lastDiskNs.Load())
}

type MetricsSnapshot struct {
	BytesIn       int64 `json:"bytes_in"`
	BytesOut      int64 `json:"bytes_out"`
	Requests      int64 `json:"requests"`
	DiskLatencyNs int64 `json:"disk_latency_ns"`
	LastDiskNs    int64 `json:"last_disk_latency_ns"`
	DiskOps       int64 `json:"disk_ops"`
	InflightApps  int64 `json:"inflight_appends"`
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		BytesIn:       m.bytesIn.Load(),
		BytesOut:      m.bytesOut.Load(),
		Requests:      m.requests.Load(),
		DiskLatencyNs: m.diskLatencyNs.Load(),
		LastDiskNs:    m.lastDiskNs.Load(),
		DiskOps:       m.diskOps.Load(),
		InflightApps:  m.inflightApps.Load(),
	}
}
