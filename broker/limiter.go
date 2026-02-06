package broker

import "sync/atomic"

type connLimiter struct {
	max      int64
	inflight atomic.Int64
}

func newConnLimiter(admission *AdmissionController) *connLimiter {
	if admission == nil || admission.MaxInflightPerConn <= 0 {
		return nil
	}
	return &connLimiter{max: admission.MaxInflightPerConn}
}

func (c *connLimiter) TryAcquire() bool {
	if c == nil {
		return true
	}
	for {
		current := c.inflight.Load()
		if current >= c.max {
			return false
		}
		if c.inflight.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func (c *connLimiter) Release() {
	if c == nil {
		return
	}
	c.inflight.Add(-1)
}

func (c *connLimiter) Inflight() int64 {
	if c == nil {
		return 0
	}
	return c.inflight.Load()
}
