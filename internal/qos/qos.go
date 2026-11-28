// Package qos provides token-bucket admission control for IOPS and
// bandwidth. Limiters compose: an IO can be charged against a volume
// limiter and a pool (device) limiter at once, and it waits for the
// slowest of them.
package qos

import (
	"context"
	"sync"
	"time"
)

// Policy describes a rate limit. Zero values mean "unlimited".
type Policy struct {
	IOPS        float64 `json:"iops,omitempty"`
	BytesPerSec float64 `json:"bytes_per_sec,omitempty"`
	BurstIOPS   float64 `json:"burst_iops,omitempty"`
	BurstBytes  float64 `json:"burst_bytes,omitempty"`
}

// Service-class presets.
var (
	Gold      = Policy{IOPS: 50000, BytesPerSec: 800 << 20}
	Silver    = Policy{IOPS: 10000, BytesPerSec: 200 << 20}
	Bronze    = Policy{IOPS: 1000, BytesPerSec: 20 << 20}
	Unlimited = Policy{}
)

type bucket struct {
	rate, burst, tokens float64
}

func (b *bucket) configure(rate, burst, minBurst float64) {
	b.rate = rate
	if rate <= 0 {
		b.burst, b.tokens = 0, 0
		return
	}
	if burst <= 0 {
		burst = rate / 10 // 100ms worth by default
	}
	if burst < minBurst {
		burst = minBurst
	}
	b.burst = burst
	if b.tokens > burst || b.tokens == 0 {
		b.tokens = burst
	}
}

func (b *bucket) refill(dt float64) {
	if b.rate <= 0 {
		return
	}
	b.tokens += b.rate * dt
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
}

// take debits n tokens (going negative = reservation) and returns how long
// the caller must wait for the debt to be repaid.
func (b *bucket) take(n float64) time.Duration {
	if b.rate <= 0 {
		return 0
	}
	b.tokens -= n
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration(-b.tokens / b.rate * float64(time.Second))
}

// Stats reports admitted and throttled traffic.
type Stats struct {
	Ops       uint64        `json:"ops"`
	Bytes     uint64        `json:"bytes"`
	Throttled uint64        `json:"throttled"`
	WaitTime  time.Duration `json:"wait_time"`
	Policy    Policy        `json:"policy"`
}

type Limiter struct {
	mu     sync.Mutex
	policy Policy
	iops   bucket
	bw     bucket
	last   time.Time
	st     Stats
}

func NewLimiter(p Policy) *Limiter {
	l := &Limiter{last: time.Now()}
	l.SetPolicy(p)
	return l
}

func (l *Limiter) SetPolicy(p Policy) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.policy = p
	l.iops.configure(p.IOPS, p.BurstIOPS, 1)
	l.bw.configure(p.BytesPerSec, p.BurstBytes, 64<<10)
}

func (l *Limiter) Policy() Policy {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.policy
}

func (l *Limiter) reserve(n int) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	dt := now.Sub(l.last).Seconds()
	l.last = now
	l.iops.refill(dt)
	l.bw.refill(dt)
	d := l.iops.take(1)
	if d2 := l.bw.take(float64(n)); d2 > d {
		d = d2
	}
	l.st.Ops++
	l.st.Bytes += uint64(n)
	if d > 0 {
		l.st.Throttled++
		l.st.WaitTime += d
	}
	return d
}

func (l *Limiter) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.st
	s.Policy = l.policy
	return s
}

// Wait admits one IO of n bytes through this limiter.
func (l *Limiter) Wait(ctx context.Context, n int) error { return WaitAll(ctx, n, l) }

// WaitAll charges one IO of n bytes to every non-nil limiter and blocks
// until all of them would admit it.
func WaitAll(ctx context.Context, n int, ls ...*Limiter) error {
	var d time.Duration
	for _, l := range ls {
		if l == nil {
			continue
		}
		if w := l.reserve(n); w > d {
			d = w
		}
	}
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
