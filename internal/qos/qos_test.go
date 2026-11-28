package qos

import (
	"context"
	"testing"
	"time"
)

func TestIOPSLimit(t *testing.T) {
	l := NewLimiter(Policy{IOPS: 200, BurstIOPS: 1})
	start := time.Now()
	for i := 0; i < 41; i++ {
		l.Wait(context.Background(), 0)
	}
	el := time.Since(start)
	if el < 180*time.Millisecond || el > 400*time.Millisecond {
		t.Fatalf("41 ops at 200 IOPS took %v, want ~200ms", el)
	}
	if l.Stats().Throttled == 0 {
		t.Fatal("expected throttling")
	}
}

func TestBandwidthLimitAndComposition(t *testing.T) {
	vol := NewLimiter(Policy{BytesPerSec: 10 << 20, BurstBytes: 64 << 10})
	dev := NewLimiter(Policy{BytesPerSec: 5 << 20, BurstBytes: 64 << 10}) // stricter
	start := time.Now()
	for i := 0; i < 10; i++ { // 640 KiB through a 5 MiB/s device ≈ 115ms
		WaitAll(context.Background(), 64<<10, vol, dev)
	}
	el := time.Since(start)
	if el < 90*time.Millisecond {
		t.Fatalf("device limit not enforced: %v", el)
	}
}

func TestUnlimitedAndCancel(t *testing.T) {
	l := NewLimiter(Unlimited)
	for i := 0; i < 10000; i++ {
		l.Wait(context.Background(), 1<<20)
	}
	slow := NewLimiter(Policy{IOPS: 1, BurstIOPS: 1})
	slow.Wait(context.Background(), 0)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := slow.Wait(ctx, 0); err == nil {
		t.Fatal("expected context error")
	}
}
