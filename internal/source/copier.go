package source

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"vstore/internal/qos"
)

// Target is the virtual disk that receives the copied writes.
type Target interface {
	// ApplyRecords atomically applies recs (in order) and durably records
	// upTo as the last source seq it reflects.
	ApplyRecords(recs []Record, upTo uint64) error
	AppliedSeq() uint64
	Size() int64
}

type CopierConfig struct {
	QueueDepth int           // live records buffered (default 4096)
	MaxBatch   int           // records per target batch (default 256)
	Limiter    *qos.Limiter  // background copy throttle
	Poll       time.Duration // lag check interval (default 20ms)
	TrimEvery  time.Duration // journal trim interval (default 250ms)
}

type CopierStatus struct {
	State       string `json:"state"`
	SourceSeq   uint64 `json:"source_seq"`
	AppliedSeq  uint64 `json:"applied_seq"`
	LagRecords  uint64 `json:"lag_records"`
	Queued      int    `json:"queued"`
	CopiedBytes uint64 `json:"copied_bytes"`
	CatchUps    uint64 `json:"journal_catchups"`
	FullSyncs   uint64 `json:"full_syncs"`
	Overflows   uint64 `json:"overflows"`
	LastError   string `json:"last_error,omitempty"`
}

// Copier asynchronously applies journal records to the target.
//
// Fast path: records arrive through a bounded in-memory queue.
// Catch-up: if the queue overflowed, the copier restarted, or a gap is seen,
// records are re-read from the on-disk journal.
// Full sync: if the journal no longer holds what the target needs (e.g. the
// target was restored from an older cloud copy), the whole source image is
// copied, then the journal tail.
type Copier struct {
	src *Disk
	dst Target
	cfg CopierConfig

	queue chan Record
	kick  chan struct{}
	stop  chan struct{}
	wg    sync.WaitGroup

	applied   atomic.Uint64
	copiedB   atomic.Uint64
	catchUps  atomic.Uint64
	fullSyncs atomic.Uint64
	overflows atomic.Uint64
	syncing   atomic.Bool
	lastErr   atomic.Value
	lastTrim  time.Time
}

func NewCopier(src *Disk, dst Target, cfg CopierConfig) *Copier {
	if cfg.QueueDepth <= 0 {
		cfg.QueueDepth = 4096
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 256
	}
	if cfg.Poll <= 0 {
		cfg.Poll = 20 * time.Millisecond
	}
	if cfg.TrimEvery <= 0 {
		cfg.TrimEvery = 250 * time.Millisecond
	}
	c := &Copier{src: src, dst: dst, cfg: cfg,
		queue: make(chan Record, cfg.QueueDepth), kick: make(chan struct{}, 1), stop: make(chan struct{})}
	c.applied.Store(dst.AppliedSeq())
	src.SetFeed(c.enqueue)
	c.wg.Add(1)
	go c.loop()
	c.signal()
	return c
}

func (c *Copier) signal() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func (c *Copier) enqueue(r Record) {
	select {
	case c.queue <- r:
	default:
		c.overflows.Add(1) // dropped: the journal still has it
		c.signal()
	}
}

func (c *Copier) loop() {
	defer c.wg.Done()
	t := time.NewTicker(c.cfg.Poll)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case r := <-c.queue:
			batch := []Record{r}
		more:
			for len(batch) < c.cfg.MaxBatch {
				select {
				case r := <-c.queue:
					batch = append(batch, r)
				default:
					break more
				}
			}
			c.applyLive(batch)
		case <-c.kick:
			c.catchUp()
		case <-t.C:
			if c.src.LastSeq() > c.applied.Load() && len(c.queue) == 0 {
				c.catchUp()
			}
		}
		c.maybeTrim()
	}
}

func (c *Copier) setErr(err error) {
	if err != nil {
		c.lastErr.Store(err.Error())
	}
}

func (c *Copier) applyLive(batch []Record) {
	expect := c.applied.Load() + 1
	run := batch[:0]
	for _, r := range batch {
		if r.Seq < expect {
			continue // already applied (e.g. by a catch-up)
		}
		if r.Seq != expect {
			c.catchUp() // gap: something was dropped
			return
		}
		run = append(run, r)
		expect++
	}
	if len(run) > 0 {
		c.setErr(c.apply(run, run[len(run)-1].Seq))
	}
}

func (c *Copier) apply(recs []Record, upTo uint64) error {
	var n int
	for _, r := range recs {
		n += len(r.Data) + 25
	}
	if err := qos.WaitAll(context.Background(), n, c.cfg.Limiter); err != nil {
		return err
	}
	if err := c.dst.ApplyRecords(recs, upTo); err != nil {
		return err
	}
	if upTo > c.applied.Load() {
		c.applied.Store(upTo)
	}
	c.copiedB.Add(uint64(n))
	return nil
}

func (c *Copier) catchUp() {
	target := c.src.LastSeq()
	expect := c.applied.Load() + 1
	if target < expect {
		return
	}
	c.catchUps.Add(1)
	var buf []Record
	gap := false
	err := c.src.ReadFrom(expect, func(r Record) error {
		if r.Seq < expect {
			return nil
		}
		if r.Seq != expect {
			gap = true
			return errStop
		}
		buf = append(buf, r)
		expect++
		if len(buf) >= c.cfg.MaxBatch {
			if err := c.apply(buf, buf[len(buf)-1].Seq); err != nil {
				return err
			}
			buf = nil
		}
		return nil
	})
	if err == errStop {
		err = nil
	}
	if err == nil && len(buf) > 0 {
		err = c.apply(buf, buf[len(buf)-1].Seq)
	}
	if err != nil {
		c.setErr(err)
		return
	}
	if gap || c.applied.Load() < target {
		c.setErr(c.fullSync())
	}
}

var errStop = fmt.Errorf("stop")

// fullSync copies the whole source image to the target, then lets the
// normal path apply journal records written meanwhile. Writes racing with
// the image read have seq > mark and are re-applied afterwards, so the
// target converges.
func (c *Copier) fullSync() error {
	c.fullSyncs.Add(1)
	c.syncing.Store(true)
	defer c.syncing.Store(false)
	mark := c.src.LastSeq()
	const chunk = 1 << 20
	size := c.src.Size()
	var batch []Record
	for off := int64(0); off < size; off += chunk {
		select {
		case <-c.stop:
			return fmt.Errorf("copier stopped during full sync")
		default:
		}
		n := min(int64(chunk), size-off)
		buf := make([]byte, n)
		if _, err := c.src.ReadAt(buf, off); err != nil {
			return err
		}
		batch = append(batch, Record{Off: off, Len: n, Data: buf})
		if len(batch) == 8 || off+n >= size {
			upTo := c.applied.Load() // progress is only claimed at the end
			if off+n >= size {
				upTo = mark
			}
			if err := c.apply(batch, upTo); err != nil {
				return err
			}
			batch = nil
		}
	}
	return nil
}

func (c *Copier) maybeTrim() {
	if time.Since(c.lastTrim) < c.cfg.TrimEvery {
		return
	}
	c.lastTrim = time.Now()
	c.setErr(c.src.Trim(c.applied.Load()))
}

// WaitForSync blocks until the target has applied every write acknowledged
// by the source so far.
func (c *Copier) WaitForSync(ctx context.Context) error {
	want := c.src.LastSeq()
	t := time.NewTicker(time.Millisecond)
	defer t.Stop()
	for c.applied.Load() < want {
		select {
		case <-ctx.Done():
			return fmt.Errorf("target sync: %w (applied %d of %d)", ctx.Err(), c.applied.Load(), want)
		case <-t.C:
		}
	}
	return nil
}

func (c *Copier) Applied() uint64 { return c.applied.Load() }

func (c *Copier) Status() CopierStatus {
	s, a := c.src.LastSeq(), c.applied.Load()
	st := CopierStatus{State: "in-sync", SourceSeq: s, AppliedSeq: a, Queued: len(c.queue),
		CopiedBytes: c.copiedB.Load(), CatchUps: c.catchUps.Load(), FullSyncs: c.fullSyncs.Load(),
		Overflows: c.overflows.Load()}
	if s > a {
		st.LagRecords = s - a
		st.State = "copying"
	}
	if c.syncing.Load() {
		st.State = "full-sync"
	}
	if e, ok := c.lastErr.Load().(string); ok {
		st.LastError = e
	}
	return st
}

// Stop halts copying. Unapplied records remain in the journal and are
// picked up by the next copier.
func (c *Copier) Stop() {
	select {
	case <-c.stop:
		return
	default:
	}
	c.src.SetFeed(nil)
	close(c.stop)
	c.wg.Wait()
}
