package source

import (
	"bytes"
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"vstore/internal/wal"
)

type memTarget struct {
	mu      sync.Mutex
	img     []byte
	applied uint64
	slow    time.Duration
}

func (m *memTarget) ApplyRecords(recs []Record, upTo uint64) error {
	time.Sleep(m.slow)
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range recs {
		if r.Data == nil {
			clear(m.img[r.Off : r.Off+r.Len])
		} else {
			copy(m.img[r.Off:], r.Data)
		}
	}
	m.applied = upTo
	return nil
}
func (m *memTarget) AppliedSeq() uint64 { m.mu.Lock(); defer m.mu.Unlock(); return m.applied }
func (m *memTarget) Size() int64        { return int64(len(m.img)) }
func (m *memTarget) snapshot() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]byte(nil), m.img...)
}

const size = 1 << 20

func randomWrites(t *testing.T, d *Disk, model []byte, n int, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < n; i++ {
		l := 1 + rng.Intn(8192)
		off := rng.Int63n(size - int64(l))
		if rng.Intn(8) == 0 {
			if err := d.WriteZeroes(off, int64(l)); err != nil {
				t.Fatal(err)
			}
			clear(model[off : off+int64(l)])
			continue
		}
		b := make([]byte, l)
		rng.Read(b)
		if _, err := d.WriteAt(b, off); err != nil {
			t.Fatal(err)
		}
		copy(model[off:], b)
	}
}

func readImg(t *testing.T, d *Disk) []byte {
	b := make([]byte, d.Size())
	if _, err := d.ReadAt(b, 0); err != nil {
		t.Fatal(err)
	}
	return b
}

func opts() Options {
	return Options{WAL: wal.Options{Mode: wal.SyncManual}, SegmentSize: 64 << 10}
}

func TestJournalRedoAfterCrash(t *testing.T) {
	dir := t.TempDir()
	d, _ := Open(dir, size, opts())
	model := make([]byte, size)
	randomWrites(t, d, model, 500, 1)
	d.Sync()
	// "crash": image writes were never fsynced; simulate them being lost
	os.Truncate(filepath.Join(dir, "source.img"), 0)
	os.Truncate(filepath.Join(dir, "source.img"), size)

	d2, err := Open(dir, size, opts())
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	if !bytes.Equal(readImg(t, d2), model) {
		t.Fatal("journal redo did not restore the image")
	}
	if d2.LastSeq() != 500 || d2.Stats().RedoneOnOpen != 500 {
		t.Fatalf("seq=%d redone=%d", d2.LastSeq(), d2.Stats().RedoneOnOpen)
	}
}

func TestCopierConvergesThroughOverflowAndTrims(t *testing.T) {
	dir := t.TempDir()
	d, _ := Open(dir, size, opts())
	defer d.Close()
	tgt := &memTarget{img: make([]byte, size), slow: 2 * time.Millisecond}
	c := NewCopier(d, tgt, CopierConfig{QueueDepth: 8, TrimEvery: time.Millisecond})
	defer c.Stop()
	model := make([]byte, size)
	randomWrites(t, d, model, 2000, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.WaitForSync(ctx); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(tgt.snapshot(), model) {
		t.Fatal("target differs from source")
	}
	st := c.Status()
	if st.Overflows == 0 || st.CatchUps == 0 {
		t.Fatalf("expected overflow + catch-up: %+v", st)
	}
	time.Sleep(50 * time.Millisecond)
	if s := d.Stats(); s.Segments > 2 {
		t.Fatalf("journal not trimmed: %+v", s)
	}
}

func TestRestartResumesFromJournalAndRebuild(t *testing.T) {
	dir := t.TempDir()
	d, _ := Open(dir, size, opts())
	tgt := &memTarget{img: make([]byte, size)}
	model := make([]byte, size)
	randomWrites(t, d, model, 300, 3) // copier not running: all pending in journal
	d.Close()

	// lose the image: rebuild from target (empty), redo journal on top
	os.Remove(filepath.Join(dir, "source.img"))
	o := opts()
	o.BaseSeq = tgt.AppliedSeq()
	o.Rebuild = func(img *os.File) error { _, err := img.WriteAt(tgt.snapshot(), 0); return err }
	d, err := Open(dir, size, o)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if !d.Stats().Rebuilt || !bytes.Equal(readImg(t, d), model) {
		t.Fatal("rebuild + redo failed")
	}
	c := NewCopier(d, tgt, CopierConfig{})
	defer c.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.WaitForSync(ctx)
	if !bytes.Equal(tgt.snapshot(), model) {
		t.Fatal("copier did not catch up from journal")
	}
}

func TestFullSyncWhenJournalGap(t *testing.T) {
	dir := t.TempDir()
	d, _ := Open(dir, size, opts())
	defer d.Close()
	model := make([]byte, size)
	randomWrites(t, d, model, 400, 4)
	d.Trim(d.LastSeq()) // journal gone, target never saw it
	tgt := &memTarget{img: make([]byte, size)}
	c := NewCopier(d, tgt, CopierConfig{})
	defer c.Stop()
	randomWrites(t, d, model, 50, 5)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.WaitForSync(ctx); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(tgt.snapshot(), model) {
		t.Fatal("full sync did not converge")
	}
	if c.Status().FullSyncs == 0 {
		t.Fatal("expected a full sync")
	}
}
