package cloud

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"vstore/internal/lsm"
	"vstore/internal/objstore"
	"vstore/internal/wal"
)

func lsmOpts() lsm.Options {
	return lsm.Options{MemtableSize: 32 << 10, L0CompactionTrigger: 3, BaseLevelSize: 128 << 10,
		TableTargetSize: 32 << 10, WAL: wal.Options{Mode: wal.SyncManual}}
}

func fill(t *testing.T, db *lsm.DB, model map[string][]byte, n int, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("b%06d", rng.Intn(3000)))
		if rng.Intn(7) == 0 {
			db.Delete(k)
			delete(model, string(k))
			continue
		}
		v := make([]byte, 64)
		rng.Read(v)
		if err := db.Put(k, v); err != nil {
			t.Fatal(err)
		}
		model[string(k)] = v
	}
}

func equal(t *testing.T, db *lsm.DB, model map[string][]byte) {
	t.Helper()
	n := 0
	db.Scan(nil, nil, func(k, v []byte) bool {
		if !bytes.Equal(model[string(k)], v) {
			t.Fatalf("key %s differs", k)
		}
		n++
		return true
	})
	if n != len(model) {
		t.Fatalf("%d keys, want %d", n, len(model))
	}
}

func clone(m map[string][]byte) map[string][]byte {
	c := map[string][]byte{}
	for k, v := range m {
		c[k] = v
	}
	return c
}

// flaky fails every other Put, to exercise retries.
type flaky struct {
	objstore.Store
	n atomic.Int64
}

func (f *flaky) Put(ctx context.Context, k string, d []byte, s objstore.Checksum) error {
	if f.n.Add(1)%2 == 0 {
		return errors.New("503 SlowDown")
	}
	return f.Store.Put(ctx, k, d, s)
}

func TestUploadRestoreFallbackAndGC(t *testing.T) {
	ctx := context.Background()
	bucketDir := t.TempDir()
	fs, _ := objstore.NewFS(bucketDir)
	store := &flaky{Store: fs}
	db, _ := lsm.Open(t.TempDir(), lsmOpts())
	defer db.Close()
	up, err := NewUploader(ctx, db, Config{Store: store, Prefix: "vols/v1", Keep: 3})
	if err != nil {
		t.Fatal(err)
	}
	model := map[string][]byte{}
	var history []map[string][]byte
	for round := 0; round < 5; round++ {
		fill(t, db, model, 3000, int64(round))
		if err := up.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		history = append(history, clone(model))
	}
	if st := up.Status(); st.Epoch != 5 || st.Deleted == 0 {
		t.Fatalf("status %+v", st)
	}
	// background flush/compaction may still change the file set; once it
	// settles, a round with no changes must not create a new epoch
	for i := 0; i < 50; i++ {
		e := up.Status().Epoch
		up.Sync(ctx)
		if up.Status().Epoch == e {
			break
		}
	}
	e := up.Status().Epoch
	if err := up.Sync(ctx); err != nil || up.Status().Epoch != e {
		t.Fatal("no-op round should not create an epoch")
	}
	latest := up.Status().Epoch
	epochs, _ := listEpochs(ctx, fs, "vols/v1")
	if len(epochs) != 3 {
		t.Fatalf("kept %d manifests", len(epochs))
	}

	// 1. clean restore = latest state
	dir := t.TempDir()
	res, err := Restore(ctx, fs, "vols/v1", dir, 3)
	if err != nil {
		t.Fatal(err)
	}
	r, err := lsm.Open(dir, lsmOpts())
	if err != nil {
		t.Fatal(err)
	}
	equal(t, r, history[4])
	if r.ID() != db.ID() || res.Epoch != latest {
		t.Fatalf("restored lineage/epoch mismatch: %+v", res)
	}
	r.Close()

	// 2. corrupt an object only the newest epoch references → fall back
	m5, _ := fetchManifest(ctx, fs, "vols/v1", latest, 1)
	m4, _ := fetchManifest(ctx, fs, "vols/v1", latest-1, 1)
	var victim string
	for name, o := range m5.Objects {
		if _, shared := m4.Objects[name]; !shared {
			victim = o.Key
			break
		}
	}
	p := filepath.Join(bucketDir, filepath.FromSlash(victim))
	b, _ := os.ReadFile(p)
	b[len(b)-3] ^= 0xff
	os.WriteFile(p, b, 0o644)

	res, err = Restore(ctx, fs, "vols/v1", dir, 3)
	if err != nil {
		t.Fatal(err)
	}
	if res.Epoch != latest-1 || len(res.Skipped) != 1 || !strings.Contains(res.Skipped[0], "checksum") {
		t.Fatalf("expected fallback to previous epoch: %+v", res)
	}
	r, _ = lsm.Open(dir, lsmOpts())
	if latest == 5 {
		equal(t, r, history[3])
	} else {
		equal(t, r, history[4]) // settling rounds changed files, not data
	}
	r.Close()
}

func TestUploaderResumesWithoutReupload(t *testing.T) {
	ctx := context.Background()
	fs, _ := objstore.NewFS(t.TempDir())
	ddir := t.TempDir()
	db, _ := lsm.Open(ddir, lsmOpts())
	model := map[string][]byte{}
	fill(t, db, model, 4000, 9)
	up, _ := NewUploader(ctx, db, Config{Store: fs, Prefix: "p"})
	up.Sync(ctx)
	first := up.Status().Objects
	db.Close()

	db, _ = lsm.Open(ddir, lsmOpts())
	defer db.Close()
	up2, _ := NewUploader(ctx, db, Config{Store: fs, Prefix: "p"})
	fill(t, db, model, 10, 10)
	if err := up2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := up2.Status().Objects; got >= first {
		t.Fatalf("re-uploaded %d objects (first round had %d)", got, first)
	}
	if up2.Status().Epoch != 2 {
		t.Fatalf("epoch %d", up2.Status().Epoch)
	}
}
