package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"vstore/internal/wal"
)

func smallOpts() Options {
	return Options{
		MemtableSize: 32 << 10, L0CompactionTrigger: 3, BaseLevelSize: 128 << 10,
		TableTargetSize: 32 << 10, WAL: wal.Options{Mode: wal.SyncManual},
	}
}

func key(i int) []byte { return []byte(fmt.Sprintf("k%08d", i)) }

func TestPutGetDeleteAcrossFlushAndCompaction(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, smallOpts())
	if err != nil {
		t.Fatal(err)
	}
	model := map[string][]byte{}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		k := key(rng.Intn(3000))
		if rng.Intn(5) == 0 {
			if err := db.Delete(k); err != nil {
				t.Fatal(err)
			}
			delete(model, string(k))
		} else {
			v := make([]byte, 16+rng.Intn(100))
			rng.Read(v)
			if err := db.Put(k, v); err != nil {
				t.Fatal(err)
			}
			model[string(k)] = v
		}
	}
	check := func(db *DB) {
		t.Helper()
		for i := 0; i < 3000; i++ {
			k := key(i)
			got, err := db.Get(k)
			want, ok := model[string(k)]
			if !ok {
				if !errors.Is(err, ErrNotFound) {
					t.Fatalf("%s: expected not found, got %v", k, err)
				}
				continue
			}
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s: mismatch err=%v", k, err)
			}
		}
		n := 0
		var prev []byte
		if err := db.Scan(nil, nil, func(k, v []byte) bool {
			if prev != nil && bytes.Compare(prev, k) >= 0 {
				t.Fatalf("scan out of order")
			}
			prev = append(prev[:0], k...)
			if !bytes.Equal(model[string(k)], v) {
				t.Fatalf("scan value mismatch for %s", k)
			}
			n++
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if n != len(model) {
			t.Fatalf("scan saw %d keys, want %d", n, len(model))
		}
	}
	check(db)
	st := db.Stats()
	if st.Flushes == 0 || st.Compactions == 0 {
		t.Fatalf("expected flushes and compactions, got %+v", st)
	}
	if st.BloomNegatives == 0 {
		t.Fatalf("bloom filters never skipped a table: %+v", st)
	}
	db.Close()

	// recovery: manifest + WAL replay
	db, err = Open(dir, smallOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check(db)
}

func TestRecoveryReplaysUnflushedWAL(t *testing.T) {
	dir := t.TempDir()
	opts := smallOpts()
	opts.MemtableSize = 1 << 30 // never flush
	db, _ := Open(dir, opts)
	for i := 0; i < 500; i++ {
		db.Put(key(i), []byte("v"))
	}
	db.Delete(key(7))
	db.Sync()
	// "crash": do not Close; open a second instance on the same files
	db2, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if _, err := db2.Get(key(499)); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Get(key(7)); !errors.Is(err, ErrNotFound) {
		t.Fatal("delete lost in replay")
	}
	if db2.LastSeq() != 501 {
		t.Fatalf("lastSeq=%d", db2.LastSeq())
	}
}

func TestScanRange(t *testing.T) {
	db, _ := Open(t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 5000; i++ {
		db.Put(key(i), []byte{byte(i)})
	}
	var got []string
	db.Scan(key(100), key(105), func(k, _ []byte) bool { got = append(got, string(k)); return true })
	if len(got) != 5 || got[0] != string(key(100)) || got[4] != string(key(104)) {
		t.Fatalf("range scan got %v", got)
	}
}
