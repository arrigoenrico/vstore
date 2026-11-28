package lsm

import (
	"bytes"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

func TestSnapshotRebuildsExactState(t *testing.T) {
	db, err := Open(t.TempDir(), smallOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rng := rand.New(rand.NewSource(3))
	model := map[string][]byte{}
	write := func(n int) {
		for i := 0; i < n; i++ {
			k := key(rng.Intn(2000))
			if rng.Intn(6) == 0 {
				db.Delete(k)
				delete(model, string(k))
				continue
			}
			v := make([]byte, 40)
			rng.Read(v)
			db.Put(k, v)
			model[string(k)] = v
		}
	}
	write(8000)
	snap, err := db.SealAndPin()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{}
	for k, v := range model {
		want[k] = v
	}
	write(8000) // flushes + compactions retire pinned files meanwhile

	dir := t.TempDir()
	for _, lvl := range snap.Levels {
		for _, n := range lvl {
			b, err := snap.ReadTable(n)
			if err != nil {
				t.Fatal(err)
			}
			p := filepath.Join(dir, snap.TableName(n))
			os.WriteFile(p, b, 0o644)
			if err := VerifyTable(p); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, n := range snap.Logs {
		b, _ := snap.ReadLog(n)
		p := filepath.Join(dir, snap.LogName(n))
		os.WriteFile(p, b, 0o644)
		if err := VerifyLog(p); err != nil {
			t.Fatal(err)
		}
	}
	WriteManifest(dir, Manifest{ID: snap.ID, NextFileNum: snap.NextFileNum, LastSeq: snap.LastSeq,
		LogNumber: snap.LogNumber, Levels: snap.Levels})
	snap.Release()

	r, err := Open(dir, smallOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.ID() != db.ID() || r.LastSeq() != snap.LastSeq {
		t.Fatalf("id/seq mismatch: %s/%d vs %s/%d", r.ID(), r.LastSeq(), db.ID(), snap.LastSeq)
	}
	n := 0
	r.Scan(nil, nil, func(k, v []byte) bool {
		if !bytes.Equal(want[string(k)], v) {
			t.Fatalf("key %s differs", k)
		}
		n++
		return true
	})
	if n != len(want) {
		t.Fatalf("restored %d keys, want %d", n, len(want))
	}
	if _, err := r.Get(key(1)); err != nil && !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
}
