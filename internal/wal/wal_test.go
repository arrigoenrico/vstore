package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestReplayStopsAtTornTail(t *testing.T) {
	p := filepath.Join(t.TempDir(), "000001.log")
	w, err := Create(p, Options{Mode: SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if err := w.Append([]byte(fmt.Sprintf("record-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	w.Close()

	// simulate a crash mid-write: chop the last record in half
	fi, _ := os.Stat(p)
	os.Truncate(p, fi.Size()-5)

	var got []string
	res, err := Replay(p, func(b []byte) error { got = append(got, string(b)); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if !res.Truncated || len(got) != 99 || got[98] != "record-098" {
		t.Fatalf("got %d records truncated=%v", len(got), res.Truncated)
	}
}

func TestReplayStopsAtCorruption(t *testing.T) {
	p := filepath.Join(t.TempDir(), "000001.log")
	w, _ := Create(p, Options{Mode: SyncManual})
	w.Append([]byte("good"))
	w.Append([]byte("bad!"))
	w.Close()
	b, _ := os.ReadFile(p)
	b[len(b)-1] ^= 0xff
	os.WriteFile(p, b, 0o644)
	n := 0
	res, _ := Replay(p, func([]byte) error { n++; return nil })
	if n != 1 || !res.Truncated {
		t.Fatalf("n=%d truncated=%v", n, res.Truncated)
	}
}
