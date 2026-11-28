package journal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReplayCommittedAndIncomplete(t *testing.T) {
	p := filepath.Join(t.TempDir(), "j.log")
	j, _ := Open(p)
	a, _ := j.Begin("a", []byte(`1`))
	j.Commit(a)
	b, _ := j.Begin("b", []byte(`2`))
	j.Abort(b)
	j.Begin("c", []byte(`3`)) // crash before commit
	j.Close()

	// torn trailing garbage
	f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString("deadbeef {\"tx\":9")
	f.Close()

	j, _ = Open(p)
	defer j.Close()
	var committed []string
	inc, err := j.Replay(func(e Entry) error { committed = append(committed, e.Op); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if len(committed) != 1 || committed[0] != "a" {
		t.Fatalf("committed=%v", committed)
	}
	if len(inc) != 1 || inc[0].Op != "c" {
		t.Fatalf("incomplete=%v", inc)
	}
	// tail was truncated and new tx ids continue after the old ones
	tx, _ := j.Begin("d", nil)
	if tx != 4 {
		t.Fatalf("tx=%d", tx)
	}
}
