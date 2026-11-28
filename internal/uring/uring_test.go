//go:build linux

package uring

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestNopAndSQE128(t *testing.T) {
	for _, flags := range []uint32{0, SetupSQE128} {
		r, err := New(8, flags)
		if err != nil {
			t.Skipf("io_uring unavailable: %v", err)
		}
		for i := 0; i < 20; i++ { // wraps the 8-entry ring several times
			s, err := r.SQE()
			if err != nil {
				t.Fatal(err)
			}
			s[0] = OpNop
			s[32] = byte(i)
			if err := r.Submit(1); err != nil {
				t.Fatal(err)
			}
			got := -1
			r.Reap(func(c CQE) { got = int(c.UserData) })
			if got != i {
				t.Fatalf("flags %x: user data %d, want %d", flags, got, i)
			}
		}
		r.Close()
	}
}

func TestFileWriteRead(t *testing.T) {
	r, err := New(16, 0)
	if err != nil {
		t.Skipf("io_uring unavailable: %v", err)
	}
	defer r.Close()
	f, _ := os.Create(filepath.Join(t.TempDir(), "x"))
	defer f.Close()
	want := bytes.Repeat([]byte("io_uring!"), 1000)
	s, _ := r.SQE()
	PrepRW(s, OpWrite, int(f.Fd()), want, 4096, 1)
	if err := r.Submit(1); err != nil {
		t.Fatal(err)
	}
	r.Reap(func(c CQE) {
		if c.UserData != 1 || int(c.Res) != len(want) {
			t.Fatalf("write cqe %+v", c)
		}
	})
	got := make([]byte, len(want))
	// several queued reads completed by one enter
	for i := 0; i < 3; i++ {
		s, _ := r.SQE()
		PrepRW(s, OpRead, int(f.Fd()), got[i*3000:(i+1)*3000], uint64(4096+i*3000), uint64(10+i))
	}
	if err := r.Submit(3); err != nil {
		t.Fatal(err)
	}
	n := r.Reap(func(c CQE) {
		if c.Res != 3000 {
			t.Fatalf("read cqe %+v", c)
		}
	})
	runtime.KeepAlive(got)
	if n != 3 || !bytes.Equal(got, want) {
		t.Fatalf("reaped %d, data equal %v", n, bytes.Equal(got, want))
	}
}

func TestRingFull(t *testing.T) {
	r, err := New(4, 0)
	if err != nil {
		t.Skipf("io_uring unavailable: %v", err)
	}
	defer r.Close()
	for i := 0; i < 4; i++ {
		if _, err := r.SQE(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.SQE(); err != ErrRingFull {
		t.Fatalf("expected ErrRingFull, got %v", err)
	}
}
