package bloom

import (
	"fmt"
	"testing"
)

func TestNoFalseNegativesAndFPR(t *testing.T) {
	const n = 20000
	f := New(n, 0.01)
	for i := 0; i < n; i++ {
		f.Add([]byte(fmt.Sprintf("key-%d", i)))
	}
	for i := 0; i < n; i++ {
		if !f.MayContain([]byte(fmt.Sprintf("key-%d", i))) {
			t.Fatalf("false negative for key-%d", i)
		}
	}
	fp := 0
	for i := 0; i < n; i++ {
		if f.MayContain([]byte(fmt.Sprintf("other-%d", i))) {
			fp++
		}
	}
	rate := float64(fp) / n
	if rate > 0.02 {
		t.Fatalf("false positive rate %.4f too high", rate)
	}
	g, err := Unmarshal(f.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	if !g.MayContain([]byte("key-42")) {
		t.Fatal("round-trip lost key")
	}
}
