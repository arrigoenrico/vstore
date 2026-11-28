package lsm

import (
	"bytes"
	"container/heap"
)

type iterator interface {
	valid() bool
	key() []byte
	entry() entry
	next()
	err() error
}

// mergeIter merges sorted iterators. Iterators earlier in the slice are
// newer; for duplicate keys only the newest version is surfaced.
type mergeIter struct {
	its []iterator
	h   mergeHeap
	k   []byte
	e   entry
	ok  bool
	er  error
}

type mergeHeap struct {
	its []iterator
	idx []int
}

func (h mergeHeap) Len() int { return len(h.idx) }
func (h mergeHeap) Less(a, b int) bool {
	c := bytes.Compare(h.its[h.idx[a]].key(), h.its[h.idx[b]].key())
	if c != 0 {
		return c < 0
	}
	return h.idx[a] < h.idx[b]
}
func (h mergeHeap) Swap(a, b int) { h.idx[a], h.idx[b] = h.idx[b], h.idx[a] }
func (h *mergeHeap) Push(x any)   { h.idx = append(h.idx, x.(int)) }
func (h *mergeHeap) Pop() any {
	x := h.idx[len(h.idx)-1]
	h.idx = h.idx[:len(h.idx)-1]
	return x
}

func newMergeIter(its []iterator) *mergeIter {
	m := &mergeIter{its: its, h: mergeHeap{its: its}}
	for i, it := range its {
		if it.err() != nil {
			m.er = it.err()
		}
		if it.valid() {
			m.h.idx = append(m.h.idx, i)
		}
	}
	heap.Init(&m.h)
	m.next()
	return m
}

func (m *mergeIter) next() {
	if m.er != nil || m.h.Len() == 0 {
		m.ok = false
		return
	}
	top := m.its[m.h.idx[0]]
	m.k = append([]byte(nil), top.key()...)
	m.e = top.entry()
	for m.h.Len() > 0 {
		i := m.h.idx[0]
		it := m.its[i]
		if !bytes.Equal(it.key(), m.k) {
			break
		}
		it.next()
		if it.err() != nil {
			m.er = it.err()
			m.ok = false
			return
		}
		if it.valid() {
			heap.Fix(&m.h, 0)
		} else {
			heap.Pop(&m.h)
		}
	}
	m.ok = true
}

func (m *mergeIter) valid() bool  { return m.ok }
func (m *mergeIter) key() []byte  { return m.k }
func (m *mergeIter) entry() entry { return m.e }
func (m *mergeIter) err() error   { return m.er }
