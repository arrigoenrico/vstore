package lsm

import "bytes"

type kind uint8

const (
	kindPut    kind = 1
	kindDelete kind = 2
)

type entry struct {
	seq   uint64
	kind  kind
	value []byte
}

const maxHeight = 12

type slNode struct {
	key  []byte
	e    entry
	next []*slNode
}

// skiplist is the in-memory sorted memtable. It keeps only the newest
// version of each key. It is not internally synchronized: the DB mutex
// guards the mutable memtable, and an immutable memtable is read-only.
type skiplist struct {
	head   *slNode
	height int
	rnd    uint64
	n      int
	bytes  int
}

func newSkiplist() *skiplist {
	return &skiplist{head: &slNode{next: make([]*slNode, maxHeight)}, height: 1, rnd: 0x2545F4914F6CDD1D}
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < maxHeight {
		s.rnd ^= s.rnd << 13
		s.rnd ^= s.rnd >> 7
		s.rnd ^= s.rnd << 17
		if s.rnd&3 != 0 {
			break
		}
		h++
	}
	return h
}

func (s *skiplist) findGE(key []byte, prev []*slNode) *slNode {
	x := s.head
	for lvl := s.height - 1; lvl >= 0; lvl-- {
		for nx := x.next[lvl]; nx != nil && bytes.Compare(nx.key, key) < 0; nx = x.next[lvl] {
			x = nx
		}
		if prev != nil {
			prev[lvl] = x
		}
	}
	return x.next[0]
}

func (s *skiplist) put(key []byte, e entry) {
	var prev [maxHeight]*slNode
	n := s.findGE(key, prev[:])
	if n != nil && bytes.Equal(n.key, key) {
		s.bytes += len(e.value) - len(n.e.value)
		n.e = e
		return
	}
	h := s.randomHeight()
	if h > s.height {
		for i := s.height; i < h; i++ {
			prev[i] = s.head
		}
		s.height = h
	}
	nn := &slNode{key: key, e: e, next: make([]*slNode, h)}
	for i := 0; i < h; i++ {
		nn.next[i] = prev[i].next[i]
		prev[i].next[i] = nn
	}
	s.n++
	s.bytes += len(key) + len(e.value) + 48
}

func (s *skiplist) get(key []byte) (entry, bool) {
	n := s.findGE(key, nil)
	if n != nil && bytes.Equal(n.key, key) {
		return n.e, true
	}
	return entry{}, false
}

// snapshotRange copies [start,end) into a slice iterator so scans do not
// race with concurrent writers.
func (s *skiplist) snapshotRange(start, end []byte) *sliceIter {
	it := &sliceIter{}
	var n *slNode
	if start == nil {
		n = s.head.next[0]
	} else {
		n = s.findGE(start, nil)
	}
	for ; n != nil; n = n.next[0] {
		if end != nil && bytes.Compare(n.key, end) >= 0 {
			break
		}
		it.keys = append(it.keys, n.key)
		it.ents = append(it.ents, n.e)
	}
	return it
}

// sliceIter iterates a sorted, materialized list of entries.
type sliceIter struct {
	keys [][]byte
	ents []entry
	i    int
}

func (it *sliceIter) valid() bool  { return it.i < len(it.keys) }
func (it *sliceIter) key() []byte  { return it.keys[it.i] }
func (it *sliceIter) entry() entry { return it.ents[it.i] }
func (it *sliceIter) next()        { it.i++ }
func (it *sliceIter) err() error   { return nil }
