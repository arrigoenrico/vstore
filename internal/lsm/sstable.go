package lsm

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
	"sync/atomic"

	"vstore/internal/bloom"
)

// SSTable layout:
//
//	[data block 0][data block 1]...[bloom filter][index][footer 48B]
//
// data block : entries... + crc32c(4)
// entry      : uvarint klen | key | kind(1) | uvarint seq | uvarint vlen | value
// index      : uvarint len(smallest) | smallest | uvarint nblocks |
//              (uvarint klen | lastKey | uvarint off | uvarint len)* | crc32c(4)
// footer     : bloomOff | bloomLen | indexOff | indexLen | count | magic  (u64 LE each)

const (
	tableMagic      uint64 = 0x5653544f52454c53 // "VSTORELS"
	footerSize             = 48
	targetBlockSize        = 4096
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
	errCorrupt = errors.New("lsm: corrupt sstable")
)

type blockHandle struct {
	lastKey     []byte
	off, length uint64
}

type tableWriter struct {
	f         *os.File
	bw        *bufio.Writer
	path      string
	off       uint64
	block     []byte
	blockLast []byte
	index     []blockHandle
	hashes    [][2]uint64
	smallest  []byte
	count     uint64
	fpr       float64
}

func newTableWriter(path string, fpr float64) (*tableWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableWriter{f: f, bw: bufio.NewWriterSize(f, 256<<10), path: path, fpr: fpr}, nil
}

func (w *tableWriter) add(key []byte, e entry) error {
	if w.count == 0 {
		w.smallest = append([]byte(nil), key...)
	}
	h1, h2 := bloom.Hash(key)
	w.hashes = append(w.hashes, [2]uint64{h1, h2})
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = append(w.block, key...)
	w.block = append(w.block, byte(e.kind))
	w.block = binary.AppendUvarint(w.block, e.seq)
	w.block = binary.AppendUvarint(w.block, uint64(len(e.value)))
	w.block = append(w.block, e.value...)
	w.blockLast = append(w.blockLast[:0], key...)
	w.count++
	if len(w.block) >= targetBlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *tableWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	w.block = binary.LittleEndian.AppendUint32(w.block, crc32.Checksum(w.block, castagnoli))
	if _, err := w.bw.Write(w.block); err != nil {
		return err
	}
	w.index = append(w.index, blockHandle{append([]byte(nil), w.blockLast...), w.off, uint64(len(w.block))})
	w.off += uint64(len(w.block))
	w.block = w.block[:0]
	return nil
}

func (w *tableWriter) estimatedSize() uint64 { return w.off + uint64(len(w.block)) }

func (w *tableWriter) finish() error {
	if err := w.flushBlock(); err != nil {
		return err
	}
	filter := bloom.New(len(w.hashes), w.fpr)
	for _, h := range w.hashes {
		filter.AddHash(h[0], h[1])
	}
	fb := filter.Marshal()
	bloomOff := w.off
	if _, err := w.bw.Write(fb); err != nil {
		return err
	}
	w.off += uint64(len(fb))

	var idx []byte
	idx = binary.AppendUvarint(idx, uint64(len(w.smallest)))
	idx = append(idx, w.smallest...)
	idx = binary.AppendUvarint(idx, uint64(len(w.index)))
	for _, h := range w.index {
		idx = binary.AppendUvarint(idx, uint64(len(h.lastKey)))
		idx = append(idx, h.lastKey...)
		idx = binary.AppendUvarint(idx, h.off)
		idx = binary.AppendUvarint(idx, h.length)
	}
	idx = binary.LittleEndian.AppendUint32(idx, crc32.Checksum(idx, castagnoli))
	indexOff := w.off
	if _, err := w.bw.Write(idx); err != nil {
		return err
	}
	w.off += uint64(len(idx))

	var foot [footerSize]byte
	for i, v := range []uint64{bloomOff, uint64(len(fb)), indexOff, uint64(len(idx)), w.count, tableMagic} {
		binary.LittleEndian.PutUint64(foot[i*8:], v)
	}
	if _, err := w.bw.Write(foot[:]); err != nil {
		return err
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	return w.f.Close()
}

func (w *tableWriter) abort() {
	w.f.Close()
	os.Remove(w.path)
}

// table is an open, immutable SSTable. It is reference counted so that a
// compaction can retire it while readers still hold a snapshot.
type table struct {
	num      uint64
	path     string
	f        *os.File
	size     int64
	index    []blockHandle
	filter   *bloom.Filter
	smallest []byte
	largest  []byte
	count    uint64
	refs     atomic.Int32
	obsolete atomic.Bool
	stats    *counters
}

func openTable(path string, num uint64, st *counters) (*table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	fail := func(e error) (*table, error) { f.Close(); return nil, fmt.Errorf("%s: %w", path, e) }
	fi, err := f.Stat()
	if err != nil {
		return fail(err)
	}
	if fi.Size() < footerSize {
		return fail(errCorrupt)
	}
	var foot [footerSize]byte
	if _, err := f.ReadAt(foot[:], fi.Size()-footerSize); err != nil {
		return fail(err)
	}
	u := func(i int) uint64 { return binary.LittleEndian.Uint64(foot[i*8:]) }
	if u(5) != tableMagic {
		return fail(errCorrupt)
	}
	t := &table{num: num, path: path, f: f, size: fi.Size(), count: u(4), stats: st}
	fb := make([]byte, u(1))
	if _, err := f.ReadAt(fb, int64(u(0))); err != nil {
		return fail(err)
	}
	if t.filter, err = bloom.Unmarshal(fb); err != nil {
		return fail(err)
	}
	ib := make([]byte, u(3))
	if _, err := f.ReadAt(ib, int64(u(2))); err != nil {
		return fail(err)
	}
	if len(ib) < 4 || crc32.Checksum(ib[:len(ib)-4], castagnoli) != binary.LittleEndian.Uint32(ib[len(ib)-4:]) {
		return fail(errCorrupt)
	}
	ib = ib[:len(ib)-4]
	rd := func() ([]byte, bool) {
		n, k := binary.Uvarint(ib)
		if k <= 0 || uint64(len(ib)-k) < n {
			return nil, false
		}
		b := ib[k : k+int(n)]
		ib = ib[k+int(n):]
		return b, true
	}
	ru := func() (uint64, bool) {
		n, k := binary.Uvarint(ib)
		if k <= 0 {
			return 0, false
		}
		ib = ib[k:]
		return n, true
	}
	var ok bool
	if t.smallest, ok = rd(); !ok {
		return fail(errCorrupt)
	}
	nb, ok := ru()
	if !ok {
		return fail(errCorrupt)
	}
	for i := uint64(0); i < nb; i++ {
		var h blockHandle
		if h.lastKey, ok = rd(); !ok {
			return fail(errCorrupt)
		}
		if h.off, ok = ru(); !ok {
			return fail(errCorrupt)
		}
		if h.length, ok = ru(); !ok {
			return fail(errCorrupt)
		}
		t.index = append(t.index, h)
	}
	if len(t.index) > 0 {
		t.largest = t.index[len(t.index)-1].lastKey
	}
	t.refs.Store(1) // the owning version's reference
	return t, nil
}

func (t *table) ref() { t.refs.Add(1) }

func (t *table) unref() {
	if t.refs.Add(-1) == 0 {
		t.f.Close()
		if t.obsolete.Load() {
			os.Remove(t.path)
		}
	}
}

func (t *table) readBlock(i int) ([]byte, error) {
	h := t.index[i]
	buf := make([]byte, h.length)
	if _, err := t.f.ReadAt(buf, int64(h.off)); err != nil {
		return nil, err
	}
	if len(buf) < 4 {
		return nil, errCorrupt
	}
	body := buf[:len(buf)-4]
	if crc32.Checksum(body, castagnoli) != binary.LittleEndian.Uint32(buf[len(buf)-4:]) {
		return nil, fmt.Errorf("%s block %d: %w", t.path, i, errCorrupt)
	}
	t.stats.blockReads.Add(1)
	return body, nil
}

func decodeEntry(b []byte) (key []byte, e entry, rest []byte, err error) {
	kl, n := binary.Uvarint(b)
	if n <= 0 || uint64(len(b)-n) < kl+1 {
		return nil, e, nil, errCorrupt
	}
	b = b[n:]
	key, b = b[:kl], b[kl:]
	e.kind = kind(b[0])
	b = b[1:]
	if e.seq, n = binary.Uvarint(b); n <= 0 {
		return nil, e, nil, errCorrupt
	}
	b = b[n:]
	vl, n := binary.Uvarint(b)
	if n <= 0 || uint64(len(b)-n) < vl {
		return nil, e, nil, errCorrupt
	}
	b = b[n:]
	e.value, rest = b[:vl], b[vl:]
	return key, e, rest, nil
}

func (t *table) get(key []byte) (entry, bool, error) {
	if bytes.Compare(key, t.smallest) < 0 || bytes.Compare(key, t.largest) > 0 {
		return entry{}, false, nil
	}
	if !t.filter.MayContain(key) {
		t.stats.bloomNegatives.Add(1)
		return entry{}, false, nil
	}
	i := sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].lastKey, key) >= 0 })
	if i == len(t.index) {
		return entry{}, false, nil
	}
	b, err := t.readBlock(i)
	if err != nil {
		return entry{}, false, err
	}
	for len(b) > 0 {
		k, e, rest, err := decodeEntry(b)
		if err != nil {
			return entry{}, false, err
		}
		c := bytes.Compare(k, key)
		if c == 0 {
			return e, true, nil
		}
		if c > 0 {
			break
		}
		b = rest
	}
	t.stats.bloomFalsePositives.Add(1)
	return entry{}, false, nil
}

type tableIter struct {
	t    *table
	bi   int
	rest []byte
	k    []byte
	e    entry
	ok   bool
	er   error
}

func (t *table) newIter(start []byte) *tableIter {
	it := &tableIter{t: t, bi: -1}
	if start != nil {
		it.bi = sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].lastKey, start) >= 0 }) - 1
	}
	it.next()
	for it.ok && start != nil && bytes.Compare(it.k, start) < 0 {
		it.next()
	}
	return it
}

func (it *tableIter) next() {
	for len(it.rest) == 0 {
		it.bi++
		if it.bi >= len(it.t.index) {
			it.ok = false
			return
		}
		b, err := it.t.readBlock(it.bi)
		if err != nil {
			it.er, it.ok = err, false
			return
		}
		it.rest = b
	}
	k, e, rest, err := decodeEntry(it.rest)
	if err != nil {
		it.er, it.ok = err, false
		return
	}
	it.k, it.e, it.rest, it.ok = k, e, rest, true
}

func (it *tableIter) valid() bool  { return it.ok }
func (it *tableIter) key() []byte  { return it.k }
func (it *tableIter) entry() entry { return it.e }
func (it *tableIter) err() error   { return it.er }
