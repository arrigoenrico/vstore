// Package lsm implements a log-structured merge-tree key/value engine:
//
//   - writes go to a WAL segment, then a skiplist memtable
//   - full memtables are frozen and flushed to L0 SSTables in the background
//   - leveled compaction merges L0 -> L1 -> ... Ln, dropping shadowed
//     versions and (at the bottom level) tombstones
//   - every SSTable carries a bloom filter, so point lookups skip tables
//     that cannot contain the key
//   - a MANIFEST (atomically replaced) records the level layout; recovery
//     loads it and replays any WAL segments not yet flushed
package lsm

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"vstore/internal/wal"
)

var (
	ErrClosed   = errors.New("lsm: database closed")
	ErrNotFound = errors.New("lsm: not found")
)

type Options struct {
	MemtableSize        int     // bytes before a memtable is frozen (default 4 MiB)
	L0CompactionTrigger int     // number of L0 tables that triggers L0->L1 (default 4)
	BaseLevelSize       int64   // max bytes in L1 (default 16 MiB)
	LevelMultiplier     int64   // growth factor per level (default 10)
	TableTargetSize     uint64  // target SSTable size for compaction output (default 2 MiB)
	MaxLevels           int     // default 5
	BloomFPR            float64 // default 0.01
	WAL                 wal.Options
}

func (o *Options) fill() {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.BaseLevelSize <= 0 {
		o.BaseLevelSize = 16 << 20
	}
	if o.LevelMultiplier <= 1 {
		o.LevelMultiplier = 10
	}
	if o.TableTargetSize == 0 {
		o.TableTargetSize = 2 << 20
	}
	if o.MaxLevels < 2 {
		o.MaxLevels = 5
	}
	if o.BloomFPR <= 0 {
		o.BloomFPR = 0.01
	}
}

type counters struct {
	flushes, compactions, trivialMoves    atomic.Uint64
	bloomNegatives, bloomFalsePositives   atomic.Uint64
	blockReads, writeStalls, bytesFlushed atomic.Uint64
	bytesCompacted                        atomic.Uint64
}

// Stats is a point-in-time view of engine internals.
type Stats struct {
	LastSeq             uint64
	MemtableBytes       int
	LevelTables         []int
	LevelBytes          []int64
	Flushes             uint64
	Compactions         uint64
	TrivialMoves        uint64
	BloomNegatives      uint64 // table probes avoided by bloom filters
	BloomFalsePositives uint64
	BlockReads          uint64
	WriteStalls         uint64
	BytesFlushed        uint64
	BytesCompacted      uint64
}

// Manifest is the persistent description of the tree. It is also what the
// cloud tier reconstructs on restore.
type Manifest struct {
	ID          string     `json:"id"` // lineage id, stable across restores
	NextFileNum uint64     `json:"next_file_num"`
	LastSeq     uint64     `json:"last_seq"`
	LogNumber   uint64     `json:"log_number"`
	Levels      [][]uint64 `json:"levels"`
}

// Batch is an atomic group of writes. Keys and values are copied.
type Batch struct {
	ops   []batchOp
	bytes int
}

type batchOp struct {
	kind       kind
	key, value []byte
}

func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, batchOp{kindPut, clone(key), clone(value)})
	b.bytes += len(key) + len(value)
}

func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, batchOp{kindDelete, clone(key), nil})
	b.bytes += len(key)
}

func (b *Batch) Len() int   { return len(b.ops) }
func (b *Batch) Bytes() int { return b.bytes }
func (b *Batch) Reset()     { b.ops, b.bytes = b.ops[:0], 0 }

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append(make([]byte, 0, len(b)), b...)
}

func encodeBatch(first uint64, b *Batch) []byte {
	buf := make([]byte, 8, 16+b.bytes+len(b.ops)*8)
	binary.LittleEndian.PutUint64(buf, first)
	buf = binary.AppendUvarint(buf, uint64(len(b.ops)))
	for _, op := range b.ops {
		buf = append(buf, byte(op.kind))
		buf = binary.AppendUvarint(buf, uint64(len(op.key)))
		buf = append(buf, op.key...)
		buf = binary.AppendUvarint(buf, uint64(len(op.value)))
		buf = append(buf, op.value...)
	}
	return buf
}

func decodeBatch(p []byte, fn func(seq uint64, k kind, key, value []byte)) error {
	if len(p) < 9 {
		return errCorrupt
	}
	seq := binary.LittleEndian.Uint64(p)
	p = p[8:]
	n, k := binary.Uvarint(p)
	if k <= 0 {
		return errCorrupt
	}
	p = p[k:]
	for i := uint64(0); i < n; i++ {
		if len(p) < 1 {
			return errCorrupt
		}
		kd := kind(p[0])
		p = p[1:]
		var parts [2][]byte
		for j := range parts {
			l, k := binary.Uvarint(p)
			if k <= 0 || uint64(len(p)-k) < l {
				return errCorrupt
			}
			parts[j] = clone(p[k : k+int(l)])
			p = p[k+int(l):]
		}
		fn(seq+i, kd, parts[0], parts[1])
	}
	return nil
}

// DB is an LSM-tree key/value store.
type DB struct {
	dir  string
	opts Options

	id       string
	mu       sync.Mutex
	cond     *sync.Cond
	mem      *skiplist
	imm      *skiplist
	log      *wal.Writer
	logNum   uint64   // active WAL segment
	logs     []uint64 // live WAL segments, oldest first (last = active)
	memFirst uint64   // first WAL segment holding data of mem
	immFirst uint64   // first WAL segment holding data of imm
	manLog   uint64   // LogNumber persisted in MANIFEST
	levels   [][]*table
	nextFile uint64
	lastSeq  uint64
	compPtr  []int
	closed   bool
	bgErr    error

	bgCh    chan struct{}
	closeCh chan struct{}
	wg      sync.WaitGroup
	st      counters
}

func (d *DB) tablePath(n uint64) string { return filepath.Join(d.dir, fmt.Sprintf("%06d.sst", n)) }
func (d *DB) logPath(n uint64) string   { return filepath.Join(d.dir, fmt.Sprintf("%06d.log", n)) }

// Open opens or creates a database in dir, recovering from the WAL.
func Open(dir string, opts Options) (*DB, error) {
	opts.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	d := &DB{dir: dir, opts: opts, bgCh: make(chan struct{}, 1), closeCh: make(chan struct{})}
	d.cond = sync.NewCond(&d.mu)
	d.levels = make([][]*table, opts.MaxLevels)
	d.compPtr = make([]int, opts.MaxLevels)

	m := Manifest{NextFileNum: 1}
	if b, err := os.ReadFile(filepath.Join(dir, "MANIFEST")); err == nil {
		if err := json.Unmarshal(b, &m); err != nil {
			return nil, fmt.Errorf("lsm: bad manifest: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	live := map[uint64]bool{}
	for l, nums := range m.Levels {
		if l >= opts.MaxLevels {
			return nil, fmt.Errorf("lsm: manifest has %d levels, max %d", len(m.Levels), opts.MaxLevels)
		}
		for _, n := range nums {
			t, err := openTable(d.tablePath(n), n, &d.st)
			if err != nil {
				d.closeTables()
				return nil, err
			}
			d.levels[l] = append(d.levels[l], t)
			live[n] = true
		}
	}
	d.nextFile, d.lastSeq, d.id = m.NextFileNum, m.LastSeq, m.ID
	if d.id == "" {
		d.id = newID()
	}

	// Replay WAL segments that were not yet flushed.
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var logs []uint64
	for _, e := range entries {
		name := e.Name()
		if num, ok := parseNum(name, ".log"); ok {
			if num >= m.LogNumber {
				logs = append(logs, num)
			}
			if num >= d.nextFile {
				d.nextFile = num + 1
			}
		}
		if num, ok := parseNum(name, ".sst"); ok && num >= d.nextFile {
			d.nextFile = num + 1
		}
	}
	sort.Slice(logs, func(i, j int) bool { return logs[i] < logs[j] })
	mem := newSkiplist()
	for _, n := range logs {
		_, err := wal.Replay(d.logPath(n), func(p []byte) error {
			return decodeBatch(p, func(seq uint64, k kind, key, val []byte) {
				mem.put(key, entry{seq: seq, kind: k, value: val})
				if seq > d.lastSeq {
					d.lastSeq = seq
				}
			})
		})
		if err != nil {
			d.closeTables()
			return nil, err
		}
	}
	if mem.n > 0 {
		t, err := d.writeTable(mem, d.newFileNum())
		if err != nil {
			d.closeTables()
			return nil, err
		}
		d.levels[0] = append([]*table{t}, d.levels[0]...)
		live[t.num] = true
	}
	d.logNum = d.newFileNum()
	d.memFirst, d.logs = d.logNum, []uint64{d.logNum}
	if d.log, err = wal.Create(d.logPath(d.logNum), opts.WAL); err != nil {
		d.closeTables()
		return nil, err
	}
	d.mem = newSkiplist()
	if err := d.saveManifestLocked(); err != nil {
		d.log.Close()
		d.closeTables()
		return nil, err
	}
	// Garbage-collect replayed logs and orphaned tables from interrupted compactions.
	for _, e := range entries {
		if n, ok := parseNum(e.Name(), ".log"); ok && n < d.logNum {
			os.Remove(d.logPath(n))
		}
		if n, ok := parseNum(e.Name(), ".sst"); ok && !live[n] {
			os.Remove(d.tablePath(n))
		}
	}
	d.wg.Add(1)
	go d.bgLoop()
	d.signalBG()
	return d, nil
}

func parseNum(name, ext string) (uint64, bool) {
	if !strings.HasSuffix(name, ext) {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSuffix(name, ext), 10, 64)
	return n, err == nil
}

func (d *DB) newFileNum() uint64 { n := d.nextFile; d.nextFile++; return n }

func (d *DB) saveManifestLocked() error {
	// Recovery must replay every WAL segment whose data is not yet in a
	// table: those of the frozen memtable (if any) and of the live one.
	logNum := d.memFirst
	if d.imm != nil {
		logNum = d.immFirst
	}
	m := Manifest{ID: d.id, NextFileNum: d.nextFile, LastSeq: d.lastSeq, LogNumber: logNum}
	for _, lvl := range d.levels {
		nums := make([]uint64, 0, len(lvl))
		for _, t := range lvl {
			nums = append(nums, t.num)
		}
		m.Levels = append(m.Levels, nums)
	}
	if err := WriteManifest(d.dir, m); err != nil {
		return err
	}
	d.manLog = logNum
	return nil
}

// WriteManifest atomically writes a MANIFEST into dir (temp + fsync + rename).
func WriteManifest(dir string, m Manifest) error {
	b, _ := json.MarshalIndent(m, "", " ")
	tmp := filepath.Join(dir, "MANIFEST.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, filepath.Join(dir, "MANIFEST")); err != nil {
		return err
	}
	return wal.SyncDir(dir)
}

func (d *DB) closeTables() {
	for _, lvl := range d.levels {
		for _, t := range lvl {
			t.unref()
		}
	}
}

func (d *DB) signalBG() {
	select {
	case d.bgCh <- struct{}{}:
	default:
	}
}

// Apply atomically writes a batch. It returns the sequence number assigned
// to the first operation; op i gets first+i.
func (d *DB) Apply(b *Batch) (uint64, error) {
	if b.Len() == 0 {
		return 0, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return 0, ErrClosed
	}
	if err := d.makeRoomLocked(); err != nil {
		return 0, err
	}
	first := d.lastSeq + 1
	if err := d.log.Append(encodeBatch(first, b)); err != nil {
		return 0, err
	}
	for i, op := range b.ops {
		d.mem.put(op.key, entry{seq: first + uint64(i), kind: op.kind, value: op.value})
	}
	d.lastSeq += uint64(len(b.ops))
	return first, nil
}

func (d *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	_, err := d.Apply(&b)
	return err
}

func (d *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	_, err := d.Apply(&b)
	return err
}

// makeRoomLocked freezes the memtable when it is full, rotating the WAL.
// If a previous immutable memtable is still flushing, the writer stalls.
func (d *DB) makeRoomLocked() error {
	stalled := false
	for {
		if d.bgErr != nil {
			return d.bgErr
		}
		if d.mem.bytes < d.opts.MemtableSize {
			return nil
		}
		if d.imm != nil {
			if !stalled {
				d.st.writeStalls.Add(1)
				stalled = true
			}
			d.cond.Wait()
			continue
		}
		num := d.newFileNum()
		nl, err := wal.Create(d.logPath(num), d.opts.WAL)
		if err != nil {
			return err
		}
		if err := d.log.Close(); err != nil {
			nl.Close()
			return err
		}
		d.imm, d.immFirst = d.mem, d.memFirst
		d.mem, d.log, d.logNum, d.memFirst = newSkiplist(), nl, num, num
		d.logs = append(d.logs, num)
		d.signalBG()
		return nil
	}
}

// Sync makes all acknowledged writes durable.
func (d *DB) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	return d.log.Sync()
}

func (d *DB) LastSeq() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastSeq
}

func (d *DB) snapshotLocked() [][]*table {
	out := make([][]*table, len(d.levels))
	for l, lvl := range d.levels {
		out[l] = append([]*table(nil), lvl...)
		for _, t := range lvl {
			t.ref()
		}
	}
	return out
}

func release(v [][]*table) {
	for _, lvl := range v {
		for _, t := range lvl {
			t.unref()
		}
	}
}

// Get returns the value for key, or ErrNotFound.
func (d *DB) Get(key []byte) ([]byte, error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	if e, ok := d.mem.get(key); ok {
		d.mu.Unlock()
		return resolve(e)
	}
	if d.imm != nil {
		if e, ok := d.imm.get(key); ok {
			d.mu.Unlock()
			return resolve(e)
		}
	}
	v := d.snapshotLocked()
	d.mu.Unlock()
	defer release(v)

	for _, t := range v[0] { // newest first, ranges overlap
		e, ok, err := t.get(key)
		if err != nil {
			return nil, err
		}
		if ok {
			return resolve(e)
		}
	}
	for _, lvl := range v[1:] { // non-overlapping: binary search one table
		i := sort.Search(len(lvl), func(i int) bool { return bytes.Compare(lvl[i].largest, key) >= 0 })
		if i < len(lvl) {
			e, ok, err := lvl[i].get(key)
			if err != nil {
				return nil, err
			}
			if ok {
				return resolve(e)
			}
		}
	}
	return nil, ErrNotFound
}

func resolve(e entry) ([]byte, error) {
	if e.kind == kindDelete {
		return nil, ErrNotFound
	}
	return clone(e.value), nil
}

// Scan visits live keys in [start, end) in order; nil bounds are open.
// The callback may not retain key/value slices.
func (d *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	its := []iterator{d.mem.snapshotRange(start, end)}
	if d.imm != nil {
		its = append(its, d.imm.snapshotRange(start, end))
	}
	v := d.snapshotLocked()
	d.mu.Unlock()
	defer release(v)
	for _, lvl := range v {
		for _, t := range lvl {
			if end != nil && bytes.Compare(t.smallest, end) >= 0 {
				continue
			}
			if start != nil && bytes.Compare(t.largest, start) < 0 {
				continue
			}
			its = append(its, t.newIter(start))
		}
	}
	m := newMergeIter(its)
	for ; m.valid(); m.next() {
		if end != nil && bytes.Compare(m.key(), end) >= 0 {
			break
		}
		e := m.entry()
		if e.kind == kindDelete {
			continue
		}
		if !fn(m.key(), e.value) {
			break
		}
	}
	return m.err()
}

func (d *DB) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := Stats{
		LastSeq: d.lastSeq, MemtableBytes: d.mem.bytes,
		Flushes: d.st.flushes.Load(), Compactions: d.st.compactions.Load(),
		TrivialMoves: d.st.trivialMoves.Load(), BloomNegatives: d.st.bloomNegatives.Load(),
		BloomFalsePositives: d.st.bloomFalsePositives.Load(), BlockReads: d.st.blockReads.Load(),
		WriteStalls: d.st.writeStalls.Load(), BytesFlushed: d.st.bytesFlushed.Load(),
		BytesCompacted: d.st.bytesCompacted.Load(),
	}
	for _, lvl := range d.levels {
		var b int64
		for _, t := range lvl {
			b += t.size
		}
		s.LevelTables = append(s.LevelTables, len(lvl))
		s.LevelBytes = append(s.LevelBytes, b)
	}
	return s
}

// Close waits for any in-flight flush, stops background work and closes files.
// Unflushed memtable data remains in the WAL and is replayed on next Open.
func (d *DB) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	for d.imm != nil && d.bgErr == nil {
		d.cond.Wait()
	}
	d.closed = true
	d.mu.Unlock()
	close(d.closeCh)
	d.wg.Wait()
	err := d.log.Close()
	d.closeTables()
	return err
}

// ---------------------------------------------------------------------------
// Background flush & compaction

func (d *DB) bgLoop() {
	defer d.wg.Done()
	for {
		select {
		case <-d.closeCh:
			return
		case <-d.bgCh:
		}
		if err := d.bgWork(); err != nil {
			d.mu.Lock()
			d.bgErr = err
			d.cond.Broadcast()
			d.mu.Unlock()
			return
		}
	}
}

func (d *DB) bgWork() error {
	d.mu.Lock()
	imm := d.imm
	d.mu.Unlock()
	if imm != nil {
		if err := d.flush(imm); err != nil {
			return err
		}
	}
	for {
		select {
		case <-d.closeCh:
			return nil
		default:
		}
		d.mu.Lock()
		c := d.pickCompactionLocked()
		d.mu.Unlock()
		if c == nil {
			return nil
		}
		if err := d.compact(c); err != nil {
			return err
		}
		// a flush may have become pending while compacting
		d.mu.Lock()
		imm := d.imm
		d.mu.Unlock()
		if imm != nil {
			if err := d.flush(imm); err != nil {
				return err
			}
		}
	}
}

func (d *DB) writeTable(mem *skiplist, num uint64) (*table, error) {
	w, err := newTableWriter(d.tablePath(num), d.opts.BloomFPR)
	if err != nil {
		return nil, err
	}
	for n := mem.head.next[0]; n != nil; n = n.next[0] {
		if err := w.add(n.key, n.e); err != nil {
			w.abort()
			return nil, err
		}
	}
	if err := w.finish(); err != nil {
		w.abort()
		return nil, err
	}
	d.st.bytesFlushed.Add(w.off)
	return openTable(d.tablePath(num), num, &d.st)
}

func (d *DB) flush(imm *skiplist) error {
	d.mu.Lock()
	num := d.newFileNum()
	d.mu.Unlock()
	t, err := d.writeTable(imm, num)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.levels[0] = append([]*table{t}, d.levels[0]...)
	d.imm = nil
	if err := d.saveManifestLocked(); err != nil {
		return err
	}
	// segments older than the live memtable are now fully in tables
	live := d.logs[:0]
	for _, n := range d.logs {
		if n < d.memFirst {
			os.Remove(d.logPath(n))
		} else {
			live = append(live, n)
		}
	}
	d.logs = live
	d.st.flushes.Add(1)
	d.cond.Broadcast()
	return nil
}

type compaction struct {
	level, out int
	inputs     [2][]*table // [0] newer level, [1] older (output) level
	bottom     bool        // no deeper data overlaps: tombstones can be dropped
}

func keyRange(ts []*table) (lo, hi []byte) {
	for _, t := range ts {
		if lo == nil || bytes.Compare(t.smallest, lo) < 0 {
			lo = t.smallest
		}
		if hi == nil || bytes.Compare(t.largest, hi) > 0 {
			hi = t.largest
		}
	}
	return
}

func overlapping(lvl []*table, lo, hi []byte) []*table {
	var out []*table
	for _, t := range lvl {
		if bytes.Compare(t.largest, lo) >= 0 && bytes.Compare(t.smallest, hi) <= 0 {
			out = append(out, t)
		}
	}
	return out
}

func (d *DB) maxBytes(level int) int64 {
	b := d.opts.BaseLevelSize
	for i := 1; i < level; i++ {
		b *= d.opts.LevelMultiplier
	}
	return b
}

func (d *DB) pickCompactionLocked() *compaction {
	var c *compaction
	if len(d.levels[0]) >= d.opts.L0CompactionTrigger {
		c = &compaction{level: 0, out: 1}
		c.inputs[0] = append([]*table(nil), d.levels[0]...)
	} else {
		for l := 1; l < len(d.levels)-1; l++ {
			var sz int64
			for _, t := range d.levels[l] {
				sz += t.size
			}
			if sz > d.maxBytes(l) {
				i := d.compPtr[l] % len(d.levels[l])
				d.compPtr[l]++
				c = &compaction{level: l, out: l + 1}
				c.inputs[0] = []*table{d.levels[l][i]}
				break
			}
		}
	}
	if c == nil {
		return nil
	}
	lo, hi := keyRange(c.inputs[0])
	c.inputs[1] = overlapping(d.levels[c.out], lo, hi)
	lo2, hi2 := keyRange(append(append([]*table(nil), c.inputs[0]...), c.inputs[1]...))
	c.bottom = true
	for l := c.out + 1; l < len(d.levels); l++ {
		if len(overlapping(d.levels[l], lo2, hi2)) > 0 {
			c.bottom = false
		}
	}
	for _, in := range c.inputs {
		for _, t := range in {
			t.ref()
		}
	}
	return c
}

func (d *DB) compact(c *compaction) error {
	defer func() {
		for _, in := range c.inputs {
			for _, t := range in {
				t.unref()
			}
		}
	}()

	// Trivial move: a single table with nothing to merge against.
	if c.level > 0 && len(c.inputs[0]) == 1 && len(c.inputs[1]) == 0 {
		d.mu.Lock()
		defer d.mu.Unlock()
		t := c.inputs[0][0]
		d.levels[c.level] = without(d.levels[c.level], c.inputs[0])
		d.levels[c.out] = insertSorted(d.levels[c.out], []*table{t})
		d.st.trivialMoves.Add(1)
		return d.saveManifestLocked()
	}

	var its []iterator
	for _, in := range c.inputs {
		for _, t := range in {
			its = append(its, t.newIter(nil))
		}
	}
	m := newMergeIter(its)
	var outs []*table
	var w *tableWriter
	cleanup := func() {
		if w != nil {
			w.abort()
		}
		for _, t := range outs {
			t.obsolete.Store(true)
			t.unref()
		}
	}
	finishW := func() error {
		if err := w.finish(); err != nil {
			return err
		}
		d.st.bytesCompacted.Add(w.off)
		num := tableNumFromPath(w.path)
		w = nil
		t, err := openTable(d.tablePath(num), num, &d.st)
		if err != nil {
			return err
		}
		outs = append(outs, t)
		return nil
	}
	for ; m.valid(); m.next() {
		e := m.entry()
		if e.kind == kindDelete && c.bottom {
			continue
		}
		if w == nil {
			d.mu.Lock()
			num := d.newFileNum()
			d.mu.Unlock()
			var err error
			if w, err = newTableWriter(d.tablePath(num), d.opts.BloomFPR); err != nil {
				cleanup()
				return err
			}
		}
		if err := w.add(m.key(), e); err != nil {
			cleanup()
			return err
		}
		if w.estimatedSize() >= d.opts.TableTargetSize {
			if err := finishW(); err != nil {
				cleanup()
				return err
			}
		}
	}
	if err := m.err(); err != nil {
		cleanup()
		return err
	}
	if w != nil {
		if err := finishW(); err != nil {
			cleanup()
			return err
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	d.levels[c.level] = without(d.levels[c.level], c.inputs[0])
	d.levels[c.out] = insertSorted(without(d.levels[c.out], c.inputs[1]), outs)
	if err := d.saveManifestLocked(); err != nil {
		return err
	}
	for _, in := range c.inputs {
		for _, t := range in {
			t.obsolete.Store(true)
			t.unref() // drop the version's reference; file is removed when readers finish
		}
	}
	d.st.compactions.Add(1)
	return nil
}

func tableNumFromPath(p string) uint64 {
	n, _ := parseNum(filepath.Base(p), ".sst")
	return n
}

func without(lvl, remove []*table) []*table {
	rm := map[*table]bool{}
	for _, t := range remove {
		rm[t] = true
	}
	out := lvl[:0:0]
	for _, t := range lvl {
		if !rm[t] {
			out = append(out, t)
		}
	}
	return out
}

func insertSorted(lvl, add []*table) []*table {
	out := append(append([]*table(nil), lvl...), add...)
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].smallest, out[j].smallest) < 0 })
	return out
}
