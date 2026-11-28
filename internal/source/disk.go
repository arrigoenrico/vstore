// Package source implements the source disk that receives block IO, its
// block journal, and the asynchronous copier that ships journaled writes to
// a target virtual disk in the same pool.
//
// Write protocol (per IO, under one lock so journal order == seq order):
//
//  1. assign seq, append {seq, off, data} to the journal (CRC32C framed)
//  2. apply the write to the flat source image
//  3. acknowledge; hand the record to the copier (non-blocking)
//
// The journal is the source of truth until the target has the data:
// a segment is deleted only when (a) the target has durably applied every
// record in it and (b) the source image has been fsynced.
//
// Recovery protocol (Open):
//
//  1. if the image is missing, rebuild it from the target (Options.Rebuild)
//  2. redo every journal record in seq order onto the image (idempotent)
//  3. fsync the image, start a fresh journal segment at seq+1
package source

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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
	ErrOutOfRange = errors.New("source: IO beyond end of disk")
	ErrClosed     = errors.New("source: disk closed")
	errCorrupt    = errors.New("source: corrupt journal")
)

const (
	recWrite byte = 1
	recZero  byte = 2
)

// Record is one journaled block write. Data == nil means "write zeroes".
type Record struct {
	Seq  uint64
	Off  int64
	Len  int64
	Data []byte
}

func encode(r Record) []byte {
	b := make([]byte, 25, 25+len(r.Data))
	b[0] = recWrite
	if r.Data == nil {
		b[0] = recZero
	}
	binary.LittleEndian.PutUint64(b[1:], r.Seq)
	binary.LittleEndian.PutUint64(b[9:], uint64(r.Off))
	binary.LittleEndian.PutUint64(b[17:], uint64(r.Len))
	return append(b, r.Data...)
}

func decode(p []byte) (Record, error) {
	if len(p) < 25 {
		return Record{}, errCorrupt
	}
	r := Record{
		Seq: binary.LittleEndian.Uint64(p[1:]),
		Off: int64(binary.LittleEndian.Uint64(p[9:])),
		Len: int64(binary.LittleEndian.Uint64(p[17:])),
	}
	switch p[0] {
	case recWrite:
		if int64(len(p)-25) != r.Len {
			return r, errCorrupt
		}
		r.Data = p[25:]
	case recZero:
	default:
		return r, errCorrupt
	}
	return r, nil
}

type Options struct {
	WAL         wal.Options
	SegmentSize int64  // journal segment rotation size (default 8 MiB)
	BaseSeq     uint64 // minimum starting seq (the target's applied seq)
	// Rebuild fills a freshly created image (e.g. from the target disk)
	// before the journal is redone on top of it.
	Rebuild func(img *os.File) error
}

type segment struct {
	first, last uint64
	path        string
	bytes       int64
}

type Stats struct {
	Seq            uint64 `json:"seq"`
	Segments       int    `json:"journal_segments"`
	JournalBytes   int64  `json:"journal_bytes"`
	Writes         uint64 `json:"writes"`
	Bytes          uint64 `json:"bytes"`
	Rebuilt        bool   `json:"rebuilt_from_target"`
	RedoneOnOpen   int    `json:"redone_on_open"`
	TrimmedThrough uint64 `json:"trimmed_through"`
}

// Disk is the source block device: a flat image file plus a block journal.
type Disk struct {
	dir  string
	opts Options
	size atomic.Int64
	img  *os.File

	mu      sync.Mutex
	seq     uint64
	segs    []segment // closed segments, oldest first
	cur     *wal.Writer
	curSeg  segment
	feed    func(Record)
	closed  bool
	trimmed uint64

	writes, bytes atomic.Uint64
	rebuilt       bool
	redone        int
}

func segName(first uint64) string { return fmt.Sprintf("%020d.jrnl", first) }

func Open(dir string, size int64, opts Options) (*Disk, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = 8 << 20
	}
	jdir := filepath.Join(dir, "journal")
	if err := os.MkdirAll(jdir, 0o755); err != nil {
		return nil, err
	}
	imgPath := filepath.Join(dir, "source.img")
	_, statErr := os.Stat(imgPath)
	fresh := errors.Is(statErr, os.ErrNotExist)
	img, err := os.OpenFile(imgPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	fi, err := img.Stat()
	if err != nil {
		img.Close()
		return nil, err
	}
	if fi.Size() < size {
		if err := img.Truncate(size); err != nil { // sparse
			img.Close()
			return nil, err
		}
	}
	d := &Disk{dir: dir, opts: opts, img: img}
	d.size.Store(size)
	fail := func(e error) (*Disk, error) { img.Close(); return nil, e }

	if fresh && opts.Rebuild != nil {
		if err := opts.Rebuild(img); err != nil {
			return fail(fmt.Errorf("source: rebuild image: %w", err))
		}
		d.rebuilt = true
	}

	// Redo the journal.
	ents, err := os.ReadDir(jdir)
	if err != nil {
		return fail(err)
	}
	var segs []segment
	for _, e := range ents {
		if n, ok := strings.CutSuffix(e.Name(), ".jrnl"); ok {
			if first, err := strconv.ParseUint(n, 10, 64); err == nil {
				segs = append(segs, segment{first: first, path: filepath.Join(jdir, e.Name())})
			}
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].first < segs[j].first })
	tornAt := -1
	for i := range segs {
		s := &segs[i]
		res, err := wal.Replay(s.path, func(p []byte) error {
			r, err := decode(p)
			if err != nil {
				return err
			}
			if tornAt >= 0 {
				return fmt.Errorf("%w: records after torn segment %s", errCorrupt, segs[tornAt].path)
			}
			if r.Seq <= d.seq && d.seq != 0 {
				return fmt.Errorf("%w: seq %d out of order", errCorrupt, r.Seq)
			}
			if err := d.applyImage(r); err != nil {
				return err
			}
			d.seq, s.last = r.Seq, r.Seq
			d.redone++
			return nil
		})
		if err != nil {
			return fail(err)
		}
		if fi, err := os.Stat(s.path); err == nil {
			s.bytes = fi.Size()
		}
		if res.Truncated {
			tornAt = i
		}
	}
	for _, s := range segs {
		if s.last == 0 {
			os.Remove(s.path)
		} else {
			d.segs = append(d.segs, s)
		}
	}
	if err := img.Sync(); err != nil {
		return fail(err)
	}
	if d.seq < opts.BaseSeq {
		d.seq = opts.BaseSeq
	}
	if err := d.rotateLocked(); err != nil {
		return fail(err)
	}
	return d, nil
}

func (d *Disk) applyImage(r Record) error {
	if r.Off < 0 || r.Off+r.Len > d.size.Load() {
		return fmt.Errorf("%w: record %d [%d,+%d)", ErrOutOfRange, r.Seq, r.Off, r.Len)
	}
	if r.Data != nil {
		_, err := d.img.WriteAt(r.Data, r.Off)
		return err
	}
	zero := make([]byte, min(r.Len, 1<<20))
	for off, n := r.Off, r.Len; n > 0; {
		c := min(n, int64(len(zero)))
		if _, err := d.img.WriteAt(zero[:c], off); err != nil {
			return err
		}
		off += c
		n -= c
	}
	return nil
}

func (d *Disk) rotateLocked() error {
	if d.cur != nil {
		if err := d.cur.Close(); err != nil {
			return err
		}
		if d.curSeg.last != 0 {
			d.segs = append(d.segs, d.curSeg)
		} else {
			os.Remove(d.curSeg.path)
		}
	}
	first := d.seq + 1
	p := filepath.Join(d.dir, "journal", segName(first))
	w, err := wal.Create(p, d.opts.WAL)
	if err != nil {
		return err
	}
	d.cur, d.curSeg = w, segment{first: first, path: p}
	return nil
}

func (d *Disk) Size() int64 { return d.size.Load() }

func (d *Disk) LastSeq() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.seq
}

// SetFeed installs the live record consumer (the copier). It is called with
// the disk lock held, in seq order, and must not block.
func (d *Disk) SetFeed(fn func(Record)) {
	d.mu.Lock()
	d.feed = fn
	d.mu.Unlock()
}

func (d *Disk) write(r Record) error {
	if r.Off < 0 || r.Len < 0 || r.Off+r.Len > d.size.Load() {
		return ErrOutOfRange
	}
	if r.Len == 0 {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	r.Seq = d.seq + 1
	payload := encode(r)
	if err := d.cur.Append(payload); err != nil { // 1. journal
		return err
	}
	d.seq = r.Seq
	d.curSeg.last = r.Seq
	d.curSeg.bytes += int64(len(payload) + 8)
	if err := d.applyImage(r); err != nil { // 2. image
		return err
	}
	d.writes.Add(1)
	d.bytes.Add(uint64(r.Len))
	if d.feed != nil { // 3. async copy
		if r.Data != nil {
			r.Data = append([]byte(nil), r.Data...)
		}
		d.feed(r)
	}
	if d.curSeg.bytes >= d.opts.SegmentSize {
		return d.rotateLocked()
	}
	return nil
}

func (d *Disk) WriteAt(p []byte, off int64) (int, error) {
	if err := d.write(Record{Off: off, Len: int64(len(p)), Data: p}); err != nil {
		return 0, err
	}
	return len(p), nil
}

// WriteZeroes journals a compact zero-fill record (TRIM / UNMAP).
func (d *Disk) WriteZeroes(off, n int64) error { return d.write(Record{Off: off, Len: n}) }

func (d *Disk) ReadAt(p []byte, off int64) (int, error) {
	size := d.size.Load()
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if off >= size {
		return 0, io.EOF
	}
	if rem := size - off; int64(len(p)) > rem {
		n, err := d.img.ReadAt(p[:rem], off)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return d.img.ReadAt(p, off)
}

// Sync makes all acknowledged writes durable (journal fsync).
func (d *Disk) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	return d.cur.Sync()
}

// ReadFrom streams journal records with seq >= from, in order. Only records
// that are still in the journal are visible.
func (d *Disk) ReadFrom(from uint64, fn func(Record) error) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	if err := d.cur.Sync(); err != nil { // make buffered records readable
		d.mu.Unlock()
		return err
	}
	segs := append(append([]segment(nil), d.segs...), d.curSeg)
	d.mu.Unlock()
	for _, s := range segs {
		if s.last == 0 || s.last < from {
			continue
		}
		_, err := wal.Replay(s.path, func(p []byte) error {
			r, err := decode(p)
			if err != nil {
				return err
			}
			if r.Seq < from {
				return nil
			}
			return fn(r)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// Trim deletes closed journal segments whose records are all <= upTo,
// after making the image durable. The caller guarantees the target has
// durably applied everything up to upTo.
func (d *Disk) Trim(upTo uint64) error {
	if err := d.img.Sync(); err != nil {
		return err
	}
	d.mu.Lock()
	var rm []string
	keep := d.segs[:0]
	for _, s := range d.segs {
		if s.last <= upTo {
			rm = append(rm, s.path)
		} else {
			keep = append(keep, s)
		}
	}
	d.segs = keep
	if upTo > d.trimmed {
		d.trimmed = upTo
	}
	d.mu.Unlock()
	for _, p := range rm {
		os.Remove(p)
	}
	return nil
}

// Grow extends the disk (online resize).
func (d *Disk) Grow(size int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if size <= d.size.Load() {
		return nil
	}
	if err := d.img.Truncate(size); err != nil {
		return err
	}
	d.size.Store(size)
	return nil
}

func (d *Disk) Stats() Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	s := Stats{Seq: d.seq, Segments: len(d.segs) + 1, Writes: d.writes.Load(), Bytes: d.bytes.Load(),
		Rebuilt: d.rebuilt, RedoneOnOpen: d.redone, TrimmedThrough: d.trimmed}
	for _, sg := range d.segs {
		s.JournalBytes += sg.bytes
	}
	s.JournalBytes += d.curSeg.bytes
	return s
}

func (d *Disk) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	err := d.cur.Close()
	if e := d.img.Sync(); err == nil {
		err = e
	}
	if e := d.img.Close(); err == nil {
		err = e
	}
	return err
}
