package lsm

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"

	"vstore/internal/wal"
)

func newID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// ID is the lineage id of this tree. It survives restores, and a fresh tree
// gets a new one, so object keys from different lineages never collide.
func (d *DB) ID() string { return d.id }

// Snapshot pins a consistent, immutable file set:
//
//	state(LastSeq) = Tables + replay(Logs in order)
//
// Pinned tables cannot be deleted by compaction and pinned WAL segments stay
// readable (open handles) until Release.
type Snapshot struct {
	ID          string
	LastSeq     uint64
	LogNumber   uint64
	NextFileNum uint64
	Levels      [][]uint64
	Logs        []uint64
	tables      map[uint64]*table
	logFiles    map[uint64]*os.File
}

// SealAndPin closes the active WAL segment (if it holds data), so every
// acknowledged write is in an immutable file, and pins the file set.
func (d *DB) SealAndPin() (*Snapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if d.log.Size() > 0 {
		num := d.newFileNum()
		nl, err := wal.Create(d.logPath(num), d.opts.WAL)
		if err != nil {
			return nil, err
		}
		if err := d.log.Close(); err != nil {
			nl.Close()
			return nil, err
		}
		d.log, d.logNum = nl, num
		d.logs = append(d.logs, num)
	}
	s := &Snapshot{ID: d.id, LastSeq: d.lastSeq, LogNumber: d.manLog, NextFileNum: d.nextFile,
		tables: map[uint64]*table{}, logFiles: map[uint64]*os.File{}}
	for _, lvl := range d.levels {
		nums := []uint64{}
		for _, t := range lvl {
			t.ref()
			s.tables[t.num] = t
			nums = append(nums, t.num)
		}
		s.Levels = append(s.Levels, nums)
	}
	for _, n := range d.logs {
		if n < d.manLog || n == d.logNum {
			continue
		}
		f, err := os.Open(d.logPath(n))
		if err != nil {
			s.Release()
			return nil, err
		}
		s.Logs = append(s.Logs, n)
		s.logFiles[n] = f
	}
	return s, nil
}

func (s *Snapshot) TableName(num uint64) string { return fmt.Sprintf("%06d.sst", num) }
func (s *Snapshot) LogName(num uint64) string   { return fmt.Sprintf("%06d.log", num) }

func (s *Snapshot) ReadTable(num uint64) ([]byte, error) {
	t, ok := s.tables[num]
	if !ok {
		return nil, fmt.Errorf("lsm: table %d not pinned", num)
	}
	buf := make([]byte, t.size)
	_, err := t.f.ReadAt(buf, 0)
	return buf, err
}

func (s *Snapshot) ReadLog(num uint64) ([]byte, error) {
	f, ok := s.logFiles[num]
	if !ok {
		return nil, fmt.Errorf("lsm: log %d not pinned", num)
	}
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	buf := make([]byte, fi.Size())
	_, err = f.ReadAt(buf, 0)
	return buf, err
}

func (s *Snapshot) Release() {
	for _, t := range s.tables {
		t.unref()
	}
	for _, f := range s.logFiles {
		f.Close()
	}
	s.tables, s.logFiles = nil, nil
}

// VerifyTable checks an SSTable end to end: footer, index CRC, bloom
// filter and every data block CRC.
func VerifyTable(path string) error {
	t, err := openTable(path, 0, &counters{})
	if err != nil {
		return err
	}
	defer t.unref()
	for i := range t.index {
		b, err := t.readBlock(i)
		if err != nil {
			return err
		}
		for len(b) > 0 {
			if _, _, b, err = decodeEntry(b); err != nil {
				return fmt.Errorf("%s block %d: %w", path, i, err)
			}
		}
	}
	return nil
}

// VerifyLog checks that a WAL segment is complete (no torn or corrupt tail).
func VerifyLog(path string) error {
	res, err := wal.Replay(path, func([]byte) error { return nil })
	if err != nil {
		return err
	}
	if res.Truncated {
		return fmt.Errorf("%s: %w: torn WAL segment", path, errCorrupt)
	}
	return nil
}
