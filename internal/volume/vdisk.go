package volume

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"vstore/internal/lsm"
	"vstore/internal/source"
)

var (
	ErrOutOfRange = errors.New("volume: IO beyond end of disk")
	ErrClosed     = errors.New("volume: closed")
)

// Block keys live in ['b', 'c'); "m/..." keys are metadata.
var metaApplied = []byte("m/applied")

func blockKey(idx uint64) []byte {
	k := make([]byte, 9)
	k[0] = 'b'
	binary.BigEndian.PutUint64(k[1:], idx)
	return k
}

// VDisk is the target virtual disk: 4 KiB blocks stored as key/values in an
// LSM tree (WAL → memtable → SSTables). It is written only by the journal
// copier; each copier batch is one atomic LSM batch that also records the
// last source journal seq it reflects. All-zero blocks are tombstones.
type VDisk struct {
	bs      int64
	size    atomic.Int64
	db      *lsm.DB
	mu      sync.Mutex
	applied atomic.Uint64
}

func openVDisk(dir string, size int64, bs int, o lsm.Options) (*VDisk, error) {
	db, err := lsm.Open(dir, o)
	if err != nil {
		return nil, err
	}
	v := &VDisk{bs: int64(bs), db: db}
	v.size.Store(size)
	if b, err := db.Get(metaApplied); err == nil && len(b) == 8 {
		v.applied.Store(binary.LittleEndian.Uint64(b))
	} else if err != nil && !errors.Is(err, lsm.ErrNotFound) {
		db.Close()
		return nil, err
	}
	return v, nil
}

func (v *VDisk) Size() int64        { return v.size.Load() }
func (v *VDisk) BlockSize() int     { return int(v.bs) }
func (v *VDisk) AppliedSeq() uint64 { return v.applied.Load() }
func (v *VDisk) Engine() lsm.Stats  { return v.db.Stats() }

// ReadAt reads the target's current contents.
func (v *VDisk) ReadAt(p []byte, off int64) (int, error) {
	size := v.size.Load()
	if off < 0 {
		return 0, ErrOutOfRange
	}
	if off >= size {
		return 0, io.EOF
	}
	n, eof := int64(len(p)), false
	if off+n > size {
		n, eof = size-off, true
	}
	for done := int64(0); done < n; {
		cur := off + done
		idx, inner := uint64(cur/v.bs), cur%v.bs
		chunk := min(v.bs-inner, n-done)
		dst := p[done : done+chunk]
		val, err := v.db.Get(blockKey(idx))
		switch {
		case err == nil:
			copy(dst, val[inner:])
		case errors.Is(err, lsm.ErrNotFound):
			clear(dst)
		default:
			return int(done), err
		}
		done += chunk
	}
	if eof {
		return int(n), io.EOF
	}
	return int(n), nil
}

// ApplyRecords implements source.Target.
func (v *VDisk) ApplyRecords(recs []source.Record, upTo uint64) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	blocks := map[uint64][]byte{} // nil value = all-zero block
	load := func(idx uint64) ([]byte, error) {
		if b, ok := blocks[idx]; ok {
			if b == nil {
				b = make([]byte, v.bs)
				blocks[idx] = b
			}
			return b, nil
		}
		b := make([]byte, v.bs)
		old, err := v.db.Get(blockKey(idx))
		if err == nil {
			copy(b, old)
		} else if !errors.Is(err, lsm.ErrNotFound) {
			return nil, err
		}
		blocks[idx] = b
		return b, nil
	}
	size := v.size.Load()
	for _, r := range recs {
		if r.Off < 0 || r.Off+r.Len > size {
			return fmt.Errorf("%w: record %d", ErrOutOfRange, r.Seq)
		}
		for done := int64(0); done < r.Len; {
			cur := r.Off + done
			idx, inner := uint64(cur/v.bs), cur%v.bs
			chunk := min(v.bs-inner, r.Len-done)
			if inner == 0 && chunk == v.bs { // full block: no read needed
				if r.Data == nil {
					blocks[idx] = nil
				} else {
					blocks[idx] = append([]byte(nil), r.Data[done:done+chunk]...)
				}
			} else {
				b, err := load(idx)
				if err != nil {
					return err
				}
				if r.Data == nil {
					clear(b[inner : inner+chunk])
				} else {
					copy(b[inner:], r.Data[done:done+chunk])
				}
			}
			done += chunk
		}
	}
	idxs := make([]uint64, 0, len(blocks))
	for i := range blocks {
		idxs = append(idxs, i)
	}
	slices.Sort(idxs)
	var b lsm.Batch
	for _, i := range idxs {
		if blk := blocks[i]; blk == nil || isZero(blk) {
			b.Delete(blockKey(i))
		} else {
			b.Put(blockKey(i), blk)
		}
	}
	seq := make([]byte, 8)
	binary.LittleEndian.PutUint64(seq, upTo)
	b.Put(metaApplied, seq)
	if _, err := v.db.Apply(&b); err != nil {
		return err
	}
	v.applied.Store(upTo)
	return nil
}

func isZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// writeImage copies every stored block into img (used to rebuild a lost
// source image). Unstored blocks are zero, which a fresh sparse file already is.
func (v *VDisk) writeImage(img *os.File) error {
	var werr error
	err := v.db.Scan([]byte{'b'}, []byte{'c'}, func(k, val []byte) bool {
		idx := binary.BigEndian.Uint64(k[1:])
		_, werr = img.WriteAt(val, int64(idx)*v.bs)
		return werr == nil
	})
	if err != nil {
		return err
	}
	if werr != nil {
		return werr
	}
	return img.Sync()
}

func (v *VDisk) close() error { return v.db.Close() }
