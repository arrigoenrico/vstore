package ublk

import (
	"errors"
	"io"
	"sync/atomic"
)

// Device is the block device being served. Writer, Flusher and Trimmer are
// optional; without Writer (or with Options.ReadOnly) the disk is read-only.
type Device interface {
	ReadAt(p []byte, off int64) (int, error)
	Size() int64
}
type Writer interface {
	WriteAt(p []byte, off int64) (int, error)
}
type Flusher interface{ Flush() error }
type Trimmer interface{ Trim(off, length int64) error }

// ioRing is the per-queue command channel to the kernel: the real one is
// an io_uring on /dev/ublkcN; tests use a simulated kernel.
type ioRing interface {
	queueCmd(op uint32, tag uint16, result int32, addr uint64) error
	submitAndWait(wait uint32) error
	reap(fn func(tag uint16, res int32)) int
}

type Stats struct {
	Reads, Writes, Flushes, Discards uint64
	ReadBytes, WriteBytes, Errors    uint64
}

type counters struct {
	reads, writes, flushes, discards, rb, wb, errs atomic.Uint64
}

func (c *counters) snapshot() Stats {
	return Stats{Reads: c.reads.Load(), Writes: c.writes.Load(), Flushes: c.flushes.Load(),
		Discards: c.discards.Load(), ReadBytes: c.rb.Load(), WriteBytes: c.wb.Load(), Errors: c.errs.Load()}
}

type handler struct {
	dev      Device
	writer   Writer
	flusher  Flusher
	trimmer  Trimmer
	readOnly bool
	st       *counters
	logf     func(string, ...any)
}

func newHandler(dev Device, readOnly bool, st *counters, logf func(string, ...any)) *handler {
	h := &handler{dev: dev, readOnly: readOnly, st: st, logf: logf}
	h.writer, _ = dev.(Writer)
	h.flusher, _ = dev.(Flusher)
	h.trimmer, _ = dev.(Trimmer)
	if h.writer == nil {
		h.readOnly = true
	}
	return h
}

func (h *handler) flush() int32 {
	h.st.flushes.Add(1)
	if h.flusher != nil && !h.readOnly {
		if err := h.flusher.Flush(); err != nil {
			h.logf("ublk: flush: %v", err)
			return -errIO
		}
	}
	return 0
}

// serve executes one request against buf and returns the ublk result:
// bytes transferred for READ/WRITE, 0 for others, -errno on failure.
func (h *handler) serve(d ioDesc, buf []byte) int32 {
	off := int64(d.startSector) << 9
	n := int64(d.nrSectors) << 9
	r := h.exec(d, buf, off, n)
	if r < 0 {
		h.st.errs.Add(1)
	}
	return r
}

func (h *handler) exec(d ioDesc, buf []byte, off, n int64) int32 {
	switch d.op {
	case opRead, opWrite:
		if n > int64(len(buf)) || off < 0 || off+n > h.dev.Size() {
			return -errInval
		}
	case opDiscard, opWriteZeroes:
		if off < 0 || off+n > h.dev.Size() {
			return -errInval
		}
	}
	switch d.op {
	case opRead:
		if r, err := h.dev.ReadAt(buf[:n], off); err != nil && !(errors.Is(err, io.EOF) && int64(r) == n) {
			h.logf("ublk: read %d+%d: %v", off, n, err)
			return -errIO
		}
		h.st.reads.Add(1)
		h.st.rb.Add(uint64(n))
		return int32(n)
	case opWrite:
		if h.readOnly {
			return -errROFS
		}
		if _, err := h.writer.WriteAt(buf[:n], off); err != nil {
			h.logf("ublk: write %d+%d: %v", off, n, err)
			return -errIO
		}
		h.st.writes.Add(1)
		h.st.wb.Add(uint64(n))
		if d.flags&ioFlagFUA != 0 {
			if r := h.flush(); r < 0 {
				return r
			}
		}
		return int32(n)
	case opFlush:
		return h.flush()
	case opDiscard, opWriteZeroes:
		if h.readOnly {
			return -errROFS
		}
		if h.trimmer == nil {
			return -errOpNotSupp
		}
		if err := h.trimmer.Trim(off, n); err != nil {
			h.logf("ublk: discard %d+%d: %v", off, n, err)
			return -errIO
		}
		h.st.discards.Add(1)
		return 0
	}
	return -errOpNotSupp
}

// queueLoop runs one hardware queue: FETCH every tag, then serve requests
// and answer with COMMIT_AND_FETCH until the kernel aborts every tag
// (device stopped).
type queueLoop struct {
	qid     uint16
	depth   int
	ring    ioRing
	descs   []byte   // mmap of struct ublksrv_io_desc[depth]
	bufs    [][]byte // per-tag data buffer
	addrs   []uint64 // their addresses as the kernel sees them
	encoded bool
	h       *handler
}

func (q *queueLoop) run(started func()) error {
	for tag := 0; tag < q.depth; tag++ {
		if err := q.ring.queueCmd(ioOp(ioFetchReq, q.encoded), uint16(tag), 0, q.addrs[tag]); err != nil {
			return err
		}
	}
	if err := q.ring.submitAndWait(0); err != nil {
		return err
	}
	started()
	live := q.depth
	var qerr error
	for live > 0 {
		if err := q.ring.submitAndWait(1); err != nil {
			return err
		}
		q.ring.reap(func(tag uint16, res int32) {
			if int(tag) >= q.depth {
				qerr = errors.New("ublk: completion for unknown tag")
				return
			}
			switch res {
			case ioResOK:
				d := decodeIODesc(q.descs[int(tag)*ioDescLen:])
				result := q.h.serve(d, q.bufs[tag])
				if err := q.ring.queueCmd(ioOp(ioCommitAndFetchReq, q.encoded), tag, result, q.addrs[tag]); err != nil {
					qerr = err
				}
			case ioResAbort:
				live--
			default:
				q.h.logf("ublk: queue %d tag %d: command failed: %d", q.qid, tag, res)
				live--
			}
		})
		if qerr != nil {
			return qerr
		}
	}
	return nil
}
