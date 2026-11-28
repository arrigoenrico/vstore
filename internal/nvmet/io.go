package nvmet

import (
	"encoding/binary"
	"errors"
	"io"
)

// io executes an NVM command set command on an I/O queue.
func (q *queue) io(s sqe, in []byte) (uint32, status, []byte) {
	sub := q.ctrl.sub
	switch ANAState(sub.ana.Load()) {
	case ANAInaccessible:
		return 0, stANAInaccessible, nil
	case ANAPersistentLoss:
		return 0, stANAPersistentLoss, nil
	case ANAChange:
		return 0, stANATransition, nil
	}
	nsid := s.nsid()
	if s.opcode() == ioFlush && nsid == 0xFFFFFFFF { // broadcast flush
		for _, ns := range sub.ns {
			if st := ns.flush(); st != stSuccess {
				return 0, st, nil
			}
		}
		return 0, stSuccess, nil
	}
	ns := sub.ns[nsid]
	if ns == nil {
		return 0, stInvalidNS, nil
	}
	out, st := ns.exec(s, in)
	if st != stSuccess {
		ns.errs.Add(1)
	}
	return 0, st, out
}

func (ns *namespace) flush() status {
	ns.flushes.Add(1)
	if ns.flusher != nil && ns.writable() {
		if err := ns.flusher.Flush(); err != nil {
			return stInternal
		}
	}
	return stSuccess
}

// lbaRange validates [slba, slba+nlb) and returns the byte range.
func (ns *namespace) lbaRange(slba, nlb uint64) (off, n int64, st status) {
	total := uint64(ns.Device.Size()) >> ns.shift
	if nlb == 0 || slba+nlb < slba || slba+nlb > total {
		return 0, 0, stLBAOutOfRange
	}
	return int64(slba << ns.shift), int64(nlb << ns.shift), stSuccess
}

func (ns *namespace) exec(s sqe, in []byte) ([]byte, status) {
	cdw12 := s.cdw(12)
	fua := cdw12&(1<<30) != 0
	afterWrite := func() status {
		if fua {
			return ns.flush()
		}
		return stSuccess
	}
	switch s.opcode() {
	case ioRead:
		off, n, st := ns.lbaRange(s.slba(), uint64(cdw12&0xFFFF)+1)
		if st != stSuccess {
			return nil, st
		}
		if n > MaxTransfer || uint32(n) != s.sglLen() {
			return nil, stSGLLenInvalid
		}
		buf := make([]byte, n)
		if r, err := ns.Device.ReadAt(buf, off); err != nil && !(errors.Is(err, io.EOF) && int64(r) == n) {
			return nil, stInternal
		}
		ns.reads.Add(1)
		ns.rb.Add(uint64(n))
		return buf, stSuccess

	case ioWrite:
		if !ns.writable() {
			return nil, stNSWriteProtected
		}
		off, n, st := ns.lbaRange(s.slba(), uint64(cdw12&0xFFFF)+1)
		if st != stSuccess {
			return nil, st
		}
		if int64(len(in)) != n {
			return nil, stSGLLenInvalid
		}
		if _, err := ns.writer.WriteAt(in, off); err != nil {
			return nil, stInternal
		}
		ns.writes.Add(1)
		ns.wb.Add(uint64(n))
		return nil, afterWrite()

	case ioFlush:
		return nil, ns.flush()

	case ioWriteZeroes:
		if !ns.writable() {
			return nil, stNSWriteProtected
		}
		off, n, st := ns.lbaRange(s.slba(), uint64(cdw12&0xFFFF)+1)
		if st != stSuccess {
			return nil, st
		}
		if err := ns.zero(off, n); err != nil {
			return nil, stInternal
		}
		ns.trims.Add(1)
		return nil, afterWrite()

	case ioDSM:
		if !ns.writable() {
			return nil, stNSWriteProtected
		}
		nr := int(s.cdw(10)&0xFF) + 1
		if len(in) < nr*16 {
			return nil, stSGLLenInvalid
		}
		if s.cdw(11)&(1<<2) == 0 { // only "deallocate" has an effect
			return nil, stSuccess
		}
		for i := 0; i < nr; i++ {
			r := in[i*16:]
			nlb := uint64(binary.LittleEndian.Uint32(r[4:]))
			if nlb == 0 {
				continue
			}
			off, n, st := ns.lbaRange(binary.LittleEndian.Uint64(r[8:]), nlb)
			if st != stSuccess {
				return nil, st
			}
			if err := ns.zero(off, n); err != nil {
				return nil, stInternal
			}
		}
		ns.trims.Add(1)
		return nil, stSuccess
	}
	return nil, stInvalidOpcode
}

func (ns *namespace) zero(off, n int64) error {
	if ns.trimmer != nil {
		return ns.trimmer.Trim(off, n)
	}
	z := make([]byte, min(n, 1<<20))
	for n > 0 {
		c := min(n, int64(len(z)))
		if _, err := ns.writer.WriteAt(z[:c], off); err != nil {
			return err
		}
		off, n = off+c, n-c
	}
	return nil
}
