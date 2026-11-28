package nvmet

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

// queue is one NVMe/TCP connection = one submission/completion queue pair.
type queue struct {
	t  *Target
	nc net.Conn
	c  *conn

	qid       uint16
	size      uint16
	ctrl      *controller
	connected bool
	sqflowOff bool
	head      atomic.Uint32

	mu      sync.Mutex
	xfers   map[uint16]*xfer
	nextTag uint16

	sem        chan struct{}
	inflight   sync.WaitGroup
	closeAfter atomic.Bool
}

// xfer is a host→controller transfer driven by R2Ts.
type xfer struct {
	cid    uint16
	tag    uint16
	buf    []byte
	off    uint32 // next expected data offset
	r2tEnd uint32
	done   chan struct{}
	err    status
}

func newQueue(t *Target, nc net.Conn) *queue {
	return &queue{t: t, nc: nc, c: newConn(nc), xfers: map[uint16]*xfer{}, sem: make(chan struct{}, adminDepth)}
}

func (q *queue) sqhd() uint16 {
	if q.sqflowOff {
		return 0xFFFF
	}
	return uint16(q.head.Load())
}

func (q *queue) advanceHead() {
	if q.size == 0 {
		return
	}
	for {
		h := q.head.Load()
		if q.head.CompareAndSwap(h, (h+1)%uint32(q.size)) {
			return
		}
	}
}

func (q *queue) run() {
	defer q.shutdown()
	ic := make([]byte, icLen)
	if _, err := io.ReadFull(q.c.br, ic); err != nil {
		return
	}
	p, err := decodeIC(ic, pduICReq)
	if err == nil && p.pfv != 0 {
		err = &protoErr{fes: fesUnsupportedPrm, fei: 8, msg: "unsupported PDU format version", hdr: ic[:8]}
	}
	if err != nil {
		q.fatal(err)
		return
	}
	q.c.hdgst = p.digest&digestHeader != 0
	q.c.ddgst = p.digest&digestData != 0
	q.c.sendAlign = (int(p.align) + 1) * 4 // HPDA: 0's based dwords
	resp := encodeIC(pduICResp, icParams{pfv: 0, align: 0, digest: p.digest & 3, maxValue: MaxTransfer})
	q.c.wmu.Lock()
	q.c.bw.Write(resp)
	err = q.c.flush()
	q.c.wmu.Unlock()
	if err != nil {
		return
	}
	for !q.closeAfter.Load() {
		p, err := q.c.read()
		if err != nil {
			q.fatal(err)
			return
		}
		switch p.typ {
		case pduCapsuleCmd:
			if p.hlen != cmdHLen {
				q.fatal(&protoErr{fes: fesInvalidHeader, fei: 2, msg: "bad capsule header length", hdr: p.hdr[:8]})
				return
			}
			q.onCommand(p)
		case pduH2CData:
			if err := q.onData(p); err != nil {
				q.fatal(err)
				return
			}
		case pduH2CTermReq:
			q.t.logf("nvmet: host terminated connection (FES %d)", int(p.hdr[8])|int(p.hdr[9])<<8)
			return
		default:
			q.fatal(&protoErr{fes: fesInvalidHeader, fei: 0, msg: "unexpected PDU type", hdr: p.hdr[:8]})
			return
		}
	}
}

func (q *queue) fatal(err error) {
	var pe *protoErr
	if errors.As(err, &pe) {
		q.t.logf("nvmet: %s: %v", q.nc.RemoteAddr(), pe)
		q.c.terminate(pduC2HTermReq, pe)
		return
	}
	if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.ErrUnexpectedEOF) {
		q.t.logf("nvmet: %s: %v", q.nc.RemoteAddr(), err)
	}
}

func (q *queue) shutdown() {
	q.nc.Close() // unblocks any writer stuck on a dead peer
	q.mu.Lock()
	for tag, x := range q.xfers {
		x.err = stTransientTransport
		close(x.done)
		delete(q.xfers, tag)
	}
	q.mu.Unlock()
	q.inflight.Wait()
	if q.ctrl != nil {
		q.ctrl.queueGone(q)
	}
}

func (q *queue) onCommand(p *pdu) {
	s := sqe(append([]byte(nil), p.hdr[8:cmdHLen]...))
	q.advanceHead()
	if !q.connected && !(s.opcode() == opFabrics && s.fctype() == fcConnect) {
		q.respond(s.cid(), 0, 0, stCmdSeqError)
		return
	}
	var in []byte
	var x *xfer
	if s.dir() == dirH2C && s.sglLen() > 0 {
		need := s.sglLen()
		limit := uint32(inCapsuleIO)
		if q.qid == 0 {
			limit = inCapsuleAdm
		}
		switch s.sglType() {
		case sglInCapsule:
			if s.sglAddr() != 0 || uint32(len(p.data)) < need || need > limit {
				q.respond(s.cid(), 0, 0, stSGLLenInvalid)
				return
			}
			if p.dataDigestErr {
				q.respond(s.cid(), 0, 0, stTransientTransport)
				return
			}
			in = p.data[:need]
		case sglTransport:
			if need > MaxTransfer {
				q.respond(s.cid(), 0, 0, stSGLLenInvalid)
				return
			}
			x = q.newXfer(s.cid(), need)
			if err := q.sendR2T(x); err != nil {
				return
			}
		default:
			q.respond(s.cid(), 0, 0, stSGLTypeInvalid)
			return
		}
	}
	run := func() {
		if x != nil {
			<-x.done
			if x.err != stSuccess {
				q.respond(s.cid(), 0, 0, x.err)
				return
			}
			in = x.buf
		}
		q.exec(s, in)
	}
	if x == nil && (q.qid == 0 || !q.connected) {
		run() // admin and connect commands run in order on the reader
		return
	}
	sem := q.sem
	sem <- struct{}{}
	q.inflight.Add(1)
	go func() {
		defer func() { <-sem; q.inflight.Done() }()
		run()
	}()
}

func (q *queue) newXfer(cid uint16, n uint32) *xfer {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.xfers[q.nextTag] != nil {
		q.nextTag++
	}
	x := &xfer{cid: cid, tag: q.nextTag, buf: make([]byte, n), done: make(chan struct{})}
	q.nextTag++
	q.xfers[x.tag] = x
	return x
}

func (q *queue) sendR2T(x *xfer) error {
	l := min(uint32(len(x.buf))-x.off, MaxTransfer)
	x.r2tEnd = x.off + l
	return q.c.send(pduR2T, 0, dataPSH(x.cid, x.tag, x.off, l), nil)
}

func (q *queue) onData(p *pdu) error {
	if p.hlen != dataHLen {
		return &protoErr{fes: fesInvalidHeader, fei: 2, msg: "bad H2CData header length", hdr: p.hdr}
	}
	cid, tag, off, l := parseDataPSH(p.hdr)
	q.mu.Lock()
	x := q.xfers[tag]
	q.mu.Unlock()
	if x == nil || x.cid != cid {
		return &protoErr{fes: fesInvalidHeader, fei: 10, msg: "H2CData for unknown transfer tag", hdr: p.hdr}
	}
	if off != x.off || off+l > x.r2tEnd || uint32(len(p.data)) != l {
		return &protoErr{fes: fesOutOfRange, fei: 12, msg: "H2CData outside the R2T window", hdr: p.hdr}
	}
	copy(x.buf[off:], p.data)
	x.off += l
	if p.dataDigestErr {
		x.err = stTransientTransport
	}
	if x.off < x.r2tEnd {
		return nil
	}
	if x.off == uint32(len(x.buf)) {
		q.mu.Lock()
		delete(q.xfers, tag)
		q.mu.Unlock()
		close(x.done)
		return nil
	}
	return q.sendR2T(x)
}

// respond sends a completion with no data.
func (q *queue) respond(cid uint16, dw0, dw1 uint32, st status) {
	q.c.wmu.Lock()
	defer q.c.wmu.Unlock()
	q.c.writePDU(pduCapsuleResp, 0, cqe(dw0, dw1, q.sqhd(), q.qid, cid, st), nil)
	q.c.flush()
}

// complete sends controller→host data (C2HData PDUs) then the completion.
func (q *queue) complete(s sqe, dw0, dw1 uint32, st status, out []byte) {
	q.c.wmu.Lock()
	defer q.c.wmu.Unlock()
	if st == stSuccess && len(out) > 0 && s.dir() == dirC2H {
		n := min(len(out), int(s.sglLen()))
		for off := 0; off < n; off += MaxTransfer {
			end := min(off+MaxTransfer, n)
			var fl uint8
			if end == n {
				fl = flagLast
			}
			if err := q.c.writePDU(pduC2HData, fl, dataPSH(s.cid(), 0, uint32(off), uint32(end-off)), out[off:end]); err != nil {
				return
			}
		}
	}
	q.c.writePDU(pduCapsuleResp, 0, cqe(dw0, dw1, q.sqhd(), q.qid, s.cid(), st), nil)
	q.c.flush()
}

func (q *queue) exec(s sqe, in []byte) {
	var dw0, dw1 uint32
	var st status
	var out []byte
	switch {
	case s.opcode() == opFabrics:
		dw0, dw1, st = q.fabrics(s, in)
	case q.qid == 0:
		var noReply bool
		dw0, st, out, noReply = q.admin(s, in)
		if noReply {
			return
		}
	default:
		q.ctrl.kaTouch()
		dw0, st, out = q.io(s, in)
	}
	q.complete(s, dw0, dw1, st, out)
}
