package nvmet

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// This file is a small NVMe/TCP *host* (initiator). Its bring-up follows the
// Linux nvme-tcp driver step by step and applies the same validity checks,
// so it doubles as a conformance probe for any NVMe/TCP target.

type HostOptions struct {
	HostNQN      string
	HostID       [16]byte
	HeaderDigest bool
	DataDigest   bool
	KATO         time.Duration // 0 = no keep-alive (discovery default)
	IOQueues     int           // default 2
	QueueSize    uint16        // default 128
}

// NVMeError is a non-success completion.
type NVMeError struct {
	Status uint16 // (SCT << 8) | SC
	DNR    bool
}

func (e *NVMeError) Error() string {
	return fmt.Sprintf("nvme status sct=%d sc=0x%02x dnr=%v", e.Status>>8, e.Status&0xFF, e.DNR)
}

// StatusOf extracts the (SCT<<8)|SC status from an error, or 0xFFFF.
func StatusOf(err error) uint16 {
	var ne *NVMeError
	if errors.As(err, &ne) {
		return ne.Status
	}
	return 0xFFFF
}

type hostReq struct {
	out  []byte // host→controller data (R2T path)
	in   []byte // controller→host buffer
	got  int
	cqe  []byte
	err  error
	done chan struct{}
}

type hostQueue struct {
	c        *conn
	qid      uint16
	maxH2C   uint32
	inCap    int
	mu       sync.Mutex
	nextCID  uint16
	pending  map[uint16]*hostReq
	dead     error
	readDone chan struct{}
}

func dialQueue(ctx context.Context, addr string, o HostOptions) (*hostQueue, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	q := &hostQueue{c: newConn(nc), pending: map[uint16]*hostReq{}, readDone: make(chan struct{})}
	var dg uint8
	if o.HeaderDigest {
		dg |= digestHeader
	}
	if o.DataDigest {
		dg |= digestData
	}
	q.c.wmu.Lock()
	q.c.bw.Write(encodeIC(pduICReq, icParams{pfv: 0, align: 0, digest: dg, maxValue: 0}))
	err = q.c.flush()
	q.c.wmu.Unlock()
	if err != nil {
		nc.Close()
		return nil, err
	}
	b := make([]byte, icLen)
	nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := io.ReadFull(q.c.br, b); err != nil {
		nc.Close()
		return nil, fmt.Errorf("ICResp: %w", err)
	}
	nc.SetReadDeadline(time.Time{})
	p, err := decodeIC(b, pduICResp)
	switch {
	case err != nil:
	case p.pfv != 0:
		err = fmt.Errorf("ICResp: unsupported pfv %d", p.pfv)
	case p.align != 0:
		err = fmt.Errorf("ICResp: unsupported cpda %d", p.align) // Linux rejects cpda != 0
	case p.digest&3 != dg:
		err = fmt.Errorf("ICResp: digest mismatch (asked %d, got %d)", dg, p.digest)
	case p.maxValue < 4096 || p.maxValue%4 != 0:
		err = fmt.Errorf("ICResp: invalid maxh2cdata %d", p.maxValue)
	}
	if err != nil {
		nc.Close()
		return nil, err
	}
	q.c.hdgst, q.c.ddgst, q.maxH2C = o.HeaderDigest, o.DataDigest, p.maxValue
	go q.readLoop()
	return q, nil
}

func (q *hostQueue) fail(err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.dead == nil {
		q.dead = err
	}
	for cid, r := range q.pending {
		r.err = err
		close(r.done)
		delete(q.pending, cid)
	}
}

func (q *hostQueue) readLoop() {
	defer close(q.readDone)
	for {
		p, err := q.c.read()
		if err != nil {
			q.fail(fmt.Errorf("queue %d: %w", q.qid, err))
			return
		}
		switch p.typ {
		case pduC2HData:
			cid, _, off, l := parseDataPSH(p.hdr)
			q.mu.Lock()
			r := q.pending[cid]
			q.mu.Unlock()
			if r == nil || int(off)+int(l) > len(r.in) || int(l) != len(p.data) || p.dataDigestErr {
				q.fail(fmt.Errorf("queue %d: bad C2HData (cid %d off %d len %d digestErr %v)", q.qid, cid, off, l, p.dataDigestErr))
				return
			}
			copy(r.in[off:], p.data)
			r.got += int(l)
		case pduR2T:
			cid, tag, off, l := parseDataPSH(p.hdr)
			q.mu.Lock()
			r := q.pending[cid]
			q.mu.Unlock()
			if r == nil || int(off)+int(l) > len(r.out) {
				q.fail(fmt.Errorf("queue %d: bad R2T", q.qid))
				return
			}
			q.c.wmu.Lock()
			for sent := uint32(0); sent < l; {
				n := min(l-sent, q.maxH2C)
				var fl uint8
				if sent+n == l {
					fl = flagLast
				}
				q.c.writePDU(pduH2CData, fl, dataPSH(cid, tag, off+sent, n), r.out[off+sent:off+sent+n])
				sent += n
			}
			q.c.flush()
			q.c.wmu.Unlock()
		case pduCapsuleResp:
			cid := binary.LittleEndian.Uint16(p.hdr[8+12:])
			q.mu.Lock()
			r := q.pending[cid]
			delete(q.pending, cid)
			q.mu.Unlock()
			if r == nil {
				q.fail(fmt.Errorf("queue %d: completion for unknown cid %d", q.qid, cid))
				return
			}
			r.cqe = append([]byte(nil), p.hdr[8:24]...)
			close(r.done)
		case pduC2HTermReq:
			q.fail(fmt.Errorf("queue %d: target terminated connection (FES %d)", q.qid, binary.LittleEndian.Uint16(p.hdr[8:])))
			return
		default:
			q.fail(fmt.Errorf("queue %d: unexpected PDU type %d", q.qid, p.typ))
			return
		}
	}
}

// submit sends a command; out is host→controller data, inLen the expected
// controller→host bytes. It returns the CQE.
func (q *hostQueue) submit(ctx context.Context, s sqe, out []byte, inLen int) ([]byte, []byte, error) {
	r := &hostReq{out: out, done: make(chan struct{})}
	if inLen > 0 {
		r.in = make([]byte, inLen)
	}
	q.mu.Lock()
	if q.dead != nil {
		q.mu.Unlock()
		return nil, nil, q.dead
	}
	for q.pending[q.nextCID] != nil {
		q.nextCID++
	}
	cid := q.nextCID
	q.nextCID++
	q.pending[cid] = r
	q.mu.Unlock()

	binary.LittleEndian.PutUint16(s[2:], cid)
	s[1] = 1 << 6 // PSDT: SGL
	var capsule []byte
	switch {
	case len(out) > 0 && len(out) <= q.inCap:
		binary.LittleEndian.PutUint64(s[24:], 0)
		binary.LittleEndian.PutUint32(s[32:], uint32(len(out)))
		s[39] = sglInCapsule
		capsule = out
	case len(out) > 0:
		binary.LittleEndian.PutUint32(s[32:], uint32(len(out)))
		s[39] = sglTransport
	default:
		binary.LittleEndian.PutUint32(s[32:], uint32(inLen))
		s[39] = sglTransport
	}
	if err := q.c.send(pduCapsuleCmd, 0, s, capsule); err != nil {
		return nil, nil, err
	}
	select {
	case <-r.done:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	if r.err != nil {
		return nil, nil, r.err
	}
	w := binary.LittleEndian.Uint16(r.cqe[14:])
	if st := (w>>9&7)<<8 | (w >> 1 & 0xFF); st != 0 {
		return r.cqe, nil, &NVMeError{Status: st, DNR: w&(1<<15) != 0}
	}
	if inLen > 0 && r.got != inLen {
		return r.cqe, nil, fmt.Errorf("short data transfer: %d of %d bytes", r.got, inLen)
	}
	return r.cqe, r.in, nil
}

func (q *hostQueue) close() {
	q.c.nc.Close()
	<-q.readDone
}

func newSQE(op uint8) sqe { s := make(sqe, 64); s[0] = op; return s }

func (q *hostQueue) connect(ctx context.Context, o HostOptions, subnqn string, qid uint16, sqsize uint16, kato uint32, cntlid uint16) (uint16, error) {
	s := newSQE(opFabrics)
	s[4] = fcConnect
	binary.LittleEndian.PutUint32(s[40:], uint32(qid)<<16)
	binary.LittleEndian.PutUint16(s[44:], sqsize-1)
	binary.LittleEndian.PutUint32(s[48:], kato)
	d := make([]byte, 1024)
	copy(d, o.HostID[:])
	binary.LittleEndian.PutUint16(d[16:], cntlid)
	putNQN(d[256:512], subnqn)
	putNQN(d[512:768], o.HostNQN)
	q.qid = qid
	q.inCap = 8192
	c, _, err := q.submit(ctx, s, d, 0)
	if err != nil {
		return 0, fmt.Errorf("connect qid %d: %w", qid, err)
	}
	if auth := binary.LittleEndian.Uint32(c) >> 16 & 3; auth != 0 {
		return 0, errors.New("target requires authentication")
	}
	return binary.LittleEndian.Uint16(c), nil
}

// ---------------------------------------------------------------------------

type IdentifyController struct {
	Serial, Model, Firmware, SubNQN string
	CNTLID                          uint16
	Version                         uint32
	CMIC, MDTS, CntrlType, VWC      uint8
	OAES, SGLS, IOCCSZ, IORCSZ, NN  uint32
	MaxCmd, KAS, ICDOFF, ONCS       uint16
	ANATT                           uint8
	NANAGRPID, MNAN                 uint32
}

type NamespaceInfo struct {
	ID            uint32
	Blocks        uint64
	BlockSize     uint32
	WriteProtect  bool
	ANAGroup      uint32
	NGUID, UUID   [16]byte
	EUI64         [8]byte
	CSI           int
	Deallocated0s bool
}

type DiscoveryEntry struct {
	TrType, AdrFam, SubType uint8
	PortID, CNTLID          uint16
	TrSvcID, SubNQN, TrAddr string
}

// Host is a connected NVMe/TCP controller session.
type Host struct {
	opts   HostOptions
	addr   string
	nqn    string
	admin  *hostQueue
	ios    []*hostQueue
	rr     atomic.Uint32
	CNTLID uint16
	CAP    uint64
	Ctrl   IdentifyController
	Events chan uint32
	stopKA chan struct{}
	kaWG   sync.WaitGroup
}

func (h *Host) adminCmd(ctx context.Context, s sqe, out []byte, inLen int) ([]byte, []byte, error) {
	return h.admin.submit(ctx, s, out, inLen)
}

func (h *Host) propGet(ctx context.Context, off uint32, size8 bool) (uint64, error) {
	s := newSQE(opFabrics)
	s[4] = fcPropertyGet
	if size8 {
		s[40] = 1
	}
	binary.LittleEndian.PutUint32(s[44:], off)
	c, _, err := h.adminCmd(ctx, s, nil, 0)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(c), nil
}

func (h *Host) propSet(ctx context.Context, off uint32, v uint32) error {
	s := newSQE(opFabrics)
	s[4] = fcPropertySet
	binary.LittleEndian.PutUint32(s[44:], off)
	binary.LittleEndian.PutUint64(s[48:], uint64(v))
	_, _, err := h.adminCmd(ctx, s, nil, 0)
	return err
}

func (h *Host) identify(ctx context.Context, cns uint8, nsid uint32) ([]byte, error) {
	s := newSQE(admIdentify)
	binary.LittleEndian.PutUint32(s[4:], nsid)
	s[40] = cns
	_, d, err := h.adminCmd(ctx, s, nil, 4096)
	return d, err
}

// GetLog reads a log page with offset (extended data).
func (h *Host) GetLog(ctx context.Context, lid uint8, lsp uint8, rae bool, off uint64, n int) ([]byte, error) {
	s := newSQE(admGetLogPage)
	binary.LittleEndian.PutUint32(s[4:], 0xFFFFFFFF)
	numd := uint32(n/4 - 1)
	dw10 := uint32(lid) | uint32(lsp)<<8 | (numd&0xFFFF)<<16
	if rae {
		dw10 |= 1 << 15
	}
	binary.LittleEndian.PutUint32(s[40:], dw10)
	binary.LittleEndian.PutUint32(s[44:], numd>>16)
	binary.LittleEndian.PutUint32(s[48:], uint32(off))
	binary.LittleEndian.PutUint32(s[52:], uint32(off>>32))
	_, d, err := h.adminCmd(ctx, s, nil, n)
	return d, err
}

func (h *Host) SetFeature(ctx context.Context, fid uint8, v uint32) (uint32, error) {
	s := newSQE(admSetFeatures)
	s[40] = fid
	binary.LittleEndian.PutUint32(s[44:], v)
	c, _, err := h.adminCmd(ctx, s, nil, 0)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(c), nil
}

func parseIdentifyController(b []byte) IdentifyController {
	trim := func(x []byte) string {
		s := string(x)
		for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == 0) {
			s = s[:len(s)-1]
		}
		return s
	}
	le16 := func(o int) uint16 { return binary.LittleEndian.Uint16(b[o:]) }
	le32 := func(o int) uint32 { return binary.LittleEndian.Uint32(b[o:]) }
	return IdentifyController{
		Serial: trim(b[4:24]), Model: trim(b[24:64]), Firmware: trim(b[64:72]), SubNQN: cstr(b[768:1024]),
		CMIC: b[76], MDTS: b[77], CNTLID: le16(78), Version: le32(80), OAES: le32(92), CntrlType: b[111],
		KAS: le16(320), ANATT: b[342], NANAGRPID: le32(348), MNAN: le32(540), MaxCmd: le16(514), NN: le32(516), ONCS: le16(520),
		VWC: b[525], SGLS: le32(536), IOCCSZ: le32(1792), IORCSZ: le32(1796), ICDOFF: le16(1800),
	}
}

// Connect performs the Linux-style controller bring-up on the admin queue.
func Connect(ctx context.Context, addr, subnqn string, o HostOptions) (*Host, error) {
	if o.HostNQN == "" {
		o.HostNQN = "nqn.2014-08.org.nvmexpress:uuid:00000000-0000-0000-0000-000000000000"
	}
	if o.IOQueues == 0 {
		o.IOQueues = 2
	}
	if o.QueueSize == 0 {
		o.QueueSize = 128
	}
	discovery := subnqn == DiscoveryNQN
	aq, err := dialQueue(ctx, addr, o)
	if err != nil {
		return nil, err
	}
	h := &Host{opts: o, addr: addr, nqn: subnqn, admin: aq, Events: make(chan uint32, 8), stopKA: make(chan struct{})}
	fail := func(err error) (*Host, error) { h.Close(); return nil, err }
	if h.CNTLID, err = aq.connect(ctx, o, subnqn, 0, 32, uint32(o.KATO/time.Millisecond), 0xFFFF); err != nil {
		return fail(err)
	}
	if h.CAP, err = h.propGet(ctx, 0x00, true); err != nil {
		return fail(fmt.Errorf("get CAP: %w", err))
	}
	if h.CAP>>16&1 == 0 {
		return fail(errors.New("CAP.CQR must be set for fabrics"))
	}
	if _, err := h.propGet(ctx, 0x08, false); err != nil {
		return fail(fmt.Errorf("get VS: %w", err))
	}
	if err := h.propSet(ctx, 0x14, 1|6<<16|4<<20); err != nil { // EN, IOSQES=6, IOCQES=4
		return fail(fmt.Errorf("set CC: %w", err))
	}
	deadline := time.Now().Add(time.Duration(h.CAP>>24&0xFF) * 500 * time.Millisecond)
	for {
		csts, err := h.propGet(ctx, 0x1C, false)
		if err != nil {
			return fail(err)
		}
		if csts&1 == 1 {
			break
		}
		if time.Now().After(deadline) {
			return fail(errors.New("controller not ready (CSTS.RDY)"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	id, err := h.identify(ctx, 0x01, 0)
	if err != nil {
		return fail(fmt.Errorf("identify controller: %w", err))
	}
	h.Ctrl = parseIdentifyController(id)
	c := h.Ctrl
	// the checks Linux applies to fabrics controllers
	switch {
	case c.IOCCSZ < 4:
		err = fmt.Errorf("ioccsz %d < 4", c.IOCCSZ)
	case c.IORCSZ < 1:
		err = errors.New("missing iorcsz")
	case c.MaxCmd == 0:
		err = errors.New("missing maxcmd")
	case !discovery && c.KAS == 0:
		err = errors.New("keep-alive support is mandatory for fabrics")
	case c.ICDOFF != 0:
		err = fmt.Errorf("icdoff %d is not supported", c.ICDOFF)
	case c.SGLS&3 == 0:
		err = errors.New("mandatory SGLs are not supported")
	case c.SubNQN != subnqn:
		err = fmt.Errorf("mismatching subsysnqn %q", c.SubNQN)
	case discovery && c.CntrlType != 2, !discovery && c.CntrlType != 1:
		err = fmt.Errorf("unexpected controller type %d", c.CntrlType)
	case c.CNTLID != h.CNTLID:
		err = fmt.Errorf("identify cntlid %d != connect cntlid %d", c.CNTLID, h.CNTLID)
	}
	if err != nil {
		return fail(err)
	}
	if o.KATO > 0 {
		h.kaWG.Add(1)
		go h.keepAlive(o.KATO / 2)
	}
	if discovery {
		return h, nil
	}
	nq, err := h.SetFeature(ctx, 0x07, uint32(o.IOQueues-1)|uint32(o.IOQueues-1)<<16)
	if err != nil {
		return fail(fmt.Errorf("set number of queues: %w", err))
	}
	if c.OAES != 0 {
		if _, err := h.SetFeature(ctx, 0x0B, c.OAES); err != nil {
			return fail(fmt.Errorf("set AEC: %w", err))
		}
	}
	go h.aerLoop()
	n := min(int(nq&0xFFFF), int(nq>>16)) + 1
	ioIn := int(c.IOCCSZ)*16 - 64
	for qid := 1; qid <= min(n, o.IOQueues); qid++ {
		q, err := dialQueue(ctx, addr, o)
		if err != nil {
			return fail(err)
		}
		if _, err := q.connect(ctx, o, subnqn, uint16(qid), min(o.QueueSize, c.MaxCmd), 0, h.CNTLID); err != nil {
			q.close()
			return fail(err)
		}
		q.inCap = ioIn
		h.ios = append(h.ios, q)
	}
	return h, nil
}

func (h *Host) keepAlive(every time.Duration) {
	defer h.kaWG.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-h.stopKA:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			h.adminCmd(ctx, newSQE(admKeepAlive), nil, 0)
			cancel()
		}
	}
}

func (h *Host) aerLoop() {
	for {
		c, _, err := h.adminCmd(context.Background(), newSQE(admAER), nil, 0)
		if err != nil {
			return
		}
		select {
		case h.Events <- binary.LittleEndian.Uint32(c):
		default:
		}
	}
}

func (h *Host) Namespaces(ctx context.Context) ([]NamespaceInfo, error) {
	list, err := h.identify(ctx, 0x02, 0)
	if err != nil {
		return nil, err
	}
	var out []NamespaceInfo
	for i := 0; i < 1024; i++ {
		id := binary.LittleEndian.Uint32(list[4*i:])
		if id == 0 {
			break
		}
		b, err := h.identify(ctx, 0x00, id)
		if err != nil {
			return nil, err
		}
		lbaf := binary.LittleEndian.Uint32(b[128+4*int(b[26]&0xF):])
		ns := NamespaceInfo{ID: id, Blocks: binary.LittleEndian.Uint64(b), BlockSize: 1 << (lbaf >> 16 & 0xFF),
			WriteProtect: b[99]&1 != 0, ANAGroup: binary.LittleEndian.Uint32(b[92:]), CSI: -1, Deallocated0s: b[33]&7 == 1}
		copy(ns.NGUID[:], b[104:120])
		copy(ns.EUI64[:], b[120:128])
		d, err := h.identify(ctx, 0x03, id)
		if err != nil {
			return nil, err
		}
		for off := 0; off+4 <= len(d) && d[off] != 0; off += 4 + int(d[off+1]) {
			v := d[off+4 : off+4+int(d[off+1])]
			switch d[off] {
			case 0x02:
				if [16]byte(v) != ns.NGUID {
					return nil, fmt.Errorf("ns %d: NGUID differs between Identify NS and descriptor list", id)
				}
			case 0x03:
				copy(ns.UUID[:], v)
			case 0x04:
				ns.CSI = int(v[0])
			}
		}
		out = append(out, ns)
	}
	return out, nil
}

// ANAState reads the ANA log exactly as Linux does (buffer sized from
// NANAGRPID and MNAN) and returns the state of group 1.
func (h *Host) ANAState(ctx context.Context) (ANAState, uint64, error) {
	size := 16 + int(h.Ctrl.NANAGRPID)*32 + int(h.Ctrl.MNAN)*4
	size = (size + 3) &^ 3
	b, err := h.GetLog(ctx, 0x0C, 0, false, 0, size)
	if err != nil {
		return 0, 0, err
	}
	ngrps := int(binary.LittleEndian.Uint16(b[8:]))
	if ngrps == 0 {
		return 0, 0, errors.New("no ANA groups")
	}
	off := 16 // validate like nvme_parse_ana_log: every descriptor + NSID list fits
	for i := 0; i < ngrps; i++ {
		if off+32 > len(b) {
			return 0, 0, errors.New("invalid ANA log: descriptor beyond buffer")
		}
		n := int(binary.LittleEndian.Uint32(b[off+4:]))
		if off+32+4*n > len(b) {
			return 0, 0, fmt.Errorf("invalid ANA log: %d NSIDs do not fit a %d-byte buffer (MNAN=%d)", n, len(b), h.Ctrl.MNAN)
		}
		off += 32 + 4*n
	}
	return ANAState(b[16+16]), binary.LittleEndian.Uint64(b), nil
}

func (h *Host) ioq() *hostQueue { return h.ios[int(h.rr.Add(1))%len(h.ios)] }

func rwSQE(op uint8, nsid uint32, slba uint64, nlb uint32, fua bool) sqe {
	s := newSQE(op)
	binary.LittleEndian.PutUint32(s[4:], nsid)
	binary.LittleEndian.PutUint64(s[40:], slba)
	dw12 := (nlb - 1) & 0xFFFF
	if fua {
		dw12 |= 1 << 30
	}
	binary.LittleEndian.PutUint32(s[48:], dw12)
	return s
}

func (h *Host) Read(ctx context.Context, nsid uint32, slba uint64, nlb uint32, bs int) ([]byte, error) {
	_, d, err := h.ioq().submit(ctx, rwSQE(ioRead, nsid, slba, nlb, false), nil, int(nlb)*bs)
	return d, err
}

func (h *Host) Write(ctx context.Context, nsid uint32, slba uint64, data []byte, bs int, fua bool) error {
	_, _, err := h.ioq().submit(ctx, rwSQE(ioWrite, nsid, slba, uint32(len(data)/bs), fua), data, 0)
	return err
}

func (h *Host) WriteZeroes(ctx context.Context, nsid uint32, slba uint64, nlb uint32) error {
	_, _, err := h.ioq().submit(ctx, rwSQE(ioWriteZeroes, nsid, slba, nlb, false), nil, 0)
	return err
}

func (h *Host) Flush(ctx context.Context, nsid uint32) error {
	s := newSQE(ioFlush)
	binary.LittleEndian.PutUint32(s[4:], nsid)
	_, _, err := h.ioq().submit(ctx, s, nil, 0)
	return err
}

// Deallocate issues Dataset Management with AD for [slba, slba+nlb) ranges.
func (h *Host) Deallocate(ctx context.Context, nsid uint32, ranges [][2]uint64) error {
	s := newSQE(ioDSM)
	binary.LittleEndian.PutUint32(s[4:], nsid)
	binary.LittleEndian.PutUint32(s[40:], uint32(len(ranges)-1))
	binary.LittleEndian.PutUint32(s[44:], 1<<2)
	d := make([]byte, 16*len(ranges))
	for i, r := range ranges {
		binary.LittleEndian.PutUint32(d[16*i+4:], uint32(r[1]))
		binary.LittleEndian.PutUint64(d[16*i+8:], r[0])
	}
	_, _, err := h.ioq().submit(ctx, s, d, 0)
	return err
}

// Shutdown performs a normal controller shutdown (CC.SHN) and disconnects.
func (h *Host) Shutdown(ctx context.Context) error {
	cc, err := h.propGet(ctx, 0x14, false)
	if err == nil {
		err = h.propSet(ctx, 0x14, uint32(cc)|1<<14)
	}
	for i := 0; err == nil && i < 100; i++ {
		var csts uint64
		if csts, err = h.propGet(ctx, 0x1C, false); err == nil && csts>>2&3 == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.Close()
	return err
}

func (h *Host) Close() {
	select {
	case <-h.stopKA:
	default:
		close(h.stopKA)
	}
	h.kaWG.Wait()
	for _, q := range h.ios {
		q.close()
	}
	if h.admin != nil {
		h.admin.close()
	}
}

// Discover reads the discovery log page from a target.
func Discover(ctx context.Context, addr string, o HostOptions) ([]DiscoveryEntry, error) {
	h, err := Connect(ctx, addr, DiscoveryNQN, o)
	if err != nil {
		return nil, err
	}
	defer h.Close()
	hdr, err := h.GetLog(ctx, 0x70, 0, false, 0, 1024)
	if err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint64(hdr[8:]))
	if n == 0 {
		return nil, nil
	}
	b, err := h.GetLog(ctx, 0x70, 0, false, 1024, 1024*n) // extended data: read past the header
	if err != nil {
		return nil, err
	}
	out := make([]DiscoveryEntry, n)
	for i := range out {
		r := b[1024*i:]
		out[i] = DiscoveryEntry{TrType: r[0], AdrFam: r[1], SubType: r[2],
			PortID: binary.LittleEndian.Uint16(r[4:]), CNTLID: binary.LittleEndian.Uint16(r[6:]),
			TrSvcID: cstr(r[32:64]), SubNQN: cstr(r[256:512]), TrAddr: cstr(r[512:768])}
	}
	return out, nil
}
