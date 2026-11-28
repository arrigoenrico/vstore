package nvmet

import (
	"encoding/binary"
	"net"
	"sync"
	"time"
)

// controller is a dynamic NVMe-oF controller: created by an admin-queue
// Connect, joined by I/O-queue Connects, destroyed when the admin queue goes.
type controller struct {
	t         *Target
	id        uint16
	sub       *subsystem // nil for the discovery controller
	discovery bool
	hostNQN   string
	subNQN    string
	hostID    [16]byte
	localAddr net.Addr

	mu        sync.Mutex
	cc, csts  uint32
	kato      time.Duration
	kaTimer   *time.Timer
	nq        uint16
	queues    map[uint16]*queue
	aers      []aerSlot
	pending   []uint32
	aec       uint32
	anaMasked bool
	dead      bool
}

type aerSlot struct {
	q   *queue
	cid uint16
}

func (c *controller) kaTouch() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kaTimer != nil {
		c.kaTimer.Reset(c.kato + katoGrace)
	}
}

func (c *controller) setKATO(ms uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kato = time.Duration(ms) * time.Millisecond
	if c.kaTimer != nil {
		c.kaTimer.Stop()
		c.kaTimer = nil
	}
	if ms > 0 {
		c.kaTimer = time.AfterFunc(c.kato+katoGrace, func() {
			c.t.logf("nvmet: controller %d (%s): keep-alive timeout, tearing down", c.id, c.hostNQN)
			c.teardown()
		})
	}
}

func (c *controller) teardown() {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return
	}
	c.dead = true
	if c.kaTimer != nil {
		c.kaTimer.Stop()
	}
	qs := make([]*queue, 0, len(c.queues))
	for _, q := range c.queues {
		qs = append(qs, q)
	}
	c.aers, c.pending = nil, nil
	c.mu.Unlock()
	c.t.dropController(c)
	for _, q := range qs {
		q.nc.Close()
	}
}

func (c *controller) queueGone(q *queue) {
	c.mu.Lock()
	if c.queues[q.qid] == q {
		delete(c.queues, q.qid)
	}
	aers := c.aers[:0]
	for _, a := range c.aers {
		if a.q != q {
			aers = append(aers, a)
		}
	}
	c.aers = aers
	c.mu.Unlock()
	if q.qid == 0 {
		c.teardown()
	}
}

func (c *controller) postEvent(dw0 uint32) {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return
	}
	if len(c.aers) == 0 {
		c.pending = append(c.pending, dw0)
		c.mu.Unlock()
		return
	}
	a := c.aers[0]
	c.aers = c.aers[1:]
	c.mu.Unlock()
	a.q.respond(a.cid, dw0, 0, stSuccess)
}

const anaChangeEvent = 0x2 | 0x03<<8 | 0x0C<<16 // notice / ANA change / log 0Ch

func (c *controller) notifyANA() {
	c.mu.Lock()
	enabled := c.aec&(1<<11) != 0 && !c.anaMasked
	if enabled {
		c.anaMasked = true // until the host reads the ANA log
	}
	c.mu.Unlock()
	if enabled {
		c.postEvent(anaChangeEvent)
	}
}

// ---------------------------------------------------------------------------
// Fabrics commands

func (q *queue) fabrics(s sqe, in []byte) (uint32, uint32, status) {
	switch s.fctype() {
	case fcConnect:
		return q.connect(s, in)
	case fcPropertyGet, fcPropertySet:
		if q.qid != 0 || q.ctrl == nil {
			return 0, 0, stInvalidField
		}
		q.ctrl.kaTouch()
		if s.fctype() == fcPropertyGet {
			return q.ctrl.propGet(s)
		}
		return 0, 0, q.ctrl.propSet(s)
	case fcDisconnect:
		q.closeAfter.Store(true)
		return 0, 0, stSuccess
	}
	return 0, 0, stInvalidOpcode
}

func invalidParam(attr uint32, offset uint32) (uint32, uint32, status) {
	return attr | offset<<16, 0, stConnectInvalPrm
}

func (q *queue) connect(s sqe, in []byte) (uint32, uint32, status) {
	if q.connected {
		return 0, 0, stCmdSeqError
	}
	recfmt, qid := uint16(s.cdw(10)), uint16(s.cdw(10)>>16)
	sqsize, cattr := uint16(s.cdw(11)), uint8(s.cdw(11)>>16)
	kato := s.cdw(12)
	if recfmt != 0 {
		return 0, 0, stIncompatFormat
	}
	if len(in) < 1024 {
		return invalidParam(1, 0)
	}
	var hostID [16]byte
	copy(hostID[:], in[:16])
	cntlid := binary.LittleEndian.Uint16(in[16:])
	subNQN, hostNQN := cstr(in[256:512]), cstr(in[512:768])
	if sqsize == 0 {
		return invalidParam(0, 44)
	}
	disc := subNQN == DiscoveryNQN
	var sub *subsystem
	if !disc {
		if sub = q.t.lookupSubsys(subNQN); sub == nil {
			q.t.logf("nvmet: connect from %s to unknown subsystem %q", hostNQN, subNQN)
			return invalidParam(1, 256)
		}
		if len(sub.AllowedHosts) > 0 {
			ok := false
			for _, h := range sub.AllowedHosts {
				ok = ok || h == hostNQN
			}
			if !ok {
				return 0, 0, stConnectInvalHost
			}
		}
	}
	var c *controller
	if qid == 0 {
		if int(sqsize)+1 > adminDepth {
			return invalidParam(0, 44)
		}
		c = &controller{t: q.t, sub: sub, discovery: disc, hostNQN: hostNQN, subNQN: subNQN, hostID: hostID,
			localAddr: q.nc.LocalAddr(), queues: map[uint16]*queue{0: q}}
		if _, err := q.t.newController(c); err != nil {
			return 0, 0, stInternal
		}
		c.setKATO(kato)
		q.t.logf("nvmet: controller %d: %s → %s (admin queue, %s)", c.id, hostNQN, subNQN, q.nc.RemoteAddr())
	} else {
		c = q.t.controller(cntlid)
		if c == nil || c.discovery || c.hostNQN != hostNQN || c.subNQN != subNQN || c.hostID != hostID {
			return invalidParam(1, 16)
		}
		if int(sqsize)+1 > ioQueueDepth {
			return invalidParam(0, 44)
		}
		c.mu.Lock()
		if c.dead || c.cc&1 == 0 || qid > c.nq || c.queues[qid] != nil {
			c.mu.Unlock()
			return invalidParam(0, 42)
		}
		c.queues[qid] = q
		c.mu.Unlock()
	}
	q.ctrl, q.qid, q.size = c, qid, sqsize+1
	q.sqflowOff = cattr&0x04 != 0
	q.head.Store(1 % uint32(q.size))
	q.sem = make(chan struct{}, q.size)
	q.connected = true
	return uint32(c.id), 0, stSuccess
}

func (c *controller) cap() uint64 {
	mqes := uint64(ioQueueDepth - 1)
	return mqes | 1<<16 /*CQR*/ | 0x0F<<24 /*TO 7.5s*/ | 1<<37 /*CSS: NVM*/
}

func (c *controller) propGet(s sqe) (uint32, uint32, status) {
	size8 := s[40]&7 == 1
	off := s.cdw(11)
	c.mu.Lock()
	defer c.mu.Unlock()
	var v uint64
	switch off {
	case 0x00:
		v = c.cap()
	case 0x08:
		v = versionNVMe14
	case 0x14:
		v = uint64(c.cc)
	case 0x1C:
		v = uint64(c.csts)
	default:
		return 0, 0, stInvalidField
	}
	if !size8 && off == 0x00 {
		return 0, 0, stInvalidField
	}
	return uint32(v), uint32(v >> 32), stSuccess
}

func (c *controller) propSet(s sqe) status {
	off := s.cdw(11)
	val := uint32(binary.LittleEndian.Uint64(s[48:]))
	if off != 0x14 {
		return stInvalidField
	}
	c.mu.Lock()
	prev := c.cc
	c.cc = val
	en, wasEn := val&1 != 0, prev&1 != 0
	switch {
	case en && !wasEn:
		c.csts |= 1 // RDY
	case !en && wasEn:
		c.csts &^= 1
	}
	shn := (val >> 14) & 3
	c.mu.Unlock()
	if shn != 0 {
		if c.sub != nil { // shutdown: make everything durable first
			for _, ns := range c.sub.ns {
				if ns.flusher != nil && ns.writable() {
					ns.flusher.Flush()
				}
			}
		}
		c.mu.Lock()
		c.csts = c.csts&^(3<<2) | 2<<2 // SHST: shutdown complete
		c.mu.Unlock()
	}
	return stSuccess
}

// ---------------------------------------------------------------------------
// Admin commands

func (q *queue) admin(s sqe, in []byte) (dw0 uint32, st status, out []byte, noReply bool) {
	c := q.ctrl
	c.kaTouch()
	switch s.opcode() {
	case admIdentify:
		out, st = c.identify(s)
	case admGetLogPage:
		out, st = c.getLog(s)
	case admSetFeatures:
		dw0, st = c.setFeature(s)
	case admGetFeatures:
		dw0, st = c.getFeature(s)
	case admKeepAlive:
	case admAER:
		c.mu.Lock()
		if len(c.pending) > 0 {
			ev := c.pending[0]
			c.pending = c.pending[1:]
			c.mu.Unlock()
			return ev, stSuccess, nil, false
		}
		if len(c.aers) >= maxAERs {
			c.mu.Unlock()
			return 0, stAERLimit, nil, false
		}
		c.aers = append(c.aers, aerSlot{q: q, cid: s.cid()})
		c.mu.Unlock()
		return 0, 0, nil, true // completes when an event happens
	case admAbort:
		dw0 = 1 // command not aborted
	default:
		st = stInvalidOpcode
	}
	return
}

func (c *controller) identify(s sqe) ([]byte, status) {
	b := make([]byte, 4096)
	cns := uint8(s.cdw(10))
	nsid := s.nsid()
	switch cns {
	case 0x01:
		c.identifyController(b)
	case 0x00:
		if c.discovery {
			return nil, stInvalidField
		}
		if nsid == 0 || nsid == 0xFFFFFFFF {
			return nil, stInvalidNS
		}
		if ns := c.sub.ns[nsid]; ns != nil {
			identifyNamespace(b, ns)
		} // inactive NSID: all zeroes
	case 0x02:
		if c.discovery {
			return b, stSuccess
		}
		i := 0
		for _, id := range c.sub.nsids {
			if id > nsid && i < 1024 {
				binary.LittleEndian.PutUint32(b[4*i:], id)
				i++
			}
		}
	case 0x03:
		if c.discovery {
			return nil, stInvalidField
		}
		ns := c.sub.ns[nsid]
		if ns == nil {
			return nil, stInvalidNS
		}
		off := 0
		add := func(typ uint8, v []byte) {
			b[off], b[off+1] = typ, uint8(len(v))
			copy(b[off+4:], v)
			off += 4 + len(v)
		}
		add(0x01, ns.eui64[:])
		add(0x02, ns.nguid[:])
		add(0x03, ns.uuid[:])
		add(0x04, []byte{0}) // command set: NVM
	default:
		return nil, stInvalidField
	}
	return b, stSuccess
}

func (c *controller) identifyController(b []byte) {
	serial, model, nqn := "VSDISCOVERY", "vstore discovery", DiscoveryNQN
	if c.sub != nil {
		serial, model, nqn = c.sub.Serial, c.sub.Model, c.sub.NQN
	}
	putASCII(b[4:24], serial)
	putASCII(b[24:64], model)
	putASCII(b[64:72], "1.0")
	b[72] = 6                                   // RAB
	binary.LittleEndian.PutUint16(b[78:], c.id) // CNTLID
	binary.LittleEndian.PutUint32(b[80:], versionNVMe14)
	b[77] = 8 // MDTS: 2^8 * 4 KiB = 1 MiB
	if c.discovery {
		b[111] = 2 // CNTRLTYPE: discovery
	} else {
		b[76] = 0x0B                                 // CMIC: multi-port, multi-controller, ANA
		binary.LittleEndian.PutUint32(b[92:], 1<<11) // OAES: ANA change notices
		b[111] = 1                                   // CNTRLTYPE: I/O
		b[342] = 10                                  // ANATT (s)
		b[343] = 0x5F                                // ANACAP: all states reportable, ANAGRPID fixed
		binary.LittleEndian.PutUint32(b[344:], 1)    // ANAGRPMAX
		binary.LittleEndian.PutUint32(b[348:], 1)    // NANAGRPID
		if n := len(c.sub.nsids); n > 0 {
			binary.LittleEndian.PutUint32(b[516:], c.sub.nsids[n-1]) // NN
			// MNAN: Linux sizes its ANA log buffer from this; 0 would
			// truncate the NSID list and fail multipath initialisation.
			binary.LittleEndian.PutUint32(b[540:], c.sub.nsids[n-1])
		}
		binary.LittleEndian.PutUint16(b[520:], 0x0C) // ONCS: DSM, Write Zeroes
		b[525] = 0x07                                // VWC present, broadcast flush supported
	}
	b[258] = 3                                                   // ACL
	b[259] = maxAERs - 1                                         // AERL
	b[260] = 0x03                                                // FRMW: 1 slot, slot 1 read-only
	b[261] = 0x04                                                // LPA: extended data (offsets) for Get Log Page
	binary.LittleEndian.PutUint16(b[266:], 0x0157)               // WCTEMP
	binary.LittleEndian.PutUint16(b[268:], 0x0175)               // CCTEMP
	binary.LittleEndian.PutUint16(b[320:], 10)                   // KAS: 100 ms units
	b[512], b[513] = 0x66, 0x44                                  // SQES, CQES
	binary.LittleEndian.PutUint16(b[514:], ioQueueDepth)         // MAXCMD
	binary.LittleEndian.PutUint32(b[536:], 1|1<<20)              // SGLS: supported, offset addressing
	putNQN(b[768:1024], nqn)                                     // SUBNQN
	binary.LittleEndian.PutUint32(b[1792:], (64+inCapsuleIO)/16) // IOCCSZ
	binary.LittleEndian.PutUint32(b[1796:], 1)                   // IORCSZ
	b[1803] = 1                                                  // MSDBD
	binary.LittleEndian.PutUint16(b[1804:], 1)                   // OFCS: Disconnect supported
}

func identifyNamespace(b []byte, ns *namespace) {
	n := uint64(ns.Device.Size()) >> ns.shift
	binary.LittleEndian.PutUint64(b[0:], n)  // NSZE
	binary.LittleEndian.PutUint64(b[8:], n)  // NCAP
	binary.LittleEndian.PutUint64(b[16:], n) // NUSE
	b[24] = 0x01                             // NSFEAT: thin provisioned
	b[30] = 0x01                             // NMIC: may be shared
	b[33] = 0x09                             // DLFEAT: deallocated reads zero, WZ deallocates
	binary.LittleEndian.PutUint32(b[92:], 1) // ANAGRPID
	if !ns.writable() {
		b[99] = 0x01 // NSATTR: write protected
	}
	copy(b[104:120], ns.nguid[:])
	copy(b[120:128], ns.eui64[:])
	binary.LittleEndian.PutUint32(b[128:], uint32(ns.shift)<<16) // LBAF0: LBADS
}

func (c *controller) getLog(s sqe) ([]byte, status) {
	lid := uint8(s.cdw(10))
	lsp := (s.cdw(10) >> 8) & 0x7F
	rae := s.cdw(10)&(1<<15) != 0
	numd := (uint64(s.cdw(11)&0xFFFF)<<16 | uint64(s.cdw(10)>>16)) + 1
	off := uint64(s.cdw(12)) | uint64(s.cdw(13))<<32
	if off%4 != 0 || numd*4 > MaxTransfer {
		return nil, stInvalidField
	}
	var log []byte
	switch lid {
	case 0x01: // error information: no entries
		log = make([]byte, 64)
	case 0x02: // SMART / health
		log = make([]byte, 512)
		binary.LittleEndian.PutUint16(log[1:], 0x0141) // 321 K
		log[3], log[4] = 100, 10
		if c.sub != nil {
			var rb, wb, rc, wc uint64
			for _, ns := range c.sub.ns {
				rb, wb, rc, wc = rb+ns.rb.Load(), wb+ns.wb.Load(), rc+ns.reads.Load(), wc+ns.writes.Load()
			}
			binary.LittleEndian.PutUint64(log[32:], (rb+511999)/512000) // data units: 1000 x 512 B
			binary.LittleEndian.PutUint64(log[48:], (wb+511999)/512000)
			binary.LittleEndian.PutUint64(log[64:], rc)
			binary.LittleEndian.PutUint64(log[80:], wc)
		}
	case 0x03: // firmware slots
		log = make([]byte, 512)
		log[0] = 1
		putASCII(log[8:16], "1.0")
	case 0x0C: // ANA
		if c.discovery {
			return nil, stInvalidLogPage
		}
		log = c.anaLog(lsp&1 != 0)
		if !rae {
			c.mu.Lock()
			c.anaMasked = false
			c.mu.Unlock()
		}
	case 0x70: // discovery
		if !c.discovery {
			return nil, stInvalidLogPage
		}
		log = c.discoveryLog()
	default:
		return nil, stInvalidLogPage
	}
	out := make([]byte, numd*4)
	if off < uint64(len(log)) {
		copy(out, log[off:])
	}
	return out, stSuccess
}

func (c *controller) anaLog(groupsOnly bool) []byte {
	sub := c.sub
	n := len(sub.nsids)
	if groupsOnly {
		n = 0
	}
	b := make([]byte, 16+32+4*n)
	cc := sub.anaChange.Load()
	binary.LittleEndian.PutUint64(b[0:], cc)
	binary.LittleEndian.PutUint16(b[8:], 1)
	d := b[16:]
	binary.LittleEndian.PutUint32(d[0:], 1) // ANAGRPID
	binary.LittleEndian.PutUint32(d[4:], uint32(n))
	binary.LittleEndian.PutUint64(d[8:], cc)
	d[16] = uint8(sub.ana.Load())
	for i := 0; i < n; i++ {
		binary.LittleEndian.PutUint32(d[32+4*i:], sub.nsids[i])
	}
	return b
}

type discEntry struct {
	nqn, traddr, trsvcid string
	adrfam               uint8
}

func (c *controller) discoveryLog() []byte {
	ents := c.t.discoveryEntries(c.localAddr)
	b := make([]byte, 1024*(1+len(ents)))
	binary.LittleEndian.PutUint64(b[0:], c.t.genctr.Load())
	binary.LittleEndian.PutUint64(b[8:], uint64(len(ents)))
	for i, e := range ents {
		r := b[1024*(i+1):]
		r[0] = 3        // TRTYPE: TCP
		r[1] = e.adrfam // ADRFAM
		r[2] = 2        // SUBTYPE: NVM subsystem
		binary.LittleEndian.PutUint16(r[4:], c.t.PortID)
		binary.LittleEndian.PutUint16(r[6:], 0xFFFF) // dynamic controller
		binary.LittleEndian.PutUint16(r[8:], adminDepth)
		putNQN(r[32:64], e.trsvcid)
		putNQN(r[256:512], e.nqn)
		putNQN(r[512:768], e.traddr)
		// TSAS for TCP: SECTYPE 0 (none)
	}
	return b
}

func (c *controller) setFeature(s sqe) (uint32, status) {
	fid := uint8(s.cdw(10))
	v := s.cdw(11)
	switch fid {
	case 0x07: // number of queues
		if c.discovery {
			return 0, stInvalidField
		}
		n := min(uint16(v), uint16(v>>16), maxIOQueues-1)
		c.mu.Lock()
		c.nq = n + 1
		c.mu.Unlock()
		return uint32(n) | uint32(n)<<16, stSuccess
	case 0x0B: // async event configuration
		c.mu.Lock()
		c.aec = v
		c.mu.Unlock()
	case 0x0F: // keep alive timer
		c.setKATO(v)
	case 0x04, 0x06, 0x08: // temperature threshold, volatile write cache, IRQ coalescing
	default:
		return 0, stInvalidField
	}
	return 0, stSuccess
}

func (c *controller) getFeature(s sqe) (uint32, status) {
	fid := uint8(s.cdw(10))
	sel := (s.cdw(10) >> 8) & 7
	c.mu.Lock()
	defer c.mu.Unlock()
	var v uint32
	switch fid {
	case 0x01, 0x02, 0x05, 0x08:
	case 0x04:
		v = 0x0157
	case 0x06:
		v = 1 // write cache enabled
	case 0x07:
		n := uint32(maxIOQueues - 1)
		if c.nq > 0 {
			n = uint32(c.nq - 1)
		}
		v = n | n<<16
	case 0x0B:
		v = c.aec
	case 0x0F:
		v = uint32(c.kato / time.Millisecond)
	default:
		return 0, stInvalidField
	}
	if sel == 3 { // supported capabilities: not saveable, not namespace specific
		v = 0
	}
	return v, stSuccess
}
