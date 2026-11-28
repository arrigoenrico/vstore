package ublk

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func TestUAPIEncodings(t *testing.T) {
	// values of the UBLK_U_* macros from include/uapi/linux/ublk_cmd.h
	for _, c := range []struct {
		got, want uint32
		name      string
	}{
		{ctrlOp(cmdAddDev, true), 0xC0207504, "UBLK_U_CMD_ADD_DEV"},
		{ctrlOp(cmdDelDev, true), 0xC0207505, "UBLK_U_CMD_DEL_DEV"},
		{ctrlOp(cmdStartDev, true), 0xC0207506, "UBLK_U_CMD_START_DEV"},
		{ctrlOp(cmdStopDev, true), 0xC0207507, "UBLK_U_CMD_STOP_DEV"},
		{ctrlOp(cmdSetParams, true), 0xC0207508, "UBLK_U_CMD_SET_PARAMS"},
		{ctrlOp(cmdGetParams, true), 0x80207509, "UBLK_U_CMD_GET_PARAMS"},
		{ctrlOp(cmdGetDevInfo, true), 0x80207502, "UBLK_U_CMD_GET_DEV_INFO"},
		{ctrlOp(cmdGetFeatures, true), 0x80207513, "UBLK_U_CMD_GET_FEATURES"},
		{ioOp(ioFetchReq, true), 0xC0107520, "UBLK_U_IO_FETCH_REQ"},
		{ioOp(ioCommitAndFetchReq, true), 0xC0107521, "UBLK_U_IO_COMMIT_AND_FETCH_REQ"},
		{ctrlOp(cmdAddDev, false), 0x04, "legacy UBLK_CMD_ADD_DEV"},
	} {
		if c.got != c.want {
			t.Errorf("%s = %#x, want %#x", c.name, c.got, c.want)
		}
	}
	cc := encodeCtrlCmd(0xFFFFFFFF, 0xFFFF, 64, 0x1122334455667788, 4242)
	if len(cc) != 32 || binary.LittleEndian.Uint32(cc) != 0xFFFFFFFF || binary.LittleEndian.Uint16(cc[6:]) != 64 ||
		binary.LittleEndian.Uint64(cc[8:]) != 0x1122334455667788 || binary.LittleEndian.Uint64(cc[16:]) != 4242 {
		t.Fatalf("ctrl cmd layout %x", cc)
	}
	di := devInfo{nrQueues: 4, depth: 64, maxIOBytes: 512 << 10, devID: 7, flags: flagCmdIoctlEncode}
	if got := decodeDevInfo(di.encode()); got != di || len(di.encode()) != 64 {
		t.Fatalf("dev info round trip %+v", got)
	}
	p := params{logicalShift: 12, physShift: 12, maxSectors: 1024, devSectors: 2048, discard: true,
		discardGranularity: 4096, maxDiscardSectors: 1 << 20}.encode()
	if binary.LittleEndian.Uint32(p[4:]) != paramBasic|paramDiscard || p[12] != 12 ||
		binary.LittleEndian.Uint64(p[24:]) != 2048 || binary.LittleEndian.Uint16(p[56:]) != 1 {
		t.Fatalf("params layout %x", p[:60])
	}
	io := encodeIOCmd(2, 9, -5, 0xABCDEF)
	if binary.LittleEndian.Uint16(io) != 2 || binary.LittleEndian.Uint16(io[2:]) != 9 ||
		int32(binary.LittleEndian.Uint32(io[4:])) != -5 || binary.LittleEndian.Uint64(io[8:]) != 0xABCDEF {
		t.Fatalf("io cmd layout %x", io)
	}
}

// ---- simulated ublk kernel ---------------------------------------------------

type memDev struct {
	mu      sync.Mutex
	b       []byte
	flushes int
	trims   int
}

func (m *memDev) ReadAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copy(p, m.b[off:]), nil
}
func (m *memDev) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copy(m.b[off:], p), nil
}
func (m *memDev) Size() int64  { return int64(len(m.b)) }
func (m *memDev) Flush() error { m.flushes++; return nil }
func (m *memDev) Trim(off, n int64) error {
	m.trims++
	clear(m.b[off : off+n])
	return nil
}

type roDev struct{ m *memDev }

func (r roDev) ReadAt(p []byte, off int64) (int, error) { return r.m.ReadAt(p, off) }
func (r roDev) Size() int64                             { return r.m.Size() }

type simReq struct {
	op, flags uint32
	sector    uint64
	sectors   uint32
	data      []byte // for writes
	wantRes   int32
	check     func(buf []byte) error // for reads
}

// simKernel behaves like the ublk driver from the daemon's point of view:
// it accepts FETCH for idle tags, hands out requests by filling the
// descriptor + buffer and completing the tag's command, checks the
// COMMIT_AND_FETCH result, and finally aborts all tags.
type simKernel struct {
	t        *testing.T
	q        *queueLoop
	descs    []byte
	fetched  map[uint16]bool
	inflight map[uint16]simReq
	queue    []simReq
	cqes     [][2]int64
	stopping bool
	done     int
	fetches  int
}

func (k *simKernel) queueCmd(op uint32, tag uint16, result int32, addr uint64) error {
	if addr != k.q.addrs[tag] {
		k.t.Errorf("tag %d: wrong buffer address", tag)
	}
	switch op {
	case ioOp(ioFetchReq, true):
		if k.fetched[tag] || k.inflight[tag].sectors != 0 || k.fetches >= len(k.q.addrs) {
			k.t.Errorf("unexpected FETCH for tag %d", tag)
		}
		k.fetches++
	case ioOp(ioCommitAndFetchReq, true):
		r, ok := k.inflight[tag]
		if !ok {
			k.t.Errorf("COMMIT for tag %d with no request", tag)
			return nil
		}
		delete(k.inflight, tag)
		if result != r.wantRes {
			k.t.Errorf("tag %d op %d: result %d, want %d", tag, r.op, result, r.wantRes)
		}
		if r.check != nil {
			if err := r.check(k.q.bufs[tag][:int(r.sectors)<<9]); err != nil {
				k.t.Error(err)
			}
		}
		k.done++
	default:
		k.t.Errorf("unknown op %#x", op)
	}
	k.fetched[tag] = true
	return nil
}

func (k *simKernel) submitAndWait(wait uint32) error {
	if wait == 0 {
		return nil
	}
	// dispatch as many queued requests as there are idle tags
	for tag := uint16(0); int(tag) < len(k.q.addrs) && len(k.queue) > 0; tag++ {
		if !k.fetched[tag] {
			continue
		}
		r := k.queue[0]
		k.queue = k.queue[1:]
		d := k.descs[int(tag)*ioDescLen:]
		binary.LittleEndian.PutUint32(d[0:], r.op|r.flags)
		binary.LittleEndian.PutUint32(d[4:], r.sectors)
		binary.LittleEndian.PutUint64(d[8:], r.sector)
		if r.op == opWrite {
			copy(k.q.bufs[tag], r.data)
		}
		k.fetched[tag] = false
		k.inflight[tag] = r
		k.cqes = append(k.cqes, [2]int64{int64(tag), ioResOK})
	}
	if len(k.cqes) == 0 && len(k.queue) == 0 && len(k.inflight) == 0 { // device stop
		for tag := range k.fetched {
			if k.fetched[tag] {
				k.cqes = append(k.cqes, [2]int64{int64(tag), ioResAbort})
				k.fetched[tag] = false
			}
		}
	}
	return nil
}

func (k *simKernel) reap(fn func(uint16, int32)) int {
	c := k.cqes
	k.cqes = nil
	for _, e := range c {
		fn(uint16(e[0]), int32(e[1]))
	}
	return len(c)
}

func runSim(t *testing.T, dev Device, readOnly bool, reqs []simReq) *counters {
	const depth, maxIO = 8, 64 << 10
	st := &counters{}
	q := &queueLoop{qid: 1, depth: depth, descs: make([]byte, depth*ioDescLen), encoded: true,
		h: newHandler(dev, readOnly, st, t.Logf)}
	for i := 0; i < depth; i++ {
		q.bufs = append(q.bufs, make([]byte, maxIO))
		q.addrs = append(q.addrs, uint64(0x7f0000000000+i*maxIO))
	}
	k := &simKernel{t: t, q: q, descs: q.descs, fetched: map[uint16]bool{}, inflight: map[uint16]simReq{}, queue: reqs}
	q.ring = k
	started := false
	if err := q.run(func() { started = true }); err != nil {
		t.Fatal(err)
	}
	if !started || k.fetches != depth || k.done != len(reqs) {
		t.Fatalf("started=%v fetches=%d done=%d/%d", started, k.fetches, k.done, len(reqs))
	}
	return st
}

func TestQueueLoopServesRequests(t *testing.T) {
	dev := &memDev{b: make([]byte, 8<<20)}
	model := make([]byte, len(dev.b))
	rng := rand.New(rand.NewSource(1))
	var reqs []simReq
	for i := 0; i < 300; i++ {
		sectors := uint32(8 * (1 + rng.Intn(16))) // 4 KiB .. 64 KiB
		sector := uint64(rng.Intn(len(dev.b)/512 - int(sectors)))
		off, n := int(sector*512), int(sectors*512)
		switch rng.Intn(5) {
		case 0, 1:
			d := make([]byte, n)
			rng.Read(d)
			copy(model[off:], d)
			var fl uint32
			if rng.Intn(4) == 0 {
				fl = ioFlagFUA
			}
			reqs = append(reqs, simReq{op: opWrite, flags: fl, sector: sector, sectors: sectors, data: d, wantRes: int32(n)})
		case 2:
			want := append([]byte(nil), model[off:off+n]...)
			reqs = append(reqs, simReq{op: opRead, sector: sector, sectors: sectors, wantRes: int32(n),
				check: func(b []byte) error {
					if !bytes.Equal(b, want) {
						return fmt.Errorf("read at sector %d returned wrong data", sector)
					}
					return nil
				}})
		case 3:
			clear(model[off : off+n])
			reqs = append(reqs, simReq{op: []uint32{opDiscard, opWriteZeroes}[rng.Intn(2)], sector: sector, sectors: sectors})
		case 4:
			reqs = append(reqs, simReq{op: opFlush})
		}
	}
	reqs = append(reqs,
		simReq{op: opRead, sector: uint64(len(dev.b)/512 - 4), sectors: 8, wantRes: -errInval}, // past the end
		simReq{op: 99, wantRes: -errOpNotSupp},
	)
	st := runSim(t, dev, false, reqs)
	if !bytes.Equal(dev.b, model) {
		t.Fatal("device contents differ from model")
	}
	if s := st.snapshot(); s.Writes == 0 || s.Reads == 0 || s.Discards == 0 || s.Flushes == 0 || s.Errors != 2 || dev.flushes == 0 {
		t.Fatalf("stats %+v flushes=%d", s, dev.flushes)
	}
}

func TestQueueLoopReadOnly(t *testing.T) {
	dev := &memDev{b: bytes.Repeat([]byte{7}, 1<<20)}
	runSim(t, roDev{dev}, false, []simReq{
		{op: opWrite, sector: 0, sectors: 8, data: make([]byte, 4096), wantRes: -errROFS},
		{op: opDiscard, sector: 0, sectors: 8, wantRes: -errROFS},
		{op: opRead, sector: 0, sectors: 8, wantRes: 4096, check: func(b []byte) error {
			if !bytes.Equal(b, bytes.Repeat([]byte{7}, 4096)) {
				return fmt.Errorf("bad read")
			}
			return nil
		}},
	})
	if dev.b[0] != 7 {
		t.Fatal("read-only device was modified")
	}
}
