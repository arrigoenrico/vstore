package nvmet

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"time"
)

type memDev struct {
	mu      sync.Mutex
	b       []byte
	flushes int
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
func (m *memDev) Size() int64 { return int64(len(m.b)) }
func (m *memDev) Flush() error {
	m.mu.Lock()
	m.flushes++
	m.mu.Unlock()
	return nil
}
func (m *memDev) Trim(off, n int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.b[off : off+n])
	return nil
}

type roDev struct{ m *memDev }

func (r roDev) ReadAt(p []byte, off int64) (int, error) { return r.m.ReadAt(p, off) }
func (r roDev) Size() int64                             { return r.m.Size() }

const nqnA = "nqn.2026-11.io.vstore:db"

func startTarget(t *testing.T) (*Target, *memDev, string) {
	tg := NewTarget()
	dev := &memDev{b: make([]byte, 64<<20)}
	if err := tg.AddSubsystem(Subsystem{NQN: nqnA, Namespaces: []Namespace{
		{ID: 1, Device: dev, Name: "db"},
		{ID: 2, Device: roDev{dev}, Name: "db.target"},
	}}); err != nil {
		t.Fatal(err)
	}
	tg.AddSubsystem(Subsystem{NQN: "nqn.2026-11.io.vstore:locked", AllowedHosts: []string{"nqn.host:allowed"},
		Namespaces: []Namespace{{ID: 1, Device: &memDev{b: make([]byte, 1<<20)}}}})
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	go tg.Serve(l)
	t.Cleanup(func() { tg.Close() })
	return tg, dev, l.Addr().String()
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func TestBringUpIdentifyNamespaces(t *testing.T) {
	_, _, addr := startTarget(t)
	h, err := Connect(ctx(t), addr, nqnA, HostOptions{KATO: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	c := h.Ctrl
	if c.MDTS != 8 || c.CMIC&0x0B != 0x0B || c.NN != 2 || c.VWC&1 == 0 || c.ONCS&0x0C != 0x0C || c.Version != 0x10400 {
		t.Fatalf("identify controller: %+v", c)
	}
	if len(h.ios) != 2 {
		t.Fatalf("io queues: %d", len(h.ios))
	}
	nss, err := h.Namespaces(ctx(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(nss) != 2 || nss[0].Blocks != 16384 || nss[0].BlockSize != 4096 || nss[0].WriteProtect ||
		!nss[1].WriteProtect || nss[0].ANAGroup != 1 || nss[0].CSI != 0 || !nss[0].Deallocated0s {
		t.Fatalf("namespaces: %+v", nss)
	}
	if nss[0].NGUID == nss[1].NGUID || nss[0].NGUID == [16]byte{} {
		t.Fatal("namespace identifiers must be unique and non-zero")
	}
	// identifiers are stable: a second target instance derives the same ones
	_, _, addr2 := startTarget(t)
	h2, _ := Connect(ctx(t), addr2, nqnA, HostOptions{})
	defer h2.Close()
	nss2, _ := h2.Namespaces(ctx(t))
	if nss2[0].NGUID != nss[0].NGUID || nss2[0].UUID != nss[0].UUID {
		t.Fatal("NGUID/UUID not stable across target restarts")
	}
	if st, _, err := h.ANAState(ctx(t)); err != nil || st != ANAOptimized {
		t.Fatalf("ANA state %v %v", st, err)
	}
}

func runIO(t *testing.T, o HostOptions) {
	_, dev, addr := startTarget(t)
	o.IOQueues = 4
	h, err := Connect(ctx(t), addr, nqnA, o)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	c := ctx(t)
	const bs = 4096
	model := make([]byte, len(dev.b))
	var mu sync.Mutex
	var wg sync.WaitGroup
	// 8 workers on disjoint stripes; sizes from 1 block (in-capsule) to 256 (R2T, 1 MiB)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			base := uint64(w) * 2048
			for i := 0; i < 60; i++ {
				nlb := []int{1, 2, 7, 64, 256}[rng.Intn(5)]
				slba := base + uint64(rng.Intn(2048-nlb))
				d := make([]byte, nlb*bs)
				rng.Read(d)
				if err := h.Write(c, 1, slba, d, bs, rng.Intn(4) == 0); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				copy(model[slba*bs:], d)
				mu.Unlock()
				got, err := h.Read(c, 1, slba, uint32(nlb), bs)
				if err != nil || !bytes.Equal(got, d) {
					t.Errorf("read-back mismatch at lba %d: %v", slba, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	if err := h.WriteZeroes(c, 1, 100, 50); err != nil {
		t.Fatal(err)
	}
	clear(model[100*bs : 150*bs])
	if err := h.Deallocate(c, 1, [][2]uint64{{3000, 10}, {5000, 300}}); err != nil {
		t.Fatal(err)
	}
	clear(model[3000*bs : 3010*bs])
	clear(model[5000*bs : 5300*bs])
	if err := h.Flush(c, 1); err != nil {
		t.Fatal(err)
	}
	for lba := 0; lba < 16384; lba += 256 {
		got, err := h.Read(c, 1, uint64(lba), 256, bs)
		if err != nil || !bytes.Equal(got, model[lba*bs:(lba+256)*bs]) {
			t.Fatalf("final verify at lba %d: %v", lba, err)
		}
	}
	// the read-only namespace sees the same data and rejects writes
	if got, err := h.Read(c, 2, 0, 8, bs); err != nil || !bytes.Equal(got, model[:8*bs]) {
		t.Fatalf("ns2 read: %v", err)
	}
	if err := h.Write(c, 2, 0, make([]byte, bs), bs, false); StatusOf(err) != uint16(stNSWriteProtected) {
		t.Fatalf("write to read-only ns: %v", err)
	}
	if _, err := h.Read(c, 1, 16384-1, 2, bs); StatusOf(err) != uint16(stLBAOutOfRange) {
		t.Fatalf("read past end: %v", err)
	}
	if _, err := h.Read(c, 9, 0, 1, bs); StatusOf(err) != uint16(stInvalidNS) {
		t.Fatalf("invalid namespace: %v", err)
	}
	if dev.flushes == 0 {
		t.Fatal("FUA/flush never reached the device")
	}
}

func TestIONoDigests(t *testing.T)   { runIO(t, HostOptions{}) }
func TestIOWithDigests(t *testing.T) { runIO(t, HostOptions{HeaderDigest: true, DataDigest: true}) }

func TestCorruptDataDigestFailsCommandOnly(t *testing.T) {
	_, dev, addr := startTarget(t)
	h, err := Connect(ctx(t), addr, nqnA, HostOptions{DataDigest: true, IOQueues: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	q := h.ios[0]
	// build an in-capsule write, then flip one payload byte after the digest was computed
	s := rwSQE(ioWrite, 1, 0, 1, false)
	s[1] = 1 << 6
	binary.LittleEndian.PutUint16(s[2:], 777)
	binary.LittleEndian.PutUint32(s[32:], 4096)
	s[39] = sglInCapsule
	data := bytes.Repeat([]byte{0xEE}, 4096)
	var buf bytes.Buffer
	enc := &conn{bw: bufioWriter(&buf), ddgst: true, sendAlign: 4}
	enc.writePDU(pduCapsuleCmd, 0, s, data)
	enc.bw.Flush()
	raw := buf.Bytes()
	raw[len(raw)-100] ^= 0xFF
	r := &hostReq{done: make(chan struct{})}
	q.mu.Lock()
	q.pending[777] = r
	q.mu.Unlock()
	q.c.wmu.Lock()
	q.c.nc.Write(raw)
	q.c.wmu.Unlock()
	<-r.done
	w := binary.LittleEndian.Uint16(r.cqe[14:])
	if st := (w>>9&7)<<8 | (w >> 1 & 0xFF); st != uint16(stTransientTransport) || w&(1<<15) != 0 {
		t.Fatalf("expected retryable transient transport error, got %04x", w)
	}
	if dev.b[0] == 0xEE {
		t.Fatal("corrupted data was written")
	}
	// the connection is still usable
	if err := h.Write(ctx(t), 1, 0, data, 4096, false); err != nil {
		t.Fatal(err)
	}
}

func TestConnectErrors(t *testing.T) {
	_, _, addr := startTarget(t)
	if _, err := Connect(ctx(t), addr, "nqn.2026-11.io.vstore:nope", HostOptions{}); StatusOf(err) != uint16(stConnectInvalPrm) {
		t.Fatalf("unknown subsystem: %v", err)
	}
	if _, err := Connect(ctx(t), addr, "nqn.2026-11.io.vstore:locked", HostOptions{HostNQN: "nqn.host:other"}); StatusOf(err) != uint16(stConnectInvalHost) {
		t.Fatalf("host not allowed: %v", err)
	}
	h, err := Connect(ctx(t), addr, "nqn.2026-11.io.vstore:locked", HostOptions{HostNQN: "nqn.host:allowed"})
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
}

func TestDiscovery(t *testing.T) {
	_, _, addr := startTarget(t)
	ents, err := Discover(ctx(t), addr, HostOptions{})
	if err != nil {
		t.Fatal(err)
	}
	host, port, _ := net.SplitHostPort(addr)
	if len(ents) != 2 || ents[0].SubNQN != nqnA || ents[0].TrType != 3 || ents[0].AdrFam != 1 ||
		ents[0].TrAddr != host || ents[0].TrSvcID != port || ents[0].SubType != 2 || ents[0].CNTLID != 0xFFFF {
		t.Fatalf("discovery entries: %+v", ents)
	}
}

func TestANAChangeNoticeAndPathErrors(t *testing.T) {
	tg, _, addr := startTarget(t)
	h, err := Connect(ctx(t), addr, nqnA, HostOptions{IOQueues: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	c := ctx(t)
	tg.SetANAState(nqnA, ANAInaccessible)
	select {
	case ev := <-h.Events:
		if ev != anaChangeEvent {
			t.Fatalf("event %08x", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no ANA change notice")
	}
	if st, _, _ := h.ANAState(c); st != ANAInaccessible {
		t.Fatalf("ANA log state %v", st)
	}
	_, err = h.Read(c, 1, 0, 1, 4096)
	var ne *NVMeError
	if StatusOf(err) != uint16(stANAInaccessible) || !asNVMe(err, &ne) || ne.DNR {
		t.Fatalf("expected retryable ANA inaccessible path error, got %v", err)
	}
	tg.SetANAState(nqnA, ANAOptimized) // log was read without RAE → notices unmasked
	select {
	case <-h.Events:
	case <-time.After(5 * time.Second):
		t.Fatal("no second ANA change notice")
	}
	if _, err := h.Read(c, 1, 0, 1, 4096); err != nil {
		t.Fatal(err)
	}
}

func asNVMe(err error, ne **NVMeError) bool {
	e, ok := err.(*NVMeError)
	*ne = e
	return ok
}

func TestShutdownAndKeepAliveTimeout(t *testing.T) {
	tg, dev, addr := startTarget(t)
	h, err := Connect(ctx(t), addr, nqnA, HostOptions{})
	if err != nil {
		t.Fatal(err)
	}
	before := dev.flushes
	if err := h.Shutdown(ctx(t)); err != nil {
		t.Fatal(err)
	}
	if dev.flushes == before {
		t.Fatal("shutdown did not flush")
	}

	saved := katoGrace
	katoGrace = 0
	defer func() { katoGrace = saved }()
	h, err = Connect(ctx(t), addr, nqnA, HostOptions{IOQueues: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err := h.SetFeature(ctx(t), 0x0F, 100); err != nil { // KATO 100 ms, host sends none
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	tg.mu.Lock()
	n := len(tg.ctrls)
	tg.mu.Unlock()
	if n != 0 {
		t.Fatalf("controller not torn down after keep-alive timeout (%d left)", n)
	}
	if _, err := h.Read(ctx(t), 1, 0, 1, 4096); err == nil {
		t.Fatal("IO succeeded on a torn-down controller")
	}
}

func TestMalformedPDUGetsTermReq(t *testing.T) {
	_, _, addr := startTarget(t)
	nc, _ := net.Dial("tcp", addr)
	defer nc.Close()
	nc.Write(encodeIC(pduICReq, icParams{}))
	resp := make([]byte, icLen)
	if _, err := ioReadFull(nc, resp); err != nil {
		t.Fatal(err)
	}
	bad := []byte{pduCapsuleCmd, 0, 72, 0, 4, 0, 0, 0} // PLEN < HLEN
	nc.Write(bad)
	h := make([]byte, 24)
	if _, err := ioReadFull(nc, h); err != nil || h[0] != pduC2HTermReq {
		t.Fatalf("expected C2HTermReq, got %v %v", h[:4], err)
	}
}

func bufioWriter(w *bytes.Buffer) *bufio.Writer { return bufio.NewWriter(w) }
func ioReadFull(c net.Conn, b []byte) (int, error) {
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	return io.ReadFull(c, b)
}
