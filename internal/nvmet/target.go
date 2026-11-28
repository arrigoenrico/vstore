package nvmet

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/bits"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DiscoveryNQN is the well-known NQN of the discovery subsystem.
const DiscoveryNQN = "nqn.2014-08.org.nvmexpress.discovery"

const (
	MaxTransfer   = 1 << 20 // MDTS and MAXH2CDATA
	ioQueueDepth  = 128     // MQES + 1
	adminDepth    = 32
	maxIOQueues   = 64
	inCapsuleIO   = 8192 // in-capsule data accepted on I/O queues
	inCapsuleAdm  = 8192
	maxAERs       = 4
	versionNVMe14 = 0x00010400
)

// katoGrace is added to the host's keep-alive timeout before teardown.
var katoGrace = 5 * time.Second

// Device is what a namespace needs; capabilities are optional interfaces.
type Device interface {
	ReadAt(p []byte, off int64) (int, error)
	Size() int64
}
type Writer interface {
	WriteAt(p []byte, off int64) (int, error)
}
type Flusher interface{ Flush() error }
type Trimmer interface{ Trim(off, length int64) error } // must read back as zeroes

type Namespace struct {
	ID        uint32 // NSID, 1-based
	Device    Device
	ReadOnly  bool
	BlockSize uint32 // LBA size: power of two >= 512 (default 4096)
	Name      string
}

type Subsystem struct {
	NQN          string
	Serial       string // default: derived from the NQN
	Model        string // default: "vstore"
	Namespaces   []Namespace
	AllowedHosts []string // host NQNs; empty = any host
}

// ANAState is the asymmetric-access state reported for a subsystem's
// namespaces on this target (port).
type ANAState uint8

const (
	ANAOptimized      ANAState = 0x01
	ANANonOptimized   ANAState = 0x02
	ANAInaccessible   ANAState = 0x03
	ANAPersistentLoss ANAState = 0x04
	ANAChange         ANAState = 0x0F
)

type NSStats struct {
	Reads, Writes, Flushes, Trims uint64
	ReadBytes, WriteBytes, Errors uint64
}

type namespace struct {
	Namespace
	shift   uint
	nlbas   uint64
	nguid   [16]byte
	uuid    [16]byte
	eui64   [8]byte
	writer  Writer
	flusher Flusher
	trimmer Trimmer

	reads, writes, flushes, trims, rb, wb, errs atomic.Uint64
}

func (ns *namespace) writable() bool { return ns.writer != nil && !ns.ReadOnly }

type subsystem struct {
	Subsystem
	ns        map[uint32]*namespace
	nsids     []uint32
	ana       atomic.Uint32
	anaChange atomic.Uint64
}

// Target is an NVMe/TCP target serving any number of subsystems.
type Target struct {
	Logf   func(format string, args ...any)
	PortID uint16

	mu        sync.Mutex
	subsys    map[string]*subsystem
	ctrls     map[uint16]*controller
	nextCntl  uint16
	listeners map[net.Listener]string
	conns     map[net.Conn]struct{}
	closed    bool
	wg        sync.WaitGroup
	genctr    atomic.Uint64
}

func NewTarget() *Target {
	return &Target{subsys: map[string]*subsystem{}, ctrls: map[uint16]*controller{}, nextCntl: 1,
		listeners: map[net.Listener]string{}, conns: map[net.Conn]struct{}{}, PortID: 1}
}

func (t *Target) logf(format string, args ...any) {
	if t.Logf != nil {
		t.Logf(format, args...)
	}
}

func derive(parts ...string) [32]byte { return sha256.Sum256([]byte(strings.Join(parts, "\x00"))) }

// AddSubsystem publishes a subsystem and its namespaces.
func (t *Target) AddSubsystem(s Subsystem) error {
	if s.NQN == "" || len(s.NQN) > 223 || s.NQN == DiscoveryNQN {
		return fmt.Errorf("nvmet: invalid subsystem NQN %q", s.NQN)
	}
	if s.Model == "" {
		s.Model = "vstore"
	}
	if s.Serial == "" {
		h := derive("serial", s.NQN)
		s.Serial = fmt.Sprintf("VS%X", h[:9])
	}
	sub := &subsystem{Subsystem: s, ns: map[uint32]*namespace{}}
	sub.ana.Store(uint32(ANAOptimized))
	for _, n := range s.Namespaces {
		if n.ID == 0 || n.ID == 0xFFFFFFFF || sub.ns[n.ID] != nil || n.Device == nil {
			return fmt.Errorf("nvmet: bad namespace %d in %s", n.ID, s.NQN)
		}
		if n.BlockSize == 0 {
			n.BlockSize = 4096
		}
		if n.BlockSize < 512 || n.BlockSize&(n.BlockSize-1) != 0 {
			return fmt.Errorf("nvmet: namespace %d: block size %d", n.ID, n.BlockSize)
		}
		ns := &namespace{Namespace: n, shift: uint(bits.TrailingZeros32(n.BlockSize))}
		ns.nlbas = uint64(n.Device.Size()) >> ns.shift
		h := derive("ns", s.NQN, fmt.Sprint(n.ID))
		copy(ns.nguid[:], h[:16])
		copy(ns.uuid[:], h[16:32])
		ns.uuid[6] = ns.uuid[6]&0x0F | 0x80 // UUID version 8 (custom)
		ns.uuid[8] = ns.uuid[8]&0x3F | 0x80 // RFC 4122 variant
		copy(ns.eui64[:], h[8:16])
		ns.writer, _ = n.Device.(Writer)
		ns.flusher, _ = n.Device.(Flusher)
		ns.trimmer, _ = n.Device.(Trimmer)
		sub.ns[n.ID] = ns
		sub.nsids = append(sub.nsids, n.ID)
	}
	sort.Slice(sub.nsids, func(i, j int) bool { return sub.nsids[i] < sub.nsids[j] })
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.subsys[s.NQN]; ok {
		return fmt.Errorf("nvmet: subsystem %s exists", s.NQN)
	}
	t.subsys[s.NQN] = sub
	t.genctr.Add(1)
	return nil
}

// SetANAState changes the ANA state of every namespace of a subsystem on
// this target and sends an ANA change notice to connected hosts. Used to
// steer host multipath (e.g. "inaccessible" before a planned failover).
func (t *Target) SetANAState(nqn string, st ANAState) error {
	t.mu.Lock()
	sub := t.subsys[nqn]
	var ctrls []*controller
	for _, c := range t.ctrls {
		if c.sub == sub {
			ctrls = append(ctrls, c)
		}
	}
	t.mu.Unlock()
	if sub == nil {
		return fmt.Errorf("nvmet: no subsystem %s", nqn)
	}
	sub.ana.Store(uint32(st))
	sub.anaChange.Add(1)
	for _, c := range ctrls {
		c.notifyANA()
	}
	return nil
}

func (t *Target) Stats() map[string]map[uint32]NSStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[string]map[uint32]NSStats{}
	for nqn, s := range t.subsys {
		m := map[uint32]NSStats{}
		for id, ns := range s.ns {
			m[id] = NSStats{Reads: ns.reads.Load(), Writes: ns.writes.Load(), Flushes: ns.flushes.Load(),
				Trims: ns.trims.Load(), ReadBytes: ns.rb.Load(), WriteBytes: ns.wb.Load(), Errors: ns.errs.Load()}
		}
		out[nqn] = m
	}
	return out
}

func (t *Target) lookupSubsys(nqn string) *subsystem {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.subsys[nqn]
}

func (t *Target) newController(c *controller) (uint16, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := 0; i < 0xFFEF; i++ {
		id := t.nextCntl
		t.nextCntl++
		if t.nextCntl > 0xFFEF {
			t.nextCntl = 1
		}
		if _, used := t.ctrls[id]; !used {
			c.id = id
			t.ctrls[id] = c
			return id, nil
		}
	}
	return 0, errors.New("nvmet: out of controller IDs")
}

func (t *Target) controller(id uint16) *controller {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ctrls[id]
}

func (t *Target) dropController(c *controller) {
	t.mu.Lock()
	if t.ctrls[c.id] == c {
		delete(t.ctrls, c.id)
	}
	t.mu.Unlock()
}

// discoveryEntries lists every subsystem reachable on the address the host
// used for discovery.
func (t *Target) discoveryEntries(local net.Addr) []discEntry {
	host, port, _ := net.SplitHostPort(local.String())
	fam := uint8(1)
	if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
		fam = 2
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []discEntry
	for nqn := range t.subsys {
		out = append(out, discEntry{nqn: nqn, traddr: host, trsvcid: port, adrfam: fam})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].nqn < out[j].nqn })
	return out
}

// Serve accepts NVMe/TCP connections (conventionally port 4420).
func (t *Target) Serve(l net.Listener) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return net.ErrClosed
	}
	t.listeners[l] = l.Addr().String()
	t.mu.Unlock()
	for {
		nc, err := l.Accept()
		if err != nil {
			t.mu.Lock()
			closed := t.closed
			delete(t.listeners, l)
			t.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if tc, ok := nc.(*net.TCPConn); ok {
			tc.SetNoDelay(true)
		}
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			nc.Close()
			return nil
		}
		t.conns[nc] = struct{}{}
		t.wg.Add(1)
		t.mu.Unlock()
		go func() {
			defer t.wg.Done()
			defer func() {
				t.mu.Lock()
				delete(t.conns, nc)
				t.mu.Unlock()
				nc.Close()
			}()
			newQueue(t, nc).run()
		}()
	}
}

// Close stops listeners, drops all connections and waits for in-flight IO.
func (t *Target) Close() error {
	t.mu.Lock()
	t.closed = true
	for l := range t.listeners {
		l.Close()
	}
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return nil
}
