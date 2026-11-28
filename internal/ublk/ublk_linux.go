//go:build linux

package ublk

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"vstore/internal/uring"
)

const ctrlPath = "/dev/ublk-control"

// ---------------------------------------------------------------------------
// control device

type ctrl struct {
	mu      sync.Mutex
	f       *os.File
	r       *uring.Ring
	encoded bool
}

func openCtrl() (*ctrl, error) {
	f, err := os.OpenFile(ctrlPath, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("ublk: open %s (load the module: modprobe ublk_drv): %w", ctrlPath, err)
	}
	r, err := uring.New(4, uring.SetupSQE128) // control commands need 32 bytes of payload
	if err != nil {
		f.Close()
		return nil, err
	}
	c := &ctrl{f: f, r: r, encoded: true}
	if _, err := c.features(); err != nil {
		c.encoded = false // pre-6.5 kernel: legacy opcodes, no feature query
	}
	return c, nil
}

func (c *ctrl) cmd(nr uint32, devID uint32, qid uint16, buf []byte, data0 uint64) (int32, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var addr uint64
	if len(buf) > 0 {
		addr = uint64(uintptr(unsafe.Pointer(&buf[0])))
	}
	s, err := c.r.SQE()
	if err != nil {
		return 0, err
	}
	uring.PrepUringCmd(s, int(c.f.Fd()), ctrlOp(nr, c.encoded), uint64(nr),
		encodeCtrlCmd(devID, qid, uint16(len(buf)), addr, data0))
	if err := c.r.Submit(1); err != nil {
		return 0, err
	}
	var res int32
	c.r.Reap(func(e uring.CQE) { res = e.Res })
	runtime.KeepAlive(buf)
	if res < 0 {
		return res, syscall.Errno(-res)
	}
	return res, nil
}

func (c *ctrl) features() (uint64, error) {
	b := make([]byte, 8)
	c.encoded = true
	if _, err := c.cmd(cmdGetFeatures, 0, 0, b, 0); err != nil {
		return 0, err
	}
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56, nil
}

func (c *ctrl) close() {
	c.r.Close()
	c.f.Close()
}

// ---------------------------------------------------------------------------
// device

type Options struct {
	Queues    int    // hardware queues (default min(4, NumCPU))
	Depth     int    // requests per queue (default 64)
	MaxIO     int    // max request size in bytes (default 512 KiB)
	BlockSize uint32 // logical block size (default 4096)
	ReadOnly  bool
	DevID     int // requested device number; -1 = any
	Logf      func(format string, args ...any)
}

// Disk is a served ublk device (/dev/ublkbN).
type Disk struct {
	ID        uint32
	BlockPath string
	c         *ctrl
	char      *os.File
	maps      [][]byte
	wg        sync.WaitGroup
	errs      chan error
	st        counters
	stopOnce  sync.Once
}

func (d *Disk) Stats() Stats { return d.st.snapshot() }

type realRing struct {
	r   *uring.Ring
	fd  int
	qid uint16
}

func (rr *realRing) queueCmd(op uint32, tag uint16, result int32, addr uint64) error {
	s, err := rr.r.SQE()
	if err != nil {
		return err
	}
	uring.PrepUringCmd(s, rr.fd, op, uint64(tag), encodeIOCmd(rr.qid, tag, result, addr))
	return nil
}

func (rr *realRing) submitAndWait(wait uint32) error { return rr.r.Submit(wait) }

func (rr *realRing) reap(fn func(uint16, int32)) int {
	return rr.r.Reap(func(e uring.CQE) { fn(uint16(e.UserData), e.Res) })
}

func roundUp(n, a int) int { return (n + a - 1) / a * a }

// Serve creates a ublk device backed by dev and starts serving it. It needs
// root and the ublk_drv module.
func Serve(dev Device, o Options) (*Disk, error) {
	if o.Queues <= 0 {
		o.Queues = min(4, runtime.NumCPU())
	}
	if o.Depth <= 0 {
		o.Depth = 64
	}
	if o.MaxIO <= 0 {
		o.MaxIO = 512 << 10
	}
	if o.BlockSize == 0 {
		o.BlockSize = 4096
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	if o.BlockSize < 512 || o.BlockSize > 4096 || o.BlockSize&(o.BlockSize-1) != 0 {
		return nil, fmt.Errorf("ublk: logical block size %d must be 512..4096", o.BlockSize)
	}
	c, err := openCtrl()
	if err != nil {
		return nil, err
	}
	d := &Disk{c: c, errs: make(chan error, o.Queues)}
	h := newHandler(dev, o.ReadOnly, &d.st, o.Logf)

	devID := uint32(0xFFFFFFFF)
	if o.DevID >= 0 {
		devID = uint32(o.DevID)
	}
	info := devInfo{nrQueues: uint16(o.Queues), depth: uint16(o.Depth), maxIOBytes: uint32(o.MaxIO), devID: devID}
	if c.encoded {
		info.flags = flagCmdIoctlEncode
	}
	ib := info.encode()
	if _, err := c.cmd(cmdAddDev, devID, 0xFFFF, ib, 0); err != nil {
		c.close()
		return nil, fmt.Errorf("ublk: ADD_DEV: %w", err)
	}
	got := decodeDevInfo(ib)
	d.ID = got.devID
	d.BlockPath = fmt.Sprintf("/dev/ublkb%d", d.ID)
	fail := func(err error) (*Disk, error) {
		d.teardown()
		return nil, err
	}

	shift := uint8(bits.TrailingZeros32(o.BlockSize))
	p := params{logicalShift: shift, physShift: shift, ioMinShift: shift, ioOptShift: shift,
		maxSectors: uint32(o.MaxIO >> 9), devSectors: uint64(dev.Size()) / uint64(o.BlockSize) * uint64(o.BlockSize) >> 9}
	if h.readOnly {
		p.attrs |= attrReadOnly
	} else {
		if h.flusher != nil {
			p.attrs |= attrVolatileCache | attrFUA
		}
		if h.trimmer != nil {
			p.discard, p.discardGranularity, p.maxDiscardSectors = true, o.BlockSize, 0xFFFFFFFF>>9
		}
	}
	if _, err := c.cmd(cmdSetParams, d.ID, 0, p.encode(), 0); err != nil {
		return fail(fmt.Errorf("ublk: SET_PARAMS: %w", err))
	}

	charPath := fmt.Sprintf("/dev/ublkc%d", d.ID)
	for i := 0; ; i++ { // devtmpfs/udev creates the node asynchronously
		if d.char, err = os.OpenFile(charPath, os.O_RDWR, 0); err == nil {
			break
		}
		if i == 100 {
			return fail(fmt.Errorf("ublk: open %s: %w", charPath, err))
		}
		time.Sleep(20 * time.Millisecond)
	}

	page := os.Getpagesize()
	stride := roundUp(maxDepth*ioDescLen, page)
	started := make(chan error, o.Queues)
	for q := 0; q < o.Queues; q++ {
		descs, err := syscall.Mmap(int(d.char.Fd()), int64(q*stride), roundUp(o.Depth*ioDescLen, page),
			syscall.PROT_READ, syscall.MAP_SHARED|syscall.MAP_POPULATE)
		if err != nil {
			return fail(fmt.Errorf("ublk: mmap queue %d descriptors: %w", q, err))
		}
		bufs, err := syscall.Mmap(-1, 0, o.Depth*o.MaxIO, syscall.PROT_READ|syscall.PROT_WRITE,
			syscall.MAP_PRIVATE|syscall.MAP_ANON) // lazily backed
		if err != nil {
			syscall.Munmap(descs)
			return fail(err)
		}
		d.maps = append(d.maps, descs, bufs)
		ql := &queueLoop{qid: uint16(q), depth: o.Depth, descs: descs, encoded: c.encoded, h: h}
		for t := 0; t < o.Depth; t++ {
			b := bufs[t*o.MaxIO : (t+1)*o.MaxIO]
			ql.bufs = append(ql.bufs, b)
			ql.addrs = append(ql.addrs, uint64(uintptr(unsafe.Pointer(&b[0]))))
		}
		d.wg.Add(1)
		go func() {
			defer d.wg.Done()
			// ublk binds a queue to the task that issues its commands
			runtime.LockOSThread() // never unlocked: the thread exits with us
			r, err := uring.New(uint32(o.Depth), 0)
			if err != nil {
				started <- err
				return
			}
			defer r.Close()
			ql.ring = &realRing{r: r, fd: int(d.char.Fd()), qid: ql.qid}
			once := false
			err = ql.run(func() { once = true; started <- nil })
			if !once {
				started <- err
			}
			if err != nil {
				o.Logf("ublk %d: queue %d: %v", d.ID, ql.qid, err)
				d.errs <- err
			}
		}()
	}
	for q := 0; q < o.Queues; q++ {
		if err := <-started; err != nil {
			return fail(err)
		}
	}
	// START_DEV returns once every tag of every queue has been fetched.
	if _, err := c.cmd(cmdStartDev, d.ID, 0, nil, uint64(os.Getpid())); err != nil {
		return fail(fmt.Errorf("ublk: START_DEV: %w", err))
	}
	o.Logf("ublk: %s serving (%d queues x %d, %d B blocks, %s)", d.BlockPath, o.Queues, o.Depth, o.BlockSize,
		map[bool]string{true: "read-only", false: "read-write"}[h.readOnly])
	return d, nil
}

// Close stops the device (outstanding requests complete first), waits for
// the queue threads and deletes it.
func (d *Disk) Close() error {
	var err error
	d.stopOnce.Do(func() { err = d.teardown() })
	return err
}

func (d *Disk) teardown() error {
	_, err := d.c.cmd(cmdStopDev, d.ID, 0, nil, 0)
	done := make(chan struct{})
	go func() { d.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		err = errors.Join(err, errors.New("ublk: queues did not stop"))
	}
	if d.char != nil {
		d.char.Close()
	}
	if _, e := d.c.cmd(cmdDelDev, d.ID, 0, nil, 0); e != nil {
		err = errors.Join(err, e)
	}
	for _, m := range d.maps {
		syscall.Munmap(m)
	}
	d.c.close()
	return err
}

// Supported reports whether this machine can serve ublk devices.
func Supported() error {
	f, err := os.OpenFile(ctrlPath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("ublk unavailable: %w (needs root and `modprobe ublk_drv`)", err)
	}
	return f.Close()
}
