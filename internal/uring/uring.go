//go:build linux

// Package uring is a minimal, dependency-free io_uring binding: ring setup
// (including 128-byte SQEs, needed for ublk control commands), SQE
// submission and CQE reaping over the shared-memory rings.
//
// A Ring is not safe for concurrent use. ublk additionally requires that a
// queue's ring is always entered from the same OS thread (see LockOSThread).
package uring

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"unsafe"
)

const (
	sysSetup = 425
	sysEnter = 426

	SetupSQE128 = 1 << 10

	enterGetEvents = 1
	featSingleMmap = 1

	offSQRing = 0
	offCQRing = 0x8000000
	offSQEs   = 0x10000000

	OpNop      = 0
	OpRead     = 22
	OpWrite    = 23
	OpUringCmd = 46
)

var ErrRingFull = errors.New("uring: submission queue full")

type CQE struct {
	UserData uint64
	Res      int32
	Flags    uint32
}

type Ring struct {
	fd      int
	sqeSize int
	entries uint32

	sqRing, cqRing, sqes []byte

	sqHead, sqTail, sqMask *uint32
	sqArray                []uint32
	cqHead, cqTail, cqMask *uint32
	cqesOff                uint32

	tail    uint32 // local SQ tail (published on Submit)
	pending uint32
	single  bool // SQ and CQ rings share one mapping
}

func u32at(b []byte, off uint32) *uint32 { return (*uint32)(unsafe.Pointer(&b[off])) }

// New creates a ring with at least entries submission slots.
func New(entries uint32, flags uint32) (*Ring, error) {
	var p [120]byte
	binary.LittleEndian.PutUint32(p[8:], flags)
	fd, _, errno := syscall.Syscall(sysSetup, uintptr(entries), uintptr(unsafe.Pointer(&p[0])), 0)
	if errno != 0 {
		return nil, fmt.Errorf("io_uring_setup: %w", errno)
	}
	le := binary.LittleEndian
	r := &Ring{fd: int(fd), sqeSize: 64}
	if flags&SetupSQE128 != 0 {
		r.sqeSize = 128
	}
	sqEntries, cqEntries, features := le.Uint32(p[0:]), le.Uint32(p[4:]), le.Uint32(p[20:])
	sq := p[40:80]
	cq := p[80:120]
	sqSize := int(le.Uint32(sq[24:])) + int(sqEntries)*4 // array offset + array
	cqSize := int(le.Uint32(cq[20:])) + int(cqEntries)*16
	fail := func(err error) (*Ring, error) { r.Close(); return nil, err }
	var err error
	if features&featSingleMmap != 0 {
		sz := max(sqSize, cqSize)
		if r.sqRing, err = syscall.Mmap(r.fd, offSQRing, sz, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED|syscall.MAP_POPULATE); err != nil {
			return fail(fmt.Errorf("mmap rings: %w", err))
		}
		r.cqRing, r.single = r.sqRing, true
	} else {
		if r.sqRing, err = syscall.Mmap(r.fd, offSQRing, sqSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED|syscall.MAP_POPULATE); err != nil {
			return fail(fmt.Errorf("mmap sq ring: %w", err))
		}
		if r.cqRing, err = syscall.Mmap(r.fd, offCQRing, cqSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED|syscall.MAP_POPULATE); err != nil {
			return fail(fmt.Errorf("mmap cq ring: %w", err))
		}
	}
	if r.sqes, err = syscall.Mmap(r.fd, offSQEs, int(sqEntries)*r.sqeSize, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED|syscall.MAP_POPULATE); err != nil {
		return fail(fmt.Errorf("mmap sqes: %w", err))
	}
	r.entries = sqEntries
	r.sqHead, r.sqTail = u32at(r.sqRing, le.Uint32(sq[0:])), u32at(r.sqRing, le.Uint32(sq[4:]))
	r.sqMask = u32at(r.sqRing, le.Uint32(sq[8:]))
	r.sqArray = unsafe.Slice(u32at(r.sqRing, le.Uint32(sq[24:])), sqEntries)
	r.cqHead, r.cqTail = u32at(r.cqRing, le.Uint32(cq[0:])), u32at(r.cqRing, le.Uint32(cq[4:]))
	r.cqMask = u32at(r.cqRing, le.Uint32(cq[8:]))
	r.cqesOff = le.Uint32(cq[20:])
	r.tail = atomic.LoadUint32(r.sqTail)
	return r, nil
}

func (r *Ring) Fd() int { return r.fd }

// SQE returns the next zeroed submission entry (64 or 128 bytes).
func (r *Ring) SQE() ([]byte, error) {
	head := atomic.LoadUint32(r.sqHead)
	if r.tail-head >= r.entries {
		return nil, ErrRingFull
	}
	idx := r.tail & *r.sqMask
	s := r.sqes[int(idx)*r.sqeSize : int(idx+1)*r.sqeSize]
	clear(s)
	r.sqArray[idx] = idx
	r.tail++
	r.pending++
	return s, nil
}

// Submit publishes queued SQEs and, if wait > 0, blocks until at least
// that many completions are available.
func (r *Ring) Submit(wait uint32) error {
	atomic.StoreUint32(r.sqTail, r.tail)
	toSubmit := r.pending
	var flags uintptr
	if wait > 0 {
		flags = enterGetEvents
	}
	for {
		n, _, errno := syscall.Syscall6(sysEnter, uintptr(r.fd), uintptr(toSubmit), uintptr(wait), flags, 0, 0)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return fmt.Errorf("io_uring_enter: %w", errno)
		}
		r.pending -= uint32(n)
		return nil
	}
}

// Reap calls fn for every available completion and consumes them.
func (r *Ring) Reap(fn func(CQE)) int {
	head := atomic.LoadUint32(r.cqHead)
	tail := atomic.LoadUint32(r.cqTail)
	n := 0
	for ; head != tail; head++ {
		off := r.cqesOff + (head&*r.cqMask)*16
		c := r.cqRing[off : off+16]
		fn(CQE{UserData: binary.LittleEndian.Uint64(c), Res: int32(binary.LittleEndian.Uint32(c[8:])),
			Flags: binary.LittleEndian.Uint32(c[12:])})
		n++
	}
	atomic.StoreUint32(r.cqHead, head)
	return n
}

func (r *Ring) Close() error {
	if r.sqes != nil {
		syscall.Munmap(r.sqes)
	}
	if r.cqRing != nil && !r.single {
		syscall.Munmap(r.cqRing)
	}
	if r.sqRing != nil {
		syscall.Munmap(r.sqRing)
	}
	r.sqes, r.cqRing, r.sqRing = nil, nil, nil
	if r.fd > 0 {
		syscall.Close(r.fd)
		r.fd = -1
	}
	return nil
}

// PrepUringCmd fills an IORING_OP_URING_CMD entry; payload goes into the
// command area at byte 48 (16 bytes, or 80 with SQE128).
func PrepUringCmd(s []byte, fd int, cmdOp uint32, userData uint64, payload []byte) {
	s[0] = OpUringCmd
	binary.LittleEndian.PutUint32(s[4:], uint32(fd))
	binary.LittleEndian.PutUint32(s[8:], cmdOp)
	binary.LittleEndian.PutUint64(s[32:], userData)
	copy(s[48:], payload)
}

// PrepRW fills a READ/WRITE entry for buf at file offset off.
func PrepRW(s []byte, op uint8, fd int, buf []byte, off uint64, userData uint64) {
	s[0] = op
	binary.LittleEndian.PutUint32(s[4:], uint32(fd))
	binary.LittleEndian.PutUint64(s[8:], off)
	binary.LittleEndian.PutUint64(s[16:], uint64(uintptr(unsafe.Pointer(&buf[0]))))
	binary.LittleEndian.PutUint32(s[24:], uint32(len(buf)))
	binary.LittleEndian.PutUint64(s[32:], userData)
}
