// Package ublk serves block devices to Linux through ublk, the io_uring
// based userspace block driver (Linux >= 6.0; ioctl-encoded commands >= 6.5).
// Each served device appears as /dev/ublkbN. Per hardware queue, a goroutine
// locked to its OS thread runs an io_uring that receives requests
// (FETCH_REQ) and returns results (COMMIT_AND_FETCH_REQ); data is copied by
// the kernel to/from per-tag buffers owned by this process.
package ublk

import "encoding/binary"

// Control commands (include/uapi/linux/ublk_cmd.h).
const (
	cmdGetDevInfo  = 0x02
	cmdAddDev      = 0x04
	cmdDelDev      = 0x05
	cmdStartDev    = 0x06
	cmdStopDev     = 0x07
	cmdSetParams   = 0x08
	cmdGetParams   = 0x09
	cmdGetFeatures = 0x13

	ioFetchReq          = 0x20
	ioCommitAndFetchReq = 0x21

	ioResOK    = 0
	ioResAbort = -19 // -ENODEV: device is going away

	flagCmdIoctlEncode = 1 << 6

	opRead        = 0
	opWrite       = 1
	opFlush       = 2
	opDiscard     = 3
	opWriteZeroes = 5
	ioFlagFUA     = 1 << 13

	attrReadOnly      = 1 << 0
	attrVolatileCache = 1 << 2
	attrFUA           = 1 << 3

	paramBasic   = 1 << 0
	paramDiscard = 1 << 1

	ctrlCmdLen = 32
	devInfoLen = 64
	paramsLen  = 120
	ioCmdLen   = 16
	ioDescLen  = 24
	maxDepth   = 4096 // UBLK_MAX_QUEUE_DEPTH: sizes the per-queue mmap stride

	errIO        = 5
	errROFS      = 30
	errInval     = 22
	errOpNotSupp = 95
)

func ioc(dir, nr, size uint32) uint32 { return dir<<30 | size<<16 | 'u'<<8 | nr }

const (
	iocRead      = 2
	iocReadWrite = 3
)

// ctrlOp returns the command opcode, ioctl-encoded when the kernel
// supports it, or the legacy number otherwise.
func ctrlOp(nr uint32, encoded bool) uint32 {
	if !encoded {
		return nr
	}
	switch nr {
	case cmdGetDevInfo, cmdGetParams, cmdGetFeatures:
		return ioc(iocRead, nr, ctrlCmdLen)
	}
	return ioc(iocReadWrite, nr, ctrlCmdLen)
}

func ioOp(nr uint32, encoded bool) uint32 {
	if !encoded {
		return nr
	}
	return ioc(iocReadWrite, nr, ioCmdLen)
}

// struct ublksrv_ctrl_cmd
func encodeCtrlCmd(devID uint32, qid uint16, bufLen uint16, addr, data0 uint64) []byte {
	b := make([]byte, ctrlCmdLen)
	binary.LittleEndian.PutUint32(b[0:], devID)
	binary.LittleEndian.PutUint16(b[4:], qid)
	binary.LittleEndian.PutUint16(b[6:], bufLen)
	binary.LittleEndian.PutUint64(b[8:], addr)
	binary.LittleEndian.PutUint64(b[16:], data0)
	return b
}

// struct ublksrv_ctrl_dev_info
type devInfo struct {
	nrQueues, depth, state uint16
	maxIOBytes, devID      uint32
	pid                    int32
	flags                  uint64
}

func (d devInfo) encode() []byte {
	b := make([]byte, devInfoLen)
	binary.LittleEndian.PutUint16(b[0:], d.nrQueues)
	binary.LittleEndian.PutUint16(b[2:], d.depth)
	binary.LittleEndian.PutUint16(b[4:], d.state)
	binary.LittleEndian.PutUint32(b[8:], d.maxIOBytes)
	binary.LittleEndian.PutUint32(b[12:], d.devID)
	binary.LittleEndian.PutUint32(b[16:], uint32(d.pid))
	binary.LittleEndian.PutUint64(b[24:], d.flags)
	return b
}

func decodeDevInfo(b []byte) devInfo {
	return devInfo{nrQueues: binary.LittleEndian.Uint16(b[0:]), depth: binary.LittleEndian.Uint16(b[2:]),
		state: binary.LittleEndian.Uint16(b[4:]), maxIOBytes: binary.LittleEndian.Uint32(b[8:]),
		devID: binary.LittleEndian.Uint32(b[12:]), pid: int32(binary.LittleEndian.Uint32(b[16:])),
		flags: binary.LittleEndian.Uint64(b[24:])}
}

// struct ublk_params with ublk_param_basic and ublk_param_discard.
type params struct {
	attrs                   uint32
	logicalShift, physShift uint8
	ioOptShift, ioMinShift  uint8
	maxSectors              uint32
	devSectors              uint64
	discard                 bool
	discardGranularity      uint32
	maxDiscardSectors       uint32
}

func (p params) encode() []byte {
	b := make([]byte, paramsLen)
	types := uint32(paramBasic)
	if p.discard {
		types |= paramDiscard
	}
	binary.LittleEndian.PutUint32(b[0:], paramsLen)
	binary.LittleEndian.PutUint32(b[4:], types)
	bs := b[8:] // basic: 32 bytes
	binary.LittleEndian.PutUint32(bs[0:], p.attrs)
	bs[4], bs[5], bs[6], bs[7] = p.logicalShift, p.physShift, p.ioOptShift, p.ioMinShift
	binary.LittleEndian.PutUint32(bs[8:], p.maxSectors)
	binary.LittleEndian.PutUint64(bs[16:], p.devSectors)
	if p.discard {
		d := b[40:] // discard: 20 bytes
		binary.LittleEndian.PutUint32(d[4:], p.discardGranularity)
		binary.LittleEndian.PutUint32(d[8:], p.maxDiscardSectors)
		binary.LittleEndian.PutUint32(d[12:], p.maxDiscardSectors) // max_write_zeroes_sectors
		binary.LittleEndian.PutUint16(d[16:], 1)                   // max_discard_segments
	}
	return b
}

// struct ublksrv_io_cmd
func encodeIOCmd(qid, tag uint16, result int32, addr uint64) []byte {
	b := make([]byte, ioCmdLen)
	binary.LittleEndian.PutUint16(b[0:], qid)
	binary.LittleEndian.PutUint16(b[2:], tag)
	binary.LittleEndian.PutUint32(b[4:], uint32(result))
	binary.LittleEndian.PutUint64(b[8:], addr)
	return b
}

// struct ublksrv_io_desc
type ioDesc struct {
	op, flags   uint32
	nrSectors   uint32
	startSector uint64
}

func decodeIODesc(b []byte) ioDesc {
	of := binary.LittleEndian.Uint32(b[0:])
	return ioDesc{op: of & 0xFF, flags: of &^ 0xFF, nrSectors: binary.LittleEndian.Uint32(b[4:]),
		startSector: binary.LittleEndian.Uint64(b[8:])}
}
