package nvmet

import "encoding/binary"

// sqe is a 64-byte NVMe submission queue entry.
type sqe []byte

func (s sqe) opcode() uint8   { return s[0] }
func (s sqe) cid() uint16     { return binary.LittleEndian.Uint16(s[2:]) }
func (s sqe) nsid() uint32    { return binary.LittleEndian.Uint32(s[4:]) }
func (s sqe) fctype() uint8   { return s[4] }
func (s sqe) sglAddr() uint64 { return binary.LittleEndian.Uint64(s[24:]) }
func (s sqe) sglLen() uint32  { return binary.LittleEndian.Uint32(s[32:]) }
func (s sqe) sglType() uint8  { return s[39] }
func (s sqe) cdw(n int) uint32 {
	return binary.LittleEndian.Uint32(s[40+4*(n-10):])
}
func (s sqe) slba() uint64 { return uint64(s.cdw(10)) | uint64(s.cdw(11))<<32 }

// direction of the data transfer, from the opcode (fabrics: from fctype).
const (
	dirNone = 0
	dirH2C  = 1
	dirC2H  = 2
)

func (s sqe) dir() int {
	if s.opcode() == opFabrics {
		return int(s.fctype() & 3)
	}
	return int(s.opcode() & 3)
}

// SGL descriptor types used by NVMe/TCP.
const (
	sglInCapsule = 0x01 // data block, offset address (in-capsule data)
	sglTransport = 0x5A // transport SGL data block (R2T / C2HData)
)

const (
	opFabrics = 0x7F

	fcPropertySet = 0x00
	fcConnect     = 0x01
	fcPropertyGet = 0x04
	fcAuthSend    = 0x05
	fcAuthRecv    = 0x06
	fcDisconnect  = 0x08

	admGetLogPage  = 0x02
	admIdentify    = 0x06
	admAbort       = 0x08
	admSetFeatures = 0x09
	admGetFeatures = 0x0A
	admAER         = 0x0C
	admKeepAlive   = 0x18

	ioFlush       = 0x00
	ioWrite       = 0x01
	ioRead        = 0x02
	ioWriteZeroes = 0x08
	ioDSM         = 0x09
)

// status is (SCT << 8) | SC.
type status uint16

const (
	stSuccess            status = 0x000
	stInvalidOpcode      status = 0x001
	stInvalidField       status = 0x002
	stDataXferError      status = 0x004
	stInternal           status = 0x006
	stInvalidNS          status = 0x00B
	stCmdSeqError        status = 0x00C
	stSGLLenInvalid      status = 0x00F
	stSGLTypeInvalid     status = 0x011
	stNSWriteProtected   status = 0x020
	stTransientTransport status = 0x022
	stLBAOutOfRange      status = 0x080

	stInvalidLogPage   status = 0x109
	stAERLimit         status = 0x105
	stConnectInvalPrm  status = 0x182
	stConnectInvalHost status = 0x184
	stIncompatFormat   status = 0x180

	stANAPersistentLoss status = 0x301
	stANAInaccessible   status = 0x302
	stANATransition     status = 0x303
)

// retryable statuses are reported without DNR so the host retries
// (possibly on another path).
func (s status) retryable() bool {
	switch s {
	case stTransientTransport, stANAInaccessible, stANATransition, stANAPersistentLoss:
		return true
	}
	return false
}

func (s status) word() uint16 {
	if s == stSuccess {
		return 0
	}
	w := uint16(s&0xFF)<<1 | uint16(s>>8&0x7)<<9
	if !s.retryable() {
		w |= 1 << 15 // DNR
	}
	return w
}

// cqe builds a 16-byte completion queue entry.
func cqe(dw0, dw1 uint32, sqhd, sqid, cid uint16, st status) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint32(b[0:], dw0)
	binary.LittleEndian.PutUint32(b[4:], dw1)
	binary.LittleEndian.PutUint16(b[8:], sqhd)
	binary.LittleEndian.PutUint16(b[10:], sqid)
	binary.LittleEndian.PutUint16(b[12:], cid)
	binary.LittleEndian.PutUint16(b[14:], st.word())
	return b
}

// fixed-width ASCII, space padded (Identify strings).
func putASCII(dst []byte, s string) {
	for i := range dst {
		dst[i] = ' '
	}
	copy(dst, s)
}

// putNQN writes a NUL-terminated NQN field.
func putNQN(dst []byte, s string) {
	clear(dst)
	copy(dst[:len(dst)-1], s)
}

func cstr(b []byte) string {
	for i, c := range b {
		if c == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}
