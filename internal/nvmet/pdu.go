// Package nvmet is an NVMe over Fabrics target for the TCP transport
// (NVMe/TCP). It lets an unmodified host use vstore volumes as NVMe
// namespaces: on Linux, `nvme connect -t tcp ...` creates /dev/nvmeXnY via
// the in-kernel nvme-tcp driver.
//
// Implemented:
//   - transport: ICReq/ICResp, CapsuleCmd/Resp, H2CData/C2HData, R2T,
//     TermReq; in-capsule data; CRC32C header and data digests
//   - fabrics: Connect (admin + I/O queues, dynamic controller model),
//     Property Get/Set (CAP, VS, CC, CSTS), Disconnect
//   - admin: Identify (controller, namespace, active NS list, NS ID
//     descriptors), Get Log Page (error, SMART, firmware, ANA, discovery),
//     Get/Set Features, Keep Alive, Asynchronous Event Request, Abort
//   - NVM I/O: Read, Write (+FUA), Flush, Write Zeroes, Dataset Management
//     (deallocate)
//   - discovery controller (nqn.2014-08.org.nvmexpress.discovery)
//   - ANA (asymmetric namespace access) reporting with change notices, as
//     the hook for host-side multipath failover
package nvmet

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"sync"
)

const (
	pduICReq       = 0x00
	pduICResp      = 0x01
	pduH2CTermReq  = 0x02
	pduC2HTermReq  = 0x03
	pduCapsuleCmd  = 0x04
	pduCapsuleResp = 0x05
	pduH2CData     = 0x06
	pduC2HData     = 0x07
	pduR2T         = 0x09

	flagHDGST   = 0x01
	flagDDGST   = 0x02
	flagLast    = 0x04
	flagSuccess = 0x08

	digestHeader = 0x01
	digestData   = 0x02

	icLen       = 128
	cmdHLen     = 8 + 64
	respHLen    = 8 + 16
	dataHLen    = 24
	r2tHLen     = 24
	termHLen    = 24
	maxPDUBytes = 8 << 20

	// Fatal error status codes for TermReq.
	fesInvalidHeader  = 0x01
	fesSequence       = 0x02
	fesHeaderDigest   = 0x03
	fesOutOfRange     = 0x04
	fesLimitExceeded  = 0x05
	fesUnsupportedPrm = 0x06
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func crc32c(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

// digestable PDUs carry header/data digests when negotiated.
func digestable(t uint8) bool {
	switch t {
	case pduCapsuleCmd, pduCapsuleResp, pduH2CData, pduC2HData, pduR2T:
		return true
	}
	return false
}

type pdu struct {
	typ, flags, hlen, pdo uint8
	plen                  uint32
	hdr                   []byte // CH + PSH (hlen bytes)
	data                  []byte // payload without digest
	dataDigestErr         bool
}

// protoErr is fatal: the connection is terminated with a TermReq.
type protoErr struct {
	fes uint16
	fei uint32
	msg string
	hdr []byte
}

func (e *protoErr) Error() string { return fmt.Sprintf("nvme-tcp: %s (FES %d)", e.msg, e.fes) }

// conn frames NVMe/TCP PDUs on a byte stream.
type conn struct {
	nc         net.Conn
	br         *bufio.Reader
	wmu        sync.Mutex
	bw         *bufio.Writer
	hdgst      bool
	ddgst      bool
	sendAlign  int // data alignment requested by the peer for PDUs we send
	checkAlign int // data alignment we require for PDUs we receive
}

func newConn(nc net.Conn) *conn {
	return &conn{nc: nc, br: bufio.NewReaderSize(nc, 256<<10), bw: bufio.NewWriterSize(nc, 256<<10),
		sendAlign: 4, checkAlign: 4}
}

// read returns the next PDU. Header digest errors and malformed headers are
// fatal; data digest errors are reported on the PDU (the command fails with
// a transient transport error).
func (c *conn) read() (*pdu, error) {
	var ch [8]byte
	if _, err := io.ReadFull(c.br, ch[:]); err != nil {
		return nil, err
	}
	p := &pdu{typ: ch[0], flags: ch[1], hlen: ch[2], pdo: ch[3], plen: binary.LittleEndian.Uint32(ch[4:])}
	if p.hlen < 8 || p.plen < uint32(p.hlen) || p.plen > maxPDUBytes {
		return nil, &protoErr{fes: fesInvalidHeader, fei: 2, msg: "bad PDU lengths", hdr: ch[:]}
	}
	buf := make([]byte, p.plen)
	copy(buf, ch[:])
	if _, err := io.ReadFull(c.br, buf[8:]); err != nil {
		return nil, err
	}
	p.hdr = buf[:p.hlen]
	dig := digestable(p.typ)
	hd := 0
	if c.hdgst && dig {
		if p.flags&flagHDGST == 0 {
			return nil, &protoErr{fes: fesInvalidHeader, fei: 1, msg: "header digest flag missing", hdr: p.hdr}
		}
		hd = 4
		if int(p.plen) < int(p.hlen)+4 {
			return nil, &protoErr{fes: fesInvalidHeader, fei: 4, msg: "PDU too short for header digest", hdr: p.hdr}
		}
		if crc32c(p.hdr) != binary.LittleEndian.Uint32(buf[p.hlen:]) {
			return nil, &protoErr{fes: fesHeaderDigest, msg: "header digest mismatch", hdr: p.hdr}
		}
	}
	switch {
	case p.typ == pduH2CTermReq || p.typ == pduC2HTermReq:
		p.data = buf[p.hlen:]
	case int(p.plen) > int(p.hlen)+hd:
		if int(p.pdo) < int(p.hlen)+hd || uint32(p.pdo) > p.plen || int(p.pdo)%c.checkAlign != 0 {
			return nil, &protoErr{fes: fesInvalidHeader, fei: 3, msg: "bad PDU data offset", hdr: p.hdr}
		}
		end := p.plen
		if c.ddgst && dig {
			if p.flags&flagDDGST == 0 || end < uint32(p.pdo)+4 {
				return nil, &protoErr{fes: fesInvalidHeader, fei: 1, msg: "data digest missing", hdr: p.hdr}
			}
			end -= 4
			p.dataDigestErr = crc32c(buf[p.pdo:end]) != binary.LittleEndian.Uint32(buf[end:])
		}
		p.data = buf[p.pdo:end]
	}
	return p, nil
}

func alignUp(n, a int) int { return (n + a - 1) / a * a }

// writePDU queues one PDU. psh is the PDU-specific header (hlen-8 bytes).
// The caller holds wmu and calls flush.
func (c *conn) writePDU(typ, flags uint8, psh, data []byte) error {
	hlen := 8 + len(psh)
	dig := digestable(typ)
	hd, dd := 0, 0
	if c.hdgst && dig {
		hd = 4
		flags |= flagHDGST
	}
	if c.ddgst && dig && len(data) > 0 {
		dd = 4
		flags |= flagDDGST
	}
	pdo, plen := 0, hlen+hd
	if len(data) > 0 {
		pdo = alignUp(hlen+hd, c.sendAlign)
		plen = pdo + len(data) + dd
	}
	if pdo > 255 {
		return errors.New("nvme-tcp: PDU data offset overflow")
	}
	h := make([]byte, hlen, hlen+4)
	h[0], h[1], h[2], h[3] = typ, flags, uint8(hlen), uint8(pdo)
	binary.LittleEndian.PutUint32(h[4:], uint32(plen))
	copy(h[8:], psh)
	if hd == 4 {
		h = binary.LittleEndian.AppendUint32(h, crc32c(h))
	}
	c.bw.Write(h)
	if len(data) > 0 {
		if pad := pdo - len(h); pad > 0 {
			c.bw.Write(make([]byte, pad))
		}
		c.bw.Write(data)
		if dd == 4 {
			var d [4]byte
			binary.LittleEndian.PutUint32(d[:], crc32c(data))
			c.bw.Write(d[:])
		}
	}
	return nil
}

func (c *conn) flush() error { return c.bw.Flush() }

func (c *conn) send(typ, flags uint8, psh, data []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.writePDU(typ, flags, psh, data); err != nil {
		return err
	}
	return c.flush()
}

// terminate sends a TermReq (C2H from the target, H2C from a host) and
// leaves closing to the caller.
func (c *conn) terminate(typ uint8, e *protoErr) {
	psh := make([]byte, termHLen-8)
	binary.LittleEndian.PutUint16(psh[0:], e.fes)
	binary.LittleEndian.PutUint32(psh[2:], e.fei)
	hdr := e.hdr
	if len(hdr) > 152 {
		hdr = hdr[:152]
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	// TermReq never carries digests; build it by hand.
	h := make([]byte, 8, termHLen+len(hdr))
	h[0], h[2] = typ, termHLen
	binary.LittleEndian.PutUint32(h[4:], uint32(termHLen+len(hdr)))
	h = append(h, psh...)
	h = append(h, hdr...)
	c.bw.Write(h)
	c.bw.Flush()
}

// ICReq / ICResp (no digests, fixed 128 bytes).
type icParams struct {
	pfv      uint16
	align    uint8 // HPDA (in ICReq) or CPDA (in ICResp)
	digest   uint8
	maxValue uint32 // MAXR2T (ICReq) or MAXH2CDATA (ICResp)
}

func encodeIC(typ uint8, p icParams) []byte {
	b := make([]byte, icLen)
	b[0], b[2] = typ, icLen
	binary.LittleEndian.PutUint32(b[4:], icLen)
	binary.LittleEndian.PutUint16(b[8:], p.pfv)
	b[10], b[11] = p.align, p.digest
	binary.LittleEndian.PutUint32(b[12:], p.maxValue)
	return b
}

func decodeIC(b []byte, want uint8) (icParams, error) {
	if len(b) != icLen || b[0] != want || b[2] != icLen || binary.LittleEndian.Uint32(b[4:]) != icLen {
		return icParams{}, &protoErr{fes: fesInvalidHeader, msg: "malformed IC PDU", hdr: b[:8]}
	}
	return icParams{pfv: binary.LittleEndian.Uint16(b[8:]), align: b[10], digest: b[11],
		maxValue: binary.LittleEndian.Uint32(b[12:])}, nil
}

// data PDU PSH: CCCID, TTAG, DATAO, DATAL (shared by H2CData, C2HData, R2T).
func dataPSH(cid, ttag uint16, off, length uint32) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint16(b[0:], cid)
	binary.LittleEndian.PutUint16(b[2:], ttag)
	binary.LittleEndian.PutUint32(b[4:], off)
	binary.LittleEndian.PutUint32(b[8:], length)
	return b
}

func parseDataPSH(h []byte) (cid, ttag uint16, off, length uint32) {
	return binary.LittleEndian.Uint16(h[8:]), binary.LittleEndian.Uint16(h[10:]),
		binary.LittleEndian.Uint32(h[12:]), binary.LittleEndian.Uint32(h[16:])
}
