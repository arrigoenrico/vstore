// Package wal implements a checksummed, append-only write-ahead log.
//
// Record format (little endian):
//
//	+----------+----------+-----------------+
//	| crc32c 4 | length 4 | payload (length) |
//	+----------+----------+-----------------+
//
// Replay stops cleanly at the first torn or corrupt record, which is the
// expected state of the log tail after a crash.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	ErrClosed   = errors.New("wal: closed")
	castagnoli  = crc32.MakeTable(crc32.Castagnoli)
	maxRecord   = uint32(256 << 20)
	headerBytes = 8
)

// SyncMode controls when appended records are made durable.
type SyncMode int

const (
	// SyncAlways fsyncs on every Append (strongest, slowest).
	SyncAlways SyncMode = iota
	// SyncInterval fsyncs in the background every Options.Interval
	// (group commit; bounded data-loss window).
	SyncInterval
	// SyncManual only fsyncs when Sync is called (like a disk write cache + FLUSH).
	SyncManual
)

type Options struct {
	Mode     SyncMode
	Interval time.Duration
}

type Writer struct {
	mu     sync.Mutex
	f      *os.File
	bw     *bufio.Writer
	opts   Options
	dirty  bool
	size   int64
	closed bool
	bgErr  error
	stop   chan struct{}
	done   chan struct{}
}

// Create creates (truncating) a new log segment.
func Create(path string, opts Options) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if err := SyncDir(filepath.Dir(path)); err != nil {
		f.Close()
		return nil, err
	}
	w := &Writer{f: f, bw: bufio.NewWriterSize(f, 64<<10), opts: opts}
	if opts.Mode == SyncInterval {
		if w.opts.Interval <= 0 {
			w.opts.Interval = 2 * time.Millisecond
		}
		w.stop, w.done = make(chan struct{}), make(chan struct{})
		go w.syncLoop()
	}
	return w, nil
}

func (w *Writer) syncLoop() {
	defer close(w.done)
	t := time.NewTicker(w.opts.Interval)
	defer t.Stop()
	for {
		select {
		case <-w.stop:
			return
		case <-t.C:
			w.mu.Lock()
			if !w.closed {
				if err := w.syncLocked(); err != nil && w.bgErr == nil {
					w.bgErr = err
				}
			}
			w.mu.Unlock()
		}
	}
}

// Append writes one record. Durability depends on the SyncMode.
func (w *Writer) Append(payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.bgErr != nil {
		return w.bgErr
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], crc32.Checksum(payload, castagnoli))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	if _, err := w.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.bw.Write(payload); err != nil {
		return err
	}
	w.size += int64(headerBytes + len(payload))
	w.dirty = true
	if w.opts.Mode == SyncAlways {
		return w.syncLocked()
	}
	return nil
}

func (w *Writer) syncLocked() error {
	if !w.dirty {
		return nil
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
	}
	w.dirty = false
	return nil
}

// Sync flushes buffered records and fsyncs the file.
func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.syncLocked()
}

func (w *Writer) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Close syncs and closes the segment.
func (w *Writer) Close() error {
	if w.stop != nil {
		close(w.stop)
		<-w.done
		w.stop = nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	err := w.syncLocked()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// ReplayResult describes what Replay found.
type ReplayResult struct {
	Records   int
	Truncated bool // a torn/corrupt tail was found and ignored
}

// Replay calls fn for every intact record in order.
func Replay(path string, fn func(payload []byte) error) (ReplayResult, error) {
	var res ReplayResult
	f, err := os.Open(path)
	if err != nil {
		return res, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 64<<10)
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF {
				return res, nil
			}
			if err == io.ErrUnexpectedEOF {
				res.Truncated = true
				return res, nil
			}
			return res, err
		}
		sum := binary.LittleEndian.Uint32(hdr[0:4])
		n := binary.LittleEndian.Uint32(hdr[4:8])
		if n > maxRecord {
			res.Truncated = true
			return res, nil
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				res.Truncated = true
				return res, nil
			}
			return res, err
		}
		if crc32.Checksum(payload, castagnoli) != sum {
			res.Truncated = true
			return res, nil
		}
		if err := fn(payload); err != nil {
			return res, err
		}
		res.Records++
	}
}

// SyncDir fsyncs a directory so that file creations/renames are durable.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
