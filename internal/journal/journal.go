// Package journal is an intent/commit metadata journal. Every control-plane
// change (create volume, delete volume, failover, ...) is logged as an
// INTENT before any side effect, then a COMMIT once it is done. On restart,
// committed operations are replayed and incomplete ones are handed back to
// the owner to roll forward or back.
//
// Each line is "<crc32c hex> <json>\n"; a torn final line is discarded.
package journal

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

const (
	KindIntent = "intent"
	KindCommit = "commit"
	KindAbort  = "abort"
)

type Entry struct {
	TxID uint64          `json:"tx"`
	Kind string          `json:"k"`
	Op   string          `json:"op,omitempty"`
	Data json.RawMessage `json:"d,omitempty"`
}

type Journal struct {
	mu     sync.Mutex
	path   string
	f      *os.File
	nextTx uint64
}

func Open(path string) (*Journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Journal{path: path, f: f, nextTx: 1}, nil
}

// Replay invokes committed for every committed transaction (in commit
// order) and returns intents that were never committed or aborted.
// A corrupt tail is truncated away.
func (j *Journal) Replay(committed func(Entry) error) ([]Entry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := os.ReadFile(j.path)
	if err != nil {
		return nil, err
	}
	pending := map[uint64]Entry{}
	var order []uint64
	good := 0
	for good < len(data) {
		nl := bytes.IndexByte(data[good:], '\n')
		if nl < 0 {
			break // torn tail
		}
		line := data[good : good+nl]
		e, ok := decodeLine(line)
		if !ok {
			break
		}
		good += nl + 1
		if e.TxID >= j.nextTx {
			j.nextTx = e.TxID + 1
		}
		switch e.Kind {
		case KindIntent:
			pending[e.TxID] = e
			order = append(order, e.TxID)
		case KindCommit:
			if in, ok := pending[e.TxID]; ok {
				delete(pending, e.TxID)
				if err := committed(in); err != nil {
					return nil, fmt.Errorf("journal: replay tx %d (%s): %w", in.TxID, in.Op, err)
				}
			}
		case KindAbort:
			delete(pending, e.TxID)
		}
	}
	if good < len(data) {
		if err := j.f.Truncate(int64(good)); err != nil {
			return nil, err
		}
	}
	var out []Entry
	for _, tx := range order {
		if e, ok := pending[tx]; ok {
			out = append(out, e)
		}
	}
	return out, nil
}

func decodeLine(line []byte) (Entry, bool) {
	var e Entry
	if len(line) < 10 || line[8] != ' ' {
		return e, false
	}
	var sum uint32
	if _, err := fmt.Sscanf(string(line[:8]), "%08x", &sum); err != nil {
		return e, false
	}
	body := line[9:]
	if crc32.Checksum(body, castagnoli) != sum {
		return e, false
	}
	if err := json.Unmarshal(body, &e); err != nil {
		return e, false
	}
	return e, true
}

func (j *Journal) write(e Entry) error {
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(j.f)
	fmt.Fprintf(w, "%08x %s\n", crc32.Checksum(body, castagnoli), body)
	if err := w.Flush(); err != nil {
		return err
	}
	return j.f.Sync()
}

// Begin durably records an intent and returns its transaction id.
func (j *Journal) Begin(op string, data []byte) (uint64, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	tx := j.nextTx
	j.nextTx++
	return tx, j.write(Entry{TxID: tx, Kind: KindIntent, Op: op, Data: data})
}

func (j *Journal) Commit(tx uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.write(Entry{TxID: tx, Kind: KindCommit})
}

func (j *Journal) Abort(tx uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.write(Entry{TxID: tx, Kind: KindAbort})
}

// Truncate empties the journal; call it after a checkpoint has been
// durably written.
func (j *Journal) Truncate() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.f.Truncate(0); err != nil {
		return err
	}
	return j.f.Sync()
}

func (j *Journal) Size() int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	fi, err := j.f.Stat()
	if err != nil {
		return 0
	}
	return fi.Size()
}

func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.f.Close()
}
