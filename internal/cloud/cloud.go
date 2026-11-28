// Package cloud ships a target LSM tree (WAL segments + SSTables) to an
// S3 bucket and restores it.
//
// Bucket layout under a prefix:
//
//	<prefix>/data/<lineage>/000012.sst      immutable SSTable
//	<prefix>/data/<lineage>/000013.log      immutable, sealed WAL segment
//	<prefix>/manifest/00000000000000000042.json   epoch 42 (never overwritten)
//
// Write protocol (one round, serialized):
//
//  1. seal the active WAL segment and pin a consistent file set
//     (tables + sealed segments not yet folded into tables)
//  2. upload every file not already in the bucket: PUT with SHA-256 +
//     CRC32C, then HEAD and compare (read-after-write verification)
//  3. upload manifest epoch N+1 listing every object with its checksums;
//     this PUT is the commit point. A crash before it leaves only orphans.
//  4. garbage-collect: keep the newest K manifests, delete objects that no
//     kept manifest references
//
// Recovery protocol (Restore):
//
//  1. list manifests newest first
//  2. for a candidate: download every object, verify size + SHA-256 +
//     CRC32C against the manifest, verify every SSTable block CRC and that
//     every WAL segment is complete; write files atomically
//  3. any failure → discard and fall back to the previous epoch
//  4. write the local MANIFEST (same lineage id); opening the tree replays
//     the WAL segments on top of the tables
package cloud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vstore/internal/lsm"
	"vstore/internal/objstore"
	"vstore/internal/qos"
)

var ErrNoBackup = errors.New("cloud: no manifest in bucket")

type ObjectRef struct {
	Key string `json:"key"`
	objstore.Checksum
}

type Manifest struct {
	Version     int                  `json:"version"`
	Lineage     string               `json:"lineage"`
	Epoch       uint64               `json:"epoch"`
	Created     time.Time            `json:"created"`
	LastSeq     uint64               `json:"last_seq"`
	LogNumber   uint64               `json:"log_number"`
	NextFileNum uint64               `json:"next_file_num"`
	Levels      [][]uint64           `json:"levels"`
	Logs        []uint64             `json:"logs"`
	Objects     map[string]ObjectRef `json:"objects"` // local file name → object
	Meta        map[string]string    `json:"meta,omitempty"`
}

func manifestKey(prefix string, epoch uint64) string {
	return path.Join(prefix, "manifest", fmt.Sprintf("%020d.json", epoch))
}

func dataKey(prefix, lineage, name string) string { return path.Join(prefix, "data", lineage, name) }

type Config struct {
	Store    objstore.Store
	Prefix   string
	Interval time.Duration // background upload interval (0 = manual Sync only)
	Keep     int           // manifests retained for fallback (default 3)
	Retries  int           // per object (default 5)
	Limiter  *qos.Limiter  // upload bandwidth throttle
	// Meta is captured before each seal and stored in the manifest (e.g.
	// the source journal seq the target reflected at that moment).
	Meta func() map[string]string
}

type Status struct {
	Epoch       uint64            `json:"epoch"`
	CloudSeq    uint64            `json:"cloud_seq"`
	Meta        map[string]string `json:"meta,omitempty"`
	Rounds      uint64            `json:"rounds"`
	Objects     uint64            `json:"objects_uploaded"`
	Bytes       uint64            `json:"bytes_uploaded"`
	Deleted     uint64            `json:"objects_gc"`
	Failures    uint64            `json:"failures"`
	LastSuccess time.Time         `json:"last_success"`
	LastError   string            `json:"last_error,omitempty"`
}

type Uploader struct {
	db  *lsm.DB
	cfg Config

	mu       sync.Mutex // one round at a time
	uploaded map[string]ObjectRef
	last     *Manifest
	kept     map[uint64]*Manifest

	stop chan struct{}
	wg   sync.WaitGroup

	rounds, objects, bytes, deleted, failures atomic.Uint64
	lastOK                                    atomic.Value
	lastErr                                   atomic.Value
}

// NewUploader resumes from the newest valid manifest in the bucket.
func NewUploader(ctx context.Context, db *lsm.DB, cfg Config) (*Uploader, error) {
	if cfg.Keep <= 0 {
		cfg.Keep = 3
	}
	if cfg.Retries <= 0 {
		cfg.Retries = 5
	}
	u := &Uploader{db: db, cfg: cfg, uploaded: map[string]ObjectRef{}, kept: map[uint64]*Manifest{}, stop: make(chan struct{})}
	epochs, err := listEpochs(ctx, cfg.Store, cfg.Prefix)
	if err != nil {
		return nil, err
	}
	for i := len(epochs) - 1; i >= 0; i-- {
		m, err := fetchManifest(ctx, cfg.Store, cfg.Prefix, epochs[i], cfg.Retries)
		if err != nil {
			continue
		}
		u.last = m
		if m.Lineage == db.ID() {
			for k, v := range m.Objects {
				u.uploaded[k] = v
			}
		}
		break
	}
	if len(epochs) > 0 && u.last == nil { // keep epochs monotonic even if all are unreadable
		u.last = &Manifest{Epoch: epochs[len(epochs)-1]}
	}
	if cfg.Interval > 0 {
		u.wg.Add(1)
		go u.loop()
	}
	return u, nil
}

func (u *Uploader) loop() {
	defer u.wg.Done()
	t := time.NewTicker(u.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-u.stop:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			u.Sync(ctx)
			cancel()
		}
	}
}

func listEpochs(ctx context.Context, s objstore.Store, prefix string) ([]uint64, error) {
	ls, err := s.List(ctx, path.Join(prefix, "manifest")+"/")
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, o := range ls {
		var e uint64
		if _, err := fmt.Sscanf(path.Base(o.Key), "%020d.json", &e); err == nil {
			out = append(out, e)
		}
	}
	slices.Sort(out)
	return out, nil
}

func fetchManifest(ctx context.Context, s objstore.Store, prefix string, epoch uint64, retries int) (*Manifest, error) {
	var data []byte
	var err error
	for i := 0; i < retries; i++ {
		if data, _, err = s.Get(ctx, manifestKey(prefix, epoch)); err == nil || errors.Is(err, objstore.ErrNotFound) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("manifest %d: %w", epoch, err)
	}
	if m.Epoch != epoch || m.Version != 1 {
		return nil, fmt.Errorf("manifest %d: inconsistent header", epoch)
	}
	return &m, nil
}

func (u *Uploader) fail(err error) error {
	u.failures.Add(1)
	u.lastErr.Store(err.Error())
	return err
}

// Sync runs one upload round. It is a no-op if nothing changed.
func (u *Uploader) Sync(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	var meta map[string]string
	if u.cfg.Meta != nil {
		meta = u.cfg.Meta() // lower bound: captured before sealing
	}
	snap, err := u.db.SealAndPin()
	if err != nil {
		return u.fail(err)
	}
	defer snap.Release()
	if u.last != nil && u.last.Lineage == snap.ID && u.last.LastSeq == snap.LastSeq &&
		u.last.LogNumber == snap.LogNumber && slices.EqualFunc(u.last.Levels, snap.Levels, slices.Equal) {
		return nil
	}
	u.rounds.Add(1)
	m := &Manifest{Version: 1, Lineage: snap.ID, Created: time.Now().UTC(), LastSeq: snap.LastSeq,
		LogNumber: snap.LogNumber, NextFileNum: snap.NextFileNum, Levels: snap.Levels, Logs: snap.Logs,
		Objects: map[string]ObjectRef{}, Meta: meta}
	if u.last != nil {
		m.Epoch = u.last.Epoch
	}
	m.Epoch++

	upload := func(name string, read func() ([]byte, error)) error {
		if ref, ok := u.uploaded[name]; ok {
			m.Objects[name] = ref
			return nil
		}
		data, err := read()
		if err != nil {
			return err
		}
		if err := qos.WaitAll(ctx, len(data), u.cfg.Limiter); err != nil {
			return err
		}
		key := dataKey(u.cfg.Prefix, snap.ID, name)
		sum, err := objstore.PutVerified(ctx, u.cfg.Store, key, data, u.cfg.Retries)
		if err != nil {
			return err
		}
		ref := ObjectRef{Key: key, Checksum: sum}
		u.uploaded[name] = ref
		m.Objects[name] = ref
		u.objects.Add(1)
		u.bytes.Add(uint64(len(data)))
		return nil
	}
	for _, lvl := range snap.Levels {
		for _, n := range lvl {
			if err := upload(snap.TableName(n), func() ([]byte, error) { return snap.ReadTable(n) }); err != nil {
				return u.fail(err)
			}
		}
	}
	for _, n := range snap.Logs {
		if err := upload(snap.LogName(n), func() ([]byte, error) { return snap.ReadLog(n) }); err != nil {
			return u.fail(err)
		}
	}
	body, _ := json.MarshalIndent(m, "", " ")
	if _, err := objstore.PutVerified(ctx, u.cfg.Store, manifestKey(u.cfg.Prefix, m.Epoch), body, u.cfg.Retries); err != nil {
		return u.fail(err) // not committed; objects become orphans for GC
	}
	// committed
	u.last = m
	u.kept[m.Epoch] = m
	u.uploaded = map[string]ObjectRef{}
	for k, v := range m.Objects {
		u.uploaded[k] = v
	}
	u.lastOK.Store(time.Now())
	if err := u.gc(ctx); err != nil {
		u.lastErr.Store("gc: " + err.Error()) // not fatal
	}
	return nil
}

func (u *Uploader) gc(ctx context.Context) error {
	s := u.cfg.Store
	epochs, err := listEpochs(ctx, s, u.cfg.Prefix)
	if err != nil {
		return err
	}
	if len(epochs) > u.cfg.Keep {
		for _, e := range epochs[:len(epochs)-u.cfg.Keep] {
			if err := s.Delete(ctx, manifestKey(u.cfg.Prefix, e)); err != nil {
				return err
			}
			delete(u.kept, e)
			u.deleted.Add(1)
		}
		epochs = epochs[len(epochs)-u.cfg.Keep:]
	}
	ref := map[string]bool{}
	for _, e := range epochs {
		m := u.kept[e]
		if m == nil {
			if m, err = fetchManifest(ctx, s, u.cfg.Prefix, e, u.cfg.Retries); err != nil {
				return err // can't prove an object is unreferenced: keep everything
			}
			u.kept[e] = m
		}
		for _, o := range m.Objects {
			ref[o.Key] = true
		}
	}
	objs, err := s.List(ctx, path.Join(u.cfg.Prefix, "data")+"/")
	if err != nil {
		return err
	}
	for _, o := range objs {
		if !ref[o.Key] {
			if err := s.Delete(ctx, o.Key); err != nil {
				return err
			}
			u.deleted.Add(1)
		}
	}
	return nil
}

func (u *Uploader) Status() Status {
	u.mu.Lock()
	var st Status
	if u.last != nil {
		st.Epoch, st.CloudSeq, st.Meta = u.last.Epoch, u.last.LastSeq, u.last.Meta
	}
	u.mu.Unlock()
	st.Rounds, st.Objects, st.Bytes = u.rounds.Load(), u.objects.Load(), u.bytes.Load()
	st.Deleted, st.Failures = u.deleted.Load(), u.failures.Load()
	if t, ok := u.lastOK.Load().(time.Time); ok {
		st.LastSuccess = t
	}
	if e, ok := u.lastErr.Load().(string); ok {
		st.LastError = e
	}
	return st
}

func (u *Uploader) Stop() {
	select {
	case <-u.stop:
		return
	default:
	}
	close(u.stop)
	u.wg.Wait()
}

// ---------------------------------------------------------------------------
// Restore

type RestoreResult struct {
	Epoch   uint64            `json:"epoch"`
	Lineage string            `json:"lineage"`
	LastSeq uint64            `json:"last_seq"`
	Objects int               `json:"objects"`
	Bytes   int64             `json:"bytes"`
	Skipped []string          `json:"skipped_epochs,omitempty"`
	Meta    map[string]string `json:"meta,omitempty"`
}

// Restore rebuilds an LSM directory from the newest fully verifiable
// manifest. dir is wiped first.
func Restore(ctx context.Context, s objstore.Store, prefix, dir string, retries int) (*RestoreResult, error) {
	if retries <= 0 {
		retries = 3
	}
	epochs, err := listEpochs(ctx, s, prefix)
	if err != nil {
		return nil, err
	}
	if len(epochs) == 0 {
		return nil, ErrNoBackup
	}
	var skipped []string
	for i := len(epochs) - 1; i >= 0; i-- {
		m, err := fetchManifest(ctx, s, prefix, epochs[i], retries)
		if err == nil {
			var res *RestoreResult
			if res, err = restoreFrom(ctx, s, m, dir, retries); err == nil {
				res.Skipped = skipped
				return res, nil
			}
		}
		skipped = append(skipped, fmt.Sprintf("epoch %d: %v", epochs[i], err))
	}
	return nil, fmt.Errorf("cloud: no restorable manifest: %s", strings.Join(skipped, "; "))
}

func restoreFrom(ctx context.Context, s objstore.Store, m *Manifest, dir string, retries int) (*RestoreResult, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	res := &RestoreResult{Epoch: m.Epoch, Lineage: m.Lineage, LastSeq: m.LastSeq, Meta: m.Meta}
	names := make([]string, 0, len(m.Objects))
	for n := range m.Objects {
		names = append(names, n)
	}
	sort.Strings(names)
	need := map[string]bool{}
	for _, lvl := range m.Levels {
		for _, n := range lvl {
			need[fmt.Sprintf("%06d.sst", n)] = true
		}
	}
	for _, n := range m.Logs {
		need[fmt.Sprintf("%06d.log", n)] = true
	}
	for n := range need {
		if _, ok := m.Objects[n]; !ok {
			return nil, fmt.Errorf("manifest references %s without an object", n)
		}
	}
	for _, name := range names {
		ref := m.Objects[name]
		data, err := objstore.GetVerified(ctx, s, ref.Key, ref.Checksum, retries)
		if err != nil {
			return nil, err
		}
		p := filepath.Join(dir, name)
		if err := writeFileSync(p, data); err != nil {
			return nil, err
		}
		switch {
		case strings.HasSuffix(name, ".sst"):
			err = lsm.VerifyTable(p)
		case strings.HasSuffix(name, ".log"):
			err = lsm.VerifyLog(p)
		}
		if err != nil {
			return nil, err
		}
		res.Objects++
		res.Bytes += int64(len(data))
	}
	err := lsm.WriteManifest(dir, lsm.Manifest{ID: m.Lineage, NextFileNum: m.NextFileNum,
		LastSeq: m.LastSeq, LogNumber: m.LogNumber, Levels: m.Levels})
	return res, err
}

func writeFileSync(p string, data []byte) error {
	tmp := p + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(tmp, p)
}

// DeleteAll removes every object under prefix (volume deletion).
func DeleteAll(ctx context.Context, s objstore.Store, prefix string) error {
	objs, err := s.List(ctx, prefix+"/")
	if err != nil {
		return err
	}
	for _, o := range objs {
		if err := s.Delete(ctx, o.Key); err != nil {
			return err
		}
	}
	return nil
}
