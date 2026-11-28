// Package volume is an LVM-like volume manager. A pool models one local
// disk (directory + capacity + device QoS). Each volume lives entirely
// inside one pool as a source disk (image + block journal) that receives
// block IO, an async journal copier, and a target virtual disk (LSM tree)
// whose WAL segments and SSTables are shipped to an S3 bucket.
//
// Control-plane changes go through an intent/commit journal and are
// periodically checkpointed.
package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"vstore/internal/cloud"
	"vstore/internal/journal"
	"vstore/internal/lsm"
	"vstore/internal/objstore"
	"vstore/internal/qos"
	"vstore/internal/wal"
)

type PoolSpec struct {
	Name     string     `json:"name"`
	Path     string     `json:"path"`
	Capacity int64      `json:"capacity"`
	QoS      qos.Policy `json:"qos"` // device limit shared by all block IO on the pool
}

type VolumeSpec struct {
	Name      string     `json:"name"`
	Size      int64      `json:"size"`
	BlockSize int        `json:"block_size,omitempty"`
	Pool      string     `json:"pool"`
	QoS       qos.Policy `json:"qos"`
}

type volumeMeta struct {
	ID      string     `json:"id"`
	Spec    VolumeSpec `json:"spec"`
	Created time.Time  `json:"created"`
}

type state struct {
	Pools   map[string]PoolSpec    `json:"pools"`
	Volumes map[string]*volumeMeta `json:"volumes"`
	NextID  uint64                 `json:"next_id"`
}

type (
	opDelete struct{ Name, ID, Pool string }
	opSetQoS struct {
		Name string
		QoS  qos.Policy
	}
	opResize struct {
		Name string
		Size int64
	}
	opRestore struct{ Name, ID, Pool string }
)

func (st *state) apply(op string, data []byte) error {
	switch op {
	case "add_pool":
		var p PoolSpec
		if err := json.Unmarshal(data, &p); err != nil {
			return err
		}
		st.Pools[p.Name] = p
	case "create_volume":
		var m volumeMeta
		if err := json.Unmarshal(data, &m); err != nil {
			return err
		}
		st.Volumes[m.Spec.Name] = &m
		st.NextID++
	case "delete_volume":
		var o opDelete
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		delete(st.Volumes, o.Name)
	case "set_qos":
		var o opSetQoS
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if v := st.Volumes[o.Name]; v != nil {
			v.Spec.QoS = o.QoS
		}
	case "resize_volume":
		var o opResize
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if v := st.Volumes[o.Name]; v != nil {
			v.Spec.Size = o.Size
		}
	case "restore_volume": // data-only operation; metadata unchanged
	default:
		return fmt.Errorf("unknown journal op %q", op)
	}
	return nil
}

type Options struct {
	WAL                wal.Options
	MemtableSize       int
	JournalSegmentSize int64
	CopyQueueDepth     int
	CopyQoS            qos.Policy // per-pool throttle for source → target copying

	Cloud          objstore.Store // nil disables the cloud tier
	CloudPrefix    string
	UploadInterval time.Duration // background upload rounds (0 = only on SyncCloud/close)
	UploadQoS      qos.Policy    // manager-wide upload bandwidth

	CheckpointEvery  int           // journal ops between checkpoints (default 64)
	CloseSyncTimeout time.Duration // how long Close drains copy + upload (default 30s)
}

type pool struct {
	spec    PoolSpec
	limiter *qos.Limiter
	copyLim *qos.Limiter
}

type Manager struct {
	root      string
	opts      Options
	mu        sync.Mutex
	j         *journal.Journal
	st        state
	pools     map[string]*pool
	vols      map[string]*Volume
	uploadLim *qos.Limiter
	ops       int
	closed    bool
}

func volDir(p PoolSpec, id string) string { return filepath.Join(p.Path, "volumes", id) }

// Open loads the checkpoint, replays the journal, resolves incomplete
// operations and opens every volume (running its recovery protocol).
func Open(root string, opts Options) (*Manager, error) {
	if opts.CheckpointEvery <= 0 {
		opts.CheckpointEvery = 64
	}
	if opts.CloseSyncTimeout <= 0 {
		opts.CloseSyncTimeout = 30 * time.Second
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	m := &Manager{root: root, opts: opts, pools: map[string]*pool{}, vols: map[string]*Volume{},
		uploadLim: qos.NewLimiter(opts.UploadQoS)}
	m.st = state{Pools: map[string]PoolSpec{}, Volumes: map[string]*volumeMeta{}, NextID: 1}
	if b, err := os.ReadFile(filepath.Join(root, "state.json")); err == nil {
		if err := json.Unmarshal(b, &m.st); err != nil {
			return nil, fmt.Errorf("volume: bad checkpoint: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	j, err := journal.Open(filepath.Join(root, "journal.log"))
	if err != nil {
		return nil, err
	}
	m.j = j
	incomplete, err := j.Replay(func(e journal.Entry) error { return m.st.apply(e.Op, e.Data) })
	if err != nil {
		j.Close()
		return nil, err
	}
	for _, e := range incomplete {
		if err := m.recoverIncomplete(e); err != nil {
			j.Close()
			return nil, err
		}
	}
	if err := m.checkpointLocked(); err != nil {
		j.Close()
		return nil, err
	}
	for _, p := range m.st.Pools {
		m.pools[p.Name] = m.newPool(p)
	}
	ctx := context.Background()
	for _, meta := range m.st.Volumes {
		v, err := m.openVolume(ctx, *meta)
		if err != nil {
			m.closeAll()
			j.Close()
			return nil, err
		}
		m.vols[meta.Spec.Name] = v
	}
	return m, nil
}

// recoverIncomplete: creates roll back, deletes and restores roll forward.
func (m *Manager) recoverIncomplete(e journal.Entry) error {
	ctx := context.Background()
	switch e.Op {
	case "create_volume":
		var meta volumeMeta
		if err := json.Unmarshal(e.Data, &meta); err != nil {
			return err
		}
		if p, ok := m.st.Pools[meta.Spec.Pool]; ok {
			os.RemoveAll(volDir(p, meta.ID))
		}
		if m.opts.Cloud != nil {
			cloud.DeleteAll(ctx, m.opts.Cloud, m.cloudPrefix(meta.ID))
		}
		return m.j.Abort(e.TxID)
	case "delete_volume":
		var o opDelete
		if err := json.Unmarshal(e.Data, &o); err != nil {
			return err
		}
		if err := m.destroyData(ctx, o.Pool, o.ID); err != nil {
			return err
		}
		if err := m.j.Commit(e.TxID); err != nil {
			return err
		}
		return m.st.apply(e.Op, e.Data)
	case "restore_volume":
		var o opRestore
		if err := json.Unmarshal(e.Data, &o); err != nil {
			return err
		}
		if p, ok := m.st.Pools[o.Pool]; ok {
			os.RemoveAll(volDir(p, o.ID)) // next open restores from the bucket
		}
		return m.j.Commit(e.TxID)
	default:
		return m.j.Abort(e.TxID)
	}
}

func (m *Manager) destroyData(ctx context.Context, poolName, id string) error {
	if p, ok := m.st.Pools[poolName]; ok {
		if err := os.RemoveAll(volDir(p, id)); err != nil {
			return err
		}
	}
	if m.opts.Cloud != nil {
		return cloud.DeleteAll(ctx, m.opts.Cloud, m.cloudPrefix(id))
	}
	return nil
}

func (m *Manager) checkpointLocked() error {
	b, err := json.MarshalIndent(m.st, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(m.root, "state.json.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, filepath.Join(m.root, "state.json")); err != nil {
		return err
	}
	if err := wal.SyncDir(m.root); err != nil {
		return err
	}
	m.ops = 0
	return m.j.Truncate()
}

// exec runs a journaled operation: INTENT → side effects → COMMIT → apply.
func (m *Manager) exec(op string, payload any, sideEffect func() error) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	tx, err := m.j.Begin(op, data)
	if err != nil {
		return err
	}
	if sideEffect != nil {
		if err := sideEffect(); err != nil {
			m.j.Abort(tx)
			return err
		}
	}
	if err := m.j.Commit(tx); err != nil {
		return err
	}
	if err := m.st.apply(op, data); err != nil {
		return err
	}
	if m.ops++; m.ops >= m.opts.CheckpointEvery {
		return m.checkpointLocked()
	}
	return nil
}

func (m *Manager) newPool(p PoolSpec) *pool {
	return &pool{spec: p, limiter: qos.NewLimiter(p.QoS), copyLim: qos.NewLimiter(m.opts.CopyQoS)}
}

func (m *Manager) lsmOpts() lsm.Options {
	return lsm.Options{MemtableSize: m.opts.MemtableSize, WAL: m.opts.WAL}
}

func (m *Manager) checkOpen() error {
	if m.closed {
		return errors.New("volume: manager closed")
	}
	return nil
}

// AddPool registers a local disk (directory) as a storage pool.
func (m *Manager) AddPool(spec PoolSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkOpen(); err != nil {
		return err
	}
	if spec.Name == "" || spec.Path == "" || spec.Capacity <= 0 {
		return errors.New("volume: pool needs name, path and capacity")
	}
	if _, ok := m.st.Pools[spec.Name]; ok {
		return fmt.Errorf("volume: pool %q exists", spec.Name)
	}
	abs, err := filepath.Abs(spec.Path)
	if err != nil {
		return err
	}
	spec.Path = abs
	err = m.exec("add_pool", spec, func() error { return os.MkdirAll(filepath.Join(abs, "volumes"), 0o755) })
	if err == nil {
		m.pools[spec.Name] = m.newPool(spec)
	}
	return err
}

// Each volume reserves 2× its size in its pool: the source image and the
// target virtual disk.
func (m *Manager) allocatedLocked(pool string) int64 {
	var n int64
	for _, v := range m.st.Volumes {
		if v.Spec.Pool == pool {
			n += 2 * v.Spec.Size
		}
	}
	return n
}

func (m *Manager) reserveLocked(pool string, extra int64) error {
	p, ok := m.st.Pools[pool]
	if !ok {
		return fmt.Errorf("volume: no pool %q", pool)
	}
	if used := m.allocatedLocked(pool); used+extra > p.Capacity {
		return fmt.Errorf("volume: pool %q full (%d used + %d requested > %d)", pool, used, extra, p.Capacity)
	}
	return nil
}

// CreateVolume carves a new volume (source disk + target virtual disk) out of a pool.
func (m *Manager) CreateVolume(spec VolumeSpec) (*Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkOpen(); err != nil {
		return nil, err
	}
	if spec.BlockSize == 0 {
		spec.BlockSize = 4096
	}
	if spec.BlockSize < 512 || spec.BlockSize&(spec.BlockSize-1) != 0 {
		return nil, errors.New("volume: block size must be a power of two >= 512")
	}
	if spec.Name == "" || spec.Size <= 0 {
		return nil, errors.New("volume: name and size required")
	}
	bs := int64(spec.BlockSize)
	spec.Size = (spec.Size + bs - 1) / bs * bs
	if _, ok := m.st.Volumes[spec.Name]; ok {
		return nil, fmt.Errorf("volume: %q exists", spec.Name)
	}
	if err := m.reserveLocked(spec.Pool, 2*spec.Size); err != nil {
		return nil, err
	}
	meta := volumeMeta{ID: fmt.Sprintf("vol-%06d", m.st.NextID), Spec: spec, Created: time.Now().UTC()}
	var v *Volume
	err := m.exec("create_volume", meta, func() error {
		var err error
		v, err = m.openVolume(context.Background(), meta)
		return err
	})
	if err != nil {
		if v != nil {
			v.close(context.Background())
		}
		return nil, err
	}
	m.vols[spec.Name] = v
	return v, nil
}

func (m *Manager) Volume(name string) (*Volume, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.vols[name]
	if !ok {
		return nil, fmt.Errorf("volume: no volume %q", name)
	}
	return v, nil
}

// DeleteVolume destroys the volume locally and in the bucket.
func (m *Manager) DeleteVolume(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkOpen(); err != nil {
		return err
	}
	meta, ok := m.st.Volumes[name]
	if !ok {
		return fmt.Errorf("volume: no volume %q", name)
	}
	if v := m.vols[name]; v != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		v.close(ctx)
		cancel()
		delete(m.vols, name)
	}
	o := opDelete{Name: name, ID: meta.ID, Pool: meta.Spec.Pool}
	return m.exec("delete_volume", o, func() error { return m.destroyData(context.Background(), o.Pool, o.ID) })
}

func (m *Manager) SetQoS(name string, p qos.Policy) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkOpen(); err != nil {
		return err
	}
	v, ok := m.vols[name]
	if !ok {
		return fmt.Errorf("volume: no volume %q", name)
	}
	if err := m.exec("set_qos", opSetQoS{name, p}, nil); err != nil {
		return err
	}
	v.limiter.SetPolicy(p)
	v.meta.Spec.QoS = p
	return nil
}

// Resize grows a volume online (shrinking is refused to protect data).
func (m *Manager) Resize(name string, newSize int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkOpen(); err != nil {
		return err
	}
	meta, ok := m.st.Volumes[name]
	if !ok {
		return fmt.Errorf("volume: no volume %q", name)
	}
	bs := int64(meta.Spec.BlockSize)
	newSize = (newSize + bs - 1) / bs * bs
	if newSize < meta.Spec.Size {
		return errors.New("volume: shrinking is not supported")
	}
	if err := m.reserveLocked(meta.Spec.Pool, 2*(newSize-meta.Spec.Size)); err != nil {
		return err
	}
	return m.exec("resize_volume", opResize{name, newSize}, func() error { return m.vols[name].grow(newSize) })
}

// RestoreFromCloud discards the local copy of a volume (source + target)
// and rebuilds it from the newest verifiable manifest in the bucket.
// Writes not yet uploaded are lost; Close first pushes a final round.
func (m *Manager) RestoreFromCloud(ctx context.Context, name string) (RecoveryInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.checkOpen(); err != nil {
		return RecoveryInfo{}, err
	}
	if m.opts.Cloud == nil {
		return RecoveryInfo{}, errors.New("volume: no cloud tier configured")
	}
	meta, ok := m.st.Volumes[name]
	if !ok {
		return RecoveryInfo{}, fmt.Errorf("volume: no volume %q", name)
	}
	if v := m.vols[name]; v != nil {
		v.close(ctx)
		delete(m.vols, name)
	}
	o := opRestore{Name: name, ID: meta.ID, Pool: meta.Spec.Pool}
	err := m.exec("restore_volume", o, func() error { return os.RemoveAll(volDir(m.st.Pools[o.Pool], o.ID)) })
	if err != nil {
		return RecoveryInfo{}, err
	}
	v, err := m.openVolume(ctx, *meta)
	if err != nil {
		return RecoveryInfo{}, err
	}
	m.vols[name] = v
	return v.recovery, nil
}

type PoolStats struct {
	Name      string    `json:"name"`
	Path      string    `json:"path"`
	Capacity  int64     `json:"capacity"`
	Allocated int64     `json:"allocated"`
	DiskBytes int64     `json:"disk_bytes"`
	QoS       qos.Stats `json:"qos"`
	CopyQoS   qos.Stats `json:"copy_qos"`
}

type Stats struct {
	Pools   []PoolStats   `json:"pools"`
	Volumes []VolumeStats `json:"volumes"`
	Journal int64         `json:"journal_bytes"`
}

func diskUsage(p string) int64 {
	var n int64
	filepath.Walk(p, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			if st, ok := sysBlocks(fi); ok {
				n += st
			} else {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	var s Stats
	for _, p := range m.pools {
		s.Pools = append(s.Pools, PoolStats{
			Name: p.spec.Name, Path: p.spec.Path, Capacity: p.spec.Capacity,
			Allocated: m.allocatedLocked(p.spec.Name), DiskBytes: diskUsage(filepath.Join(p.spec.Path, "volumes")),
			QoS: p.limiter.Stats(), CopyQoS: p.copyLim.Stats(),
		})
	}
	for _, v := range m.vols {
		s.Volumes = append(s.Volumes, v.Stats())
	}
	sort.Slice(s.Pools, func(i, j int) bool { return s.Pools[i].Name < s.Pools[j].Name })
	sort.Slice(s.Volumes, func(i, j int) bool { return s.Volumes[i].Name < s.Volumes[j].Name })
	s.Journal = m.j.Size()
	return s
}

func (m *Manager) closeAll() error {
	ctx, cancel := context.WithTimeout(context.Background(), m.opts.CloseSyncTimeout)
	defer cancel()
	var first error
	for name, v := range m.vols {
		if err := v.close(ctx); err != nil && first == nil {
			first = err
		}
		delete(m.vols, name)
	}
	return first
}

// Close drains copying and uploading (bounded by CloseSyncTimeout), closes
// all volumes, checkpoints metadata and closes the journal.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	err := m.closeAll()
	if e := m.checkpointLocked(); err == nil {
		err = e
	}
	if e := m.j.Close(); err == nil {
		err = e
	}
	return err
}
