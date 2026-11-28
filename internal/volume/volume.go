package volume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"

	"vstore/internal/cloud"
	"vstore/internal/lsm"
	"vstore/internal/qos"
	"vstore/internal/source"
)

// Volume is one block device as seen by clients. Inside its pool it is:
//
//	block IO ─QoS─▶ source disk (image + journal) ─async copy─▶ target VDisk (LSM)
//	                                                              │
//	                                  sealed WAL + SSTables ──────┴──▶ S3 bucket
type Volume struct {
	meta    volumeMeta
	src     *source.Disk
	tgt     *VDisk
	copier  *source.Copier
	up      *cloud.Uploader
	limiter *qos.Limiter
	poolLim *qos.Limiter
	closed  atomic.Bool

	readOps, writeOps, readB, writeB atomic.Uint64
	recovery                         RecoveryInfo
}

// RecoveryInfo records what the open-time recovery protocol had to do.
type RecoveryInfo struct {
	RestoredFromCloud *cloud.RestoreResult `json:"restored_from_cloud,omitempty"`
	SourceRebuilt     bool                 `json:"source_rebuilt_from_target"`
	JournalRedone     int                  `json:"journal_records_redone"`
}

func (v *Volume) Name() string           { return v.meta.Spec.Name }
func (v *Volume) ID() string             { return v.meta.ID }
func (v *Volume) Size() int64            { return v.src.Size() }
func (v *Volume) BlockSize() int         { return v.meta.Spec.BlockSize }
func (v *Volume) Target() *VDisk         { return v.tgt }
func (v *Volume) Recovery() RecoveryInfo { return v.recovery }

func (v *Volume) ReadAt(p []byte, off int64) (int, error) {
	return v.ReadAtContext(context.Background(), p, off)
}

func (v *Volume) WriteAt(p []byte, off int64) (int, error) {
	return v.WriteAtContext(context.Background(), p, off)
}

func (v *Volume) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if v.closed.Load() {
		return 0, ErrClosed
	}
	if err := qos.WaitAll(ctx, len(p), v.limiter, v.poolLim); err != nil {
		return 0, err
	}
	n, err := v.src.ReadAt(p, off)
	if err == nil || err == io.EOF {
		v.readOps.Add(1)
		v.readB.Add(uint64(n))
	}
	return n, err
}

// WriteAtContext journals and applies the write on the source disk and
// acknowledges; the target and the cloud receive it asynchronously.
func (v *Volume) WriteAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	if v.closed.Load() {
		return 0, ErrClosed
	}
	if off < 0 || off+int64(len(p)) > v.src.Size() {
		return 0, ErrOutOfRange
	}
	if err := qos.WaitAll(ctx, len(p), v.limiter, v.poolLim); err != nil {
		return 0, err
	}
	n, err := v.src.WriteAt(p, off)
	if err == nil {
		v.writeOps.Add(1)
		v.writeB.Add(uint64(n))
	}
	return n, err
}

// Discard (TRIM/UNMAP) zero-fills a range with one compact journal record;
// on the target, whole blocks become tombstones.
func (v *Volume) Discard(off, length int64) error {
	if v.closed.Load() {
		return ErrClosed
	}
	if err := qos.WaitAll(context.Background(), 0, v.limiter, v.poolLim); err != nil {
		return err
	}
	return v.src.WriteZeroes(off, length)
}

// Flush makes all acknowledged writes durable in the source journal.
func (v *Volume) Flush() error {
	if v.closed.Load() {
		return ErrClosed
	}
	return v.src.Sync()
}

// WaitTarget blocks until the target virtual disk has every acknowledged write.
func (v *Volume) WaitTarget(ctx context.Context) error { return v.copier.WaitForSync(ctx) }

// SyncCloud blocks until every acknowledged write is in the bucket
// (target caught up, then one committed upload round).
func (v *Volume) SyncCloud(ctx context.Context) error {
	if v.up == nil {
		return errors.New("volume: no cloud tier configured")
	}
	if err := v.WaitTarget(ctx); err != nil {
		return err
	}
	return v.up.Sync(ctx)
}

type VolumeStats struct {
	Name       string              `json:"name"`
	ID         string              `json:"id"`
	Pool       string              `json:"pool"`
	Size       int64               `json:"size"`
	BlockSize  int                 `json:"block_size"`
	ReadOps    uint64              `json:"read_ops"`
	WriteOps   uint64              `json:"write_ops"`
	ReadBytes  uint64              `json:"read_bytes"`
	WriteBytes uint64              `json:"write_bytes"`
	QoS        qos.Stats           `json:"qos"`
	Source     source.Stats        `json:"source"`
	Copy       source.CopierStatus `json:"copy"`
	Target     lsm.Stats           `json:"target_engine"`
	Cloud      *cloud.Status       `json:"cloud,omitempty"`
	Recovery   RecoveryInfo        `json:"recovery"`
}

func (v *Volume) Stats() VolumeStats {
	s := VolumeStats{Name: v.meta.Spec.Name, ID: v.meta.ID, Pool: v.meta.Spec.Pool,
		Size: v.src.Size(), BlockSize: v.meta.Spec.BlockSize,
		ReadOps: v.readOps.Load(), WriteOps: v.writeOps.Load(), ReadBytes: v.readB.Load(), WriteBytes: v.writeB.Load(),
		QoS: v.limiter.Stats(), Source: v.src.Stats(), Copy: v.copier.Status(), Target: v.tgt.Engine(),
		Recovery: v.recovery}
	if v.up != nil {
		c := v.up.Status()
		s.Cloud = &c
	}
	return s
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

func (m *Manager) cloudPrefix(id string) string {
	if m.opts.CloudPrefix == "" {
		return "volumes/" + id
	}
	return m.opts.CloudPrefix + "/volumes/" + id
}

// openVolume runs the recovery protocol and starts the data pipeline:
//
//  1. target missing + bucket has a manifest → restore target from cloud
//  2. open target LSM (replays its WAL)
//  3. open source: image missing → rebuild from target; redo journal
//  4. copier catches up from the journal (or full-syncs on a gap)
//  5. uploader resumes from the newest manifest
func (m *Manager) openVolume(ctx context.Context, meta volumeMeta) (*Volume, error) {
	p, ok := m.pools[meta.Spec.Pool]
	if !ok {
		return nil, fmt.Errorf("volume %s: pool %q missing", meta.Spec.Name, meta.Spec.Pool)
	}
	base := volDir(p.spec, meta.ID)
	tdir, sdir := filepath.Join(base, "target"), filepath.Join(base, "source")
	v := &Volume{meta: meta, limiter: qos.NewLimiter(meta.Spec.QoS), poolLim: p.limiter}

	if !exists(filepath.Join(tdir, "MANIFEST")) && m.opts.Cloud != nil {
		res, err := cloud.Restore(ctx, m.opts.Cloud, m.cloudPrefix(meta.ID), tdir, 3)
		switch {
		case err == nil:
			v.recovery.RestoredFromCloud = res
		case !errors.Is(err, cloud.ErrNoBackup):
			return nil, fmt.Errorf("volume %s: restore from cloud: %w", meta.Spec.Name, err)
		}
	}
	tgt, err := openVDisk(tdir, meta.Spec.Size, meta.Spec.BlockSize, m.lsmOpts())
	if err != nil {
		return nil, err
	}
	src, err := source.Open(sdir, meta.Spec.Size, source.Options{
		WAL: m.opts.WAL, SegmentSize: m.opts.JournalSegmentSize, BaseSeq: tgt.AppliedSeq(),
		Rebuild: tgt.writeImage,
	})
	if err != nil {
		tgt.close()
		return nil, err
	}
	v.src, v.tgt = src, tgt
	st := src.Stats()
	v.recovery.SourceRebuilt, v.recovery.JournalRedone = st.Rebuilt, st.RedoneOnOpen
	v.copier = source.NewCopier(src, tgt, source.CopierConfig{QueueDepth: m.opts.CopyQueueDepth, Limiter: p.copyLim})
	if m.opts.Cloud != nil {
		v.up, err = cloud.NewUploader(ctx, tgt.db, cloud.Config{
			Store: m.opts.Cloud, Prefix: m.cloudPrefix(meta.ID), Interval: m.opts.UploadInterval,
			Limiter: m.uploadLim,
			Meta: func() map[string]string {
				return map[string]string{"volume": meta.Spec.Name, "source_seq": strconv.FormatUint(tgt.AppliedSeq(), 10)}
			},
		})
		if err != nil {
			v.copier.Stop()
			src.Close()
			tgt.close()
			return nil, err
		}
	}
	return v, nil
}

// close fences IO, drains the copier and pushes a final cloud round
// (bounded by ctx), then closes everything.
func (v *Volume) close(ctx context.Context) error {
	if !v.closed.CompareAndSwap(false, true) {
		return nil
	}
	_ = v.copier.WaitForSync(ctx) // best effort; the journal keeps the rest
	v.copier.Stop()
	if v.up != nil {
		_ = v.up.Sync(ctx)
		v.up.Stop()
	}
	err := v.src.Close()
	if e := v.tgt.close(); err == nil {
		err = e
	}
	return err
}

func (v *Volume) grow(size int64) error {
	if err := v.src.Grow(size); err != nil {
		return err
	}
	v.tgt.size.Store(size)
	v.meta.Spec.Size = size
	return nil
}
