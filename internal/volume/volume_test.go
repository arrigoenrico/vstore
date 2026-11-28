package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"vstore/internal/journal"
	"vstore/internal/objstore"
	"vstore/internal/qos"
	"vstore/internal/wal"
)

type env struct {
	root   string
	bucket *objstore.FSStore
	opts   Options
}

func newEnv(t *testing.T, withCloud bool) *env {
	root := t.TempDir()
	e := &env{root: root, opts: Options{
		WAL: wal.Options{Mode: wal.SyncInterval, Interval: time.Millisecond}, MemtableSize: 256 << 10,
		JournalSegmentSize: 256 << 10,
	}}
	if withCloud {
		e.bucket, _ = objstore.NewFS(filepath.Join(root, "bucket"))
		e.opts.Cloud, e.opts.CloudPrefix = e.bucket, "cluster1"
	}
	return e
}

func (e *env) open(t *testing.T) *Manager {
	t.Helper()
	m, err := Open(filepath.Join(e.root, "meta"), e.opts)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func (e *env) setup(t *testing.T) *Manager {
	m := e.open(t)
	if err := m.AddPool(PoolSpec{Name: "nvme0", Path: filepath.Join(e.root, "nvme0"), Capacity: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	return m
}

func randomIO(t *testing.T, v *Volume, model []byte, n int, seed int64) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	for i := 0; i < n; i++ {
		l := 1 + rng.Intn(12000)
		off := rng.Int63n(v.Size() - int64(l))
		if rng.Intn(10) == 0 {
			if err := v.Discard(off, int64(l)); err != nil {
				t.Fatal(err)
			}
			clear(model[off : off+int64(l)])
			continue
		}
		b := make([]byte, l)
		rng.Read(b)
		if _, err := v.WriteAt(b, off); err != nil {
			t.Fatal(err)
		}
		copy(model[off:], b)
	}
}

type readerAt interface {
	ReadAt([]byte, int64) (int, error)
}

func same(t *testing.T, what string, r readerAt, model []byte) {
	t.Helper()
	b := make([]byte, len(model))
	if _, err := r.ReadAt(b, 0); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if !bytes.Equal(b, model) {
		t.Fatalf("%s: data mismatch", what)
	}
}

func ctx10(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestPipelineSourceTargetCloud(t *testing.T) {
	e := newEnv(t, true)
	m := e.setup(t)
	defer m.Close()
	v, err := m.CreateVolume(VolumeSpec{Name: "db", Size: 4 << 20, Pool: "nvme0"})
	if err != nil {
		t.Fatal(err)
	}
	model := make([]byte, v.Size())
	randomIO(t, v, model, 2000, 1)
	same(t, "source", v, model)
	ctx := ctx10(t)
	if err := v.WaitTarget(ctx); err != nil {
		t.Fatal(err)
	}
	same(t, "target", v.Target(), model)
	if err := v.SyncCloud(ctx); err != nil {
		t.Fatal(err)
	}
	st := v.Stats()
	if st.Cloud.Epoch == 0 || st.Cloud.Meta["source_seq"] != strconv.FormatUint(st.Source.Seq, 10) {
		t.Fatalf("cloud does not cover the source: %+v / seq %d", st.Cloud, st.Source.Seq)
	}
	if st.Copy.LagRecords != 0 || st.Target.LastSeq == 0 {
		t.Fatalf("copy %+v", st.Copy)
	}
}

func TestLostSourceImageRebuiltFromTargetPlusJournal(t *testing.T) {
	e := newEnv(t, false)
	m := e.setup(t)
	v, _ := m.CreateVolume(VolumeSpec{Name: "v", Size: 2 << 20, Pool: "nvme0"})
	model := make([]byte, v.Size())
	randomIO(t, v, model, 800, 2)
	id := v.ID()
	m.Close()

	os.Remove(filepath.Join(e.root, "nvme0", "volumes", id, "source", "source.img"))
	m = e.open(t)
	defer m.Close()
	v, _ = m.Volume("v")
	if !v.Recovery().SourceRebuilt {
		t.Fatal("expected rebuild")
	}
	same(t, "rebuilt source", v, model)
}

func TestLostTargetResyncsFromSource(t *testing.T) {
	e := newEnv(t, false) // no cloud: the target must be rebuilt from the source
	m := e.setup(t)
	v, _ := m.CreateVolume(VolumeSpec{Name: "v", Size: 2 << 20, Pool: "nvme0"})
	model := make([]byte, v.Size())
	randomIO(t, v, model, 800, 3)
	id := v.ID()
	m.Close()

	os.RemoveAll(filepath.Join(e.root, "nvme0", "volumes", id, "target"))
	m = e.open(t)
	defer m.Close()
	v, _ = m.Volume("v")
	if err := v.WaitTarget(ctx10(t)); err != nil {
		t.Fatal(err)
	}
	same(t, "target", v.Target(), model)
	if v.Stats().Copy.FullSyncs == 0 {
		t.Fatal("expected a full sync (journal was trimmed)")
	}
}

func TestWholePoolLostRestoresFromBucket(t *testing.T) {
	e := newEnv(t, true)
	m := e.setup(t)
	v, _ := m.CreateVolume(VolumeSpec{Name: "v", Size: 4 << 20, Pool: "nvme0"})
	model := make([]byte, v.Size())
	randomIO(t, v, model, 1500, 4)
	if err := v.SyncCloud(ctx10(t)); err != nil {
		t.Fatal(err)
	}
	m.Close()

	os.RemoveAll(filepath.Join(e.root, "nvme0")) // the local disk is gone
	m = e.open(t)
	defer m.Close()
	v, _ = m.Volume("v")
	rec := v.Recovery()
	if rec.RestoredFromCloud == nil || !rec.SourceRebuilt {
		t.Fatalf("expected cloud restore + source rebuild: %+v", rec)
	}
	same(t, "restored source", v, model)
	same(t, "restored target", v.Target(), model)
	// and the volume keeps working
	randomIO(t, v, model, 200, 5)
	v.WaitTarget(ctx10(t))
	same(t, "target after new writes", v.Target(), model)
}

func TestRestoreFromCloudAPI(t *testing.T) {
	e := newEnv(t, true)
	m := e.setup(t)
	defer m.Close()
	v, _ := m.CreateVolume(VolumeSpec{Name: "v", Size: 2 << 20, Pool: "nvme0"})
	model := make([]byte, v.Size())
	randomIO(t, v, model, 600, 6)
	rec, err := m.RestoreFromCloud(ctx10(t), "v") // close pushes a final upload round
	if err != nil {
		t.Fatal(err)
	}
	if rec.RestoredFromCloud == nil {
		t.Fatal("not restored from cloud")
	}
	v, _ = m.Volume("v")
	same(t, "after restore", v, model)
}

func TestJournalRollsBackIncompleteCreate(t *testing.T) {
	e := newEnv(t, false)
	m := e.setup(t)
	m.Close()
	j, _ := journal.Open(filepath.Join(e.root, "meta", "journal.log"))
	meta := volumeMeta{ID: "vol-999999", Spec: VolumeSpec{Name: "ghost", Size: 1 << 20, BlockSize: 4096, Pool: "nvme0"}}
	data, _ := json.Marshal(meta)
	j.Begin("create_volume", data)
	j.Close()
	ghost := filepath.Join(e.root, "nvme0", "volumes", "vol-999999")
	os.MkdirAll(ghost, 0o755)

	m = e.open(t)
	defer m.Close()
	if _, err := m.Volume("ghost"); err == nil {
		t.Fatal("incomplete create became visible")
	}
	if _, err := os.Stat(ghost); !os.IsNotExist(err) {
		t.Fatal("partial volume directory not cleaned up")
	}
}

func TestCapacityQoSResizeDelete(t *testing.T) {
	e := newEnv(t, true)
	m := e.setup(t)
	defer m.Close()
	if _, err := m.CreateVolume(VolumeSpec{Name: "big", Size: 600 << 20, Pool: "nvme0"}); err == nil {
		t.Fatal("over-allocation allowed (source + target = 2x)")
	}
	v, err := m.CreateVolume(VolumeSpec{Name: "slow", Size: 1 << 20, Pool: "nvme0",
		QoS: qos.Policy{IOPS: 100, BurstIOPS: 1}})
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4096)
	start := time.Now()
	for i := 0; i < 21; i++ {
		v.ReadAt(buf, 0)
	}
	if el := time.Since(start); el < 180*time.Millisecond {
		t.Fatalf("QoS not applied: %v", el)
	}
	m.SetQoS("slow", qos.Unlimited)
	if err := m.Resize("slow", 2<<20); err != nil || v.Size() != 2<<20 {
		t.Fatalf("resize: %v", err)
	}
	if _, err := v.WriteAt([]byte("tail"), (2<<20)-4); err != nil {
		t.Fatal(err)
	}
	v.SyncCloud(ctx10(t))
	if err := m.DeleteVolume("slow"); err != nil {
		t.Fatal(err)
	}
	objs, _ := e.bucket.List(context.Background(), "cluster1/volumes/"+v.ID())
	if len(objs) != 0 {
		t.Fatalf("%d objects left in bucket after delete", len(objs))
	}
}
