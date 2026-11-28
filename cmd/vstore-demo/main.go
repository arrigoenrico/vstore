// vstore-demo walks through the storage stack and its recovery protocols:
//
//	block IO → source disk (image + journal) → async copy → target virtual disk (LSM)
//	                                                     → WAL + SSTables → S3 bucket
//
// By default the bucket is a local directory with S3 semantics. To use a
// real bucket set VSTORE_S3_ENDPOINT, VSTORE_S3_REGION, VSTORE_S3_BUCKET,
// AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY (and optionally
// AWS_SESSION_TOKEN, VSTORE_S3_PATH_STYLE=1).
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"

	"vstore/internal/objstore"
	"vstore/internal/qos"
	"vstore/internal/volume"
	"vstore/internal/wal"
)

func main() {
	dir := flag.String("dir", "", "data directory (default: temp dir)")
	flag.Parse()
	if *dir == "" {
		d, err := os.MkdirTemp("", "vstore-demo-")
		must(err)
		*dir = d
	}
	var store objstore.Store
	bucketDir := filepath.Join(*dir, "s3-bucket")
	if ep := os.Getenv("VSTORE_S3_ENDPOINT"); ep != "" {
		store = objstore.NewS3(objstore.S3Config{Endpoint: ep, Region: os.Getenv("VSTORE_S3_REGION"),
			Bucket: os.Getenv("VSTORE_S3_BUCKET"), AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
			SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), SessionToken: os.Getenv("AWS_SESSION_TOKEN"),
			PathStyle: os.Getenv("VSTORE_S3_PATH_STYLE") == "1"})
		fmt.Println("bucket: s3://" + os.Getenv("VSTORE_S3_BUCKET"))
		bucketDir = ""
	} else {
		fs, err := objstore.NewFS(bucketDir)
		must(err)
		store = fs
		fmt.Println("bucket: local S3 emulator at", bucketDir)
	}
	fmt.Println("data dir:", *dir)

	opts := volume.Options{
		WAL:          wal.Options{Mode: wal.SyncInterval, Interval: 2 * time.Millisecond},
		MemtableSize: 4 << 20, JournalSegmentSize: 4 << 20,
		Cloud: store, CloudPrefix: "demo",
	}
	meta := filepath.Join(*dir, "meta")
	poolPath := filepath.Join(*dir, "nvme0")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	m, err := volume.Open(meta, opts)
	must(err)
	must(m.AddPool(volume.PoolSpec{Name: "nvme0", Path: poolPath, Capacity: 4 << 30,
		QoS: qos.Policy{IOPS: 200000, BytesPerSec: 2 << 30}}))
	v, err := m.CreateVolume(volume.VolumeSpec{Name: "db-vol", Size: 64 << 20, Pool: "nvme0", QoS: qos.Gold})
	must(err)

	// --- 1. block IO lands on the source disk
	rng := rand.New(rand.NewSource(1))
	model := make([]byte, v.Size())
	start := time.Now()
	const writes = 20000
	io(v, model, rng, writes)
	must(v.Flush())
	el := time.Since(start)
	fmt.Printf("\n[1] %d random unaligned writes + TRIMs on the source disk in %v (%.0f IOPS)\n",
		writes, el.Round(time.Millisecond), writes/el.Seconds())
	verify("source disk", v, model)

	// --- 2. journal → target virtual disk → bucket
	t0 := time.Now()
	must(v.WaitTarget(ctx))
	fmt.Printf("\n[2] async journal copy: target caught up %v after the last ack\n", time.Since(t0).Round(time.Millisecond))
	verify("target virtual disk", v.Target(), model)
	must(v.SyncCloud(ctx))
	modelA := clone(model)
	epochA := v.Stats().Cloud.Epoch
	printPipeline(v.Stats())

	// a second batch of writes and an upload round, so the bucket holds two generations
	io(v, model, rng, 3000)
	must(v.SyncCloud(ctx))
	modelB := clone(model)
	epochB := v.Stats().Cloud.Epoch
	id := v.ID()

	// --- 3. clean restart
	must(m.Close())
	m, err = volume.Open(meta, opts)
	must(err)
	v, _ = m.Volume("db-vol")
	fmt.Println("\n[3] clean restart (metadata checkpoint + journal, LSM WAL replay)")
	verify("source", v, model)

	// --- 4. source image lost
	must(m.Close())
	must(os.Remove(filepath.Join(poolPath, "volumes", id, "source", "source.img")))
	m, err = volume.Open(meta, opts)
	must(err)
	v, _ = m.Volume("db-vol")
	fmt.Printf("\n[4] source.img deleted → rebuilt from target virtual disk, %d unapplied journal records redone on top\n", v.Recovery().JournalRedone)
	verify("rebuilt source", v, model)

	// --- 5. the whole pool (local disk) lost
	must(m.Close())
	must(os.RemoveAll(poolPath))
	m, err = volume.Open(meta, opts)
	must(err)
	v, _ = m.Volume("db-vol")
	r := v.Recovery().RestoredFromCloud
	fmt.Printf("\n[5] pool directory deleted → restored from bucket: epoch %d, %d objects, %.1f MiB, all checksums + SSTable block CRCs verified\n",
		r.Epoch, r.Objects, float64(r.Bytes)/(1<<20))
	verify("restored source", v, model)
	verify("restored target", v.Target(), model)

	// --- 6. bit rot in the bucket → fall back to an older manifest
	must(m.Close())
	if bucketDir != "" {
		victim := corruptNewestOnlyObject(bucketDir, "demo/volumes/"+id)
		must(os.RemoveAll(poolPath))
		m, err = volume.Open(meta, opts)
		must(err)
		v, _ = m.Volume("db-vol")
		r = v.Recovery().RestoredFromCloud
		fmt.Printf("\n[6] flipped one byte in %s and lost the pool again\n", victim)
		for _, s := range r.Skipped {
			fmt.Println("    rejected:", tail(s))
		}
		want := modelA
		if r.Epoch >= epochB {
			want = modelB
		}
		fmt.Printf("    restored previous verified epoch %d (epochs: first batch=%d, second batch=%d)\n", r.Epoch, epochA, epochB)
		verify("fallback restore", v, want)
		must(m.Close())
	}

	if bucketDir != "" {
		n, b := bucketUsage(bucketDir)
		fmt.Printf("\n[bucket] %d objects, %.1f MiB (old manifests + unreferenced objects garbage-collected)\n", n, float64(b)/(1<<20))
	}
}

func io(v *volume.Volume, model []byte, rng *rand.Rand, n int) {
	for i := 0; i < n; i++ {
		l := 512 + rng.Intn(16<<10)
		off := rng.Int63n(v.Size() - int64(l))
		if rng.Intn(20) == 0 {
			must(v.Discard(off, int64(l)))
			clear(model[off : off+int64(l)])
			continue
		}
		buf := make([]byte, l)
		rng.Read(buf)
		_, err := v.WriteAt(buf, off)
		must(err)
		copy(model[off:], buf)
	}
}

type readerAt interface {
	ReadAt([]byte, int64) (int, error)
}

func verify(label string, r readerAt, model []byte) {
	got := make([]byte, len(model))
	_, err := r.ReadAt(got, 0)
	must(err)
	if !bytes.Equal(got, model) {
		log.Fatalf("%s: DATA MISMATCH", label)
	}
	fmt.Printf("    ✓ %s: %d MiB verified\n", label, len(model)>>20)
}

func printPipeline(s volume.VolumeStats) {
	fmt.Printf("    source:  seq=%d journal=%d segment(s) %.1f MiB (trimmed through %d)\n",
		s.Source.Seq, s.Source.Segments, float64(s.Source.JournalBytes)/(1<<20), s.Source.TrimmedThrough)
	fmt.Printf("    copy:    state=%s applied=%d copied=%.1f MiB catch-ups=%d overflows=%d\n",
		s.Copy.State, s.Copy.AppliedSeq, float64(s.Copy.CopiedBytes)/(1<<20), s.Copy.CatchUps, s.Copy.Overflows)
	e := s.Target
	fmt.Printf("    target:  LSM seq=%d flushes=%d compactions=%d, bloom skipped %d table probes\n",
		e.LastSeq, e.Flushes, e.Compactions, e.BloomNegatives)
	for l := range e.LevelTables {
		if e.LevelTables[l] > 0 {
			fmt.Printf("             L%d: %3d tables %6.1f MiB\n", l, e.LevelTables[l], float64(e.LevelBytes[l])/(1<<20))
		}
	}
	c := s.Cloud
	fmt.Printf("    cloud:   epoch=%d covers source seq %s, uploaded %d objects %.1f MiB, gc'd %d\n",
		c.Epoch, c.Meta["source_seq"], c.Objects, float64(c.Bytes)/(1<<20), c.Deleted)
}

// corruptNewestOnlyObject flips a byte in an object that the newest manifest
// references but the oldest kept one does not (bit rot / a bad upload),
// so restore must reject newer epochs and fall back.
func corruptNewestOnlyObject(bucket, prefix string) string {
	mdir := filepath.Join(bucket, filepath.FromSlash(prefix), "manifest")
	ents, err := os.ReadDir(mdir)
	must(err)
	var names []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".json") {
			names = append(names, e.Name())
		}
	}
	read := func(n string) map[string]bool {
		b, err := os.ReadFile(filepath.Join(mdir, n))
		must(err)
		set := map[string]bool{}
		for _, line := range strings.Split(string(b), "\n") {
			if i := strings.Index(line, `"key": "`); i >= 0 {
				set[strings.TrimSuffix(strings.TrimSpace(line[i+8:]), `",`)] = true
			}
		}
		return set
	}
	newest, prev := read(names[len(names)-1]), read(names[0])
	for k := range newest {
		if !prev[k] {
			p := filepath.Join(bucket, filepath.FromSlash(k))
			b, err := os.ReadFile(p)
			must(err)
			b[len(b)-7] ^= 0x40
			must(os.WriteFile(p, b, 0o644))
			return k
		}
	}
	log.Fatal("no object unique to newest manifest")
	return ""
}

func bucketUsage(dir string) (n int, b int64) {
	filepath.Walk(dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			n++
			b += fi.Size()
		}
		return nil
	})
	return
}

func clone(b []byte) []byte { return append([]byte(nil), b...) }

// tail keeps "epoch N:" plus the end of the error, where the reason is.
func tail(s string) string {
	head, rest, _ := strings.Cut(s, ": ")
	if len(rest) > 85 {
		rest = "…" + rest[len(rest)-85:]
	}
	return head + ": " + rest
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
