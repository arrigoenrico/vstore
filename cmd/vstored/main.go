// vstored runs the volume manager and exposes every volume to the operating
// system as block devices:
//
// ublk (local, -ublk): each selected volume becomes /dev/ublkbN, served
// through the kernel's io_uring based userspace block driver. A volume's
// target virtual disk can be exposed too, read-only (-ublk db.target).
//
// NVMe/TCP (network, default 127.0.0.1:4420): one NVMe subsystem per
// volume, <nqn-prefix>:<volume>, with namespace 1 = block IO (read-write)
// and namespace 2 = target virtual disk (read-only).
//
//	vstored -meta /var/lib/vstore -pool nvme0=/mnt/nvme0:100G -volume db=10G@nvme0:gold \
//	        -bucket-dir /srv/bucket -ublk db -ublk db.target -nvme tcp://0.0.0.0:4420
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"vstore/internal/nvmet"
	"vstore/internal/objstore"
	"vstore/internal/qos"
	"vstore/internal/ublk"
	"vstore/internal/volume"
	"vstore/internal/wal"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	mult := int64(1)
	for suf, m := range map[string]int64{"K": 1 << 10, "M": 1 << 20, "G": 1 << 30, "T": 1 << 40} {
		if strings.HasSuffix(s, suf) || strings.HasSuffix(s, suf+"B") || strings.HasSuffix(s, suf+"IB") {
			s = strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(s, "IB"), "B"), suf)
			mult = m
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("bad size %q", s)
	}
	return n * mult, nil
}

func parseQoS(s string) (qos.Policy, error) {
	switch strings.ToLower(s) {
	case "", "unlimited":
		return qos.Unlimited, nil
	case "gold":
		return qos.Gold, nil
	case "silver":
		return qos.Silver, nil
	case "bronze":
		return qos.Bronze, nil
	}
	return qos.Policy{}, fmt.Errorf("unknown QoS class %q (gold, silver, bronze, unlimited)", s)
}

func main() {
	var pools, vols, ublks multi
	meta := flag.String("meta", "/var/lib/vstore", "metadata directory (checkpoint + journal)")
	flag.Var(&pools, "pool", "add pool if missing: name=path:capacity (repeatable)")
	flag.Var(&vols, "volume", "create volume if missing: name=size@pool[:gold|silver|bronze] (repeatable)")
	var nvmeListens multi
	flag.Var(&nvmeListens, "nvme", "NVMe/TCP listen address: tcp://host:port (repeatable; default tcp://127.0.0.1:4420, \"off\" disables)")
	nqnPrefix := flag.String("nqn-prefix", "nqn.2026-11.io.vstore", "subsystem NQN prefix; volume db → <prefix>:db")
	flag.Var(&ublks, "ublk", "expose as a local ublk block device: <volume>, <volume>.target (read-only) or \"all\" (repeatable; needs root + ublk_drv)")
	ublkQueues := flag.Int("ublk-queues", 0, "ublk hardware queues per device (default min(4, CPUs))")
	ublkDepth := flag.Int("ublk-depth", 64, "ublk requests per queue")
	bucketDir := flag.String("bucket-dir", "", "use a local directory as the S3 bucket (else VSTORE_S3_* env, else no cloud tier)")
	prefix := flag.String("cloud-prefix", "vstore", "object key prefix in the bucket")
	upload := flag.Duration("upload-interval", 5*time.Second, "background upload round interval")
	syncMode := flag.String("wal-sync", "interval", "journal/WAL durability: interval (2ms group commit) or always")
	statusEvery := flag.Duration("status-every", 0, "print stats as JSON every interval (0 = off)")
	flag.Parse()
	if len(nvmeListens) == 0 {
		nvmeListens = multi{"tcp://127.0.0.1:4420"}
	}

	opts := volume.Options{
		WAL:            wal.Options{Mode: wal.SyncInterval, Interval: 2 * time.Millisecond},
		UploadInterval: *upload, CloudPrefix: *prefix,
	}
	if *syncMode == "always" {
		opts.WAL = wal.Options{Mode: wal.SyncAlways}
	}
	switch {
	case *bucketDir != "":
		fs, err := objstore.NewFS(*bucketDir)
		must(err)
		opts.Cloud = fs
		log.Printf("cloud tier: local bucket %s", *bucketDir)
	case os.Getenv("VSTORE_S3_ENDPOINT") != "":
		opts.Cloud = objstore.NewS3(objstore.S3Config{Endpoint: os.Getenv("VSTORE_S3_ENDPOINT"),
			Region: os.Getenv("VSTORE_S3_REGION"), Bucket: os.Getenv("VSTORE_S3_BUCKET"),
			AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
			SessionToken: os.Getenv("AWS_SESSION_TOKEN"), PathStyle: os.Getenv("VSTORE_S3_PATH_STYLE") == "1"})
		log.Printf("cloud tier: s3://%s", os.Getenv("VSTORE_S3_BUCKET"))
	default:
		log.Printf("cloud tier: disabled (no -bucket-dir or VSTORE_S3_ENDPOINT)")
	}

	m, err := volume.Open(*meta, opts)
	must(err)
	existing := map[string]bool{}
	for _, p := range m.Stats().Pools {
		existing[p.Name] = true
	}
	for _, p := range pools {
		name, rest, ok := strings.Cut(p, "=")
		i := strings.LastIndex(rest, ":")
		if !ok || i < 0 {
			log.Fatalf("bad -pool %q, want name=path:capacity", p)
		}
		if existing[name] {
			continue
		}
		capacity, err := parseSize(rest[i+1:])
		must(err)
		must(m.AddPool(volume.PoolSpec{Name: name, Path: rest[:i], Capacity: capacity}))
		log.Printf("pool %s added at %s (%s)", name, rest[:i], rest[i+1:])
	}
	for _, v := range vols {
		name, rest, ok := strings.Cut(v, "=")
		sizeS, poolQ, ok2 := strings.Cut(rest, "@")
		if !ok || !ok2 {
			log.Fatalf("bad -volume %q, want name=size@pool[:qos]", v)
		}
		if _, err := m.Volume(name); err == nil {
			continue
		}
		pool, class, _ := strings.Cut(poolQ, ":")
		size, err := parseSize(sizeS)
		must(err)
		pol, err := parseQoS(class)
		must(err)
		_, err = m.CreateVolume(volume.VolumeSpec{Name: name, Size: size, Pool: pool, QoS: pol})
		must(err)
		log.Printf("volume %s created (%s on %s)", name, sizeS, pool)
	}

	// --- NVMe/TCP (network) ---------------------------------------------------
	tgt := nvmet.NewTarget()
	tgt.Logf = log.Printf
	for _, name := range m.Volumes() {
		rw, ro, _ := m.Live(name)
		v, _ := m.Volume(name)
		bs := uint32(v.BlockSize())
		must(tgt.AddSubsystem(nvmet.Subsystem{NQN: *nqnPrefix + ":" + name, Model: "vstore " + name,
			Namespaces: []nvmet.Namespace{
				{ID: 1, Device: rw, BlockSize: bs, Name: name},
				{ID: 2, Device: ro, BlockSize: bs, Name: name + ".target"},
			}}))
	}
	for _, spec := range nvmeListens {
		if spec == "off" {
			continue
		}
		if !strings.HasPrefix(spec, "tcp://") {
			log.Fatalf("-nvme must be tcp://host:port, got %q", spec)
		}
		l, err := net.Listen("tcp", strings.TrimPrefix(spec, "tcp://"))
		must(err)
		log.Printf("NVMe/TCP listening on %s", l.Addr())
		go func() {
			if err := tgt.Serve(l); err != nil {
				log.Printf("nvme serve %s: %v", spec, err)
			}
		}()
		host, port, _ := net.SplitHostPort(l.Addr().String())
		for _, name := range m.Volumes() {
			log.Printf("nvme subsystem %s:%s  (ns1 rw, ns2 target ro)", *nqnPrefix, name)
		}
		log.Printf("connect with e.g.:  modprobe nvme-tcp && nvme discover -t tcp -a %s -s %s && nvme connect-all -t tcp -a %s -s %s", host, port, host, port)
	}

	// --- ublk (local block devices) ----------------------------------------
	var disks []*ublk.Disk
	var wanted []string
	for _, u := range ublks {
		if u == "all" {
			for _, n := range m.Volumes() {
				wanted = append(wanted, n, n+".target")
			}
			continue
		}
		wanted = append(wanted, u)
	}
	if len(wanted) > 0 {
		if err := ublk.Supported(); err != nil {
			log.Printf("ublk: %v; volumes stay reachable over NVMe/TCP", err)
			wanted = nil
		}
	}
	for _, w := range wanted {
		name, isTarget := strings.CutSuffix(w, ".target")
		rw, ro, err := m.Live(name)
		if err != nil {
			log.Printf("ublk %s: %v", w, err)
			continue
		}
		v, _ := m.Volume(name)
		var dev ublk.Device = rw
		if isTarget {
			dev = ro
		}
		d, err := ublk.Serve(dev, ublk.Options{Queues: *ublkQueues, Depth: *ublkDepth,
			BlockSize: uint32(v.BlockSize()), ReadOnly: isTarget, DevID: -1, Logf: log.Printf})
		if err != nil {
			log.Printf("ublk %s: %v", w, err)
			continue
		}
		disks = append(disks, d)
		log.Printf("%s → %s", w, d.BlockPath)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	var tick <-chan time.Time
	if *statusEvery > 0 {
		t := time.NewTicker(*statusEvery)
		defer t.Stop()
		tick = t.C
	}
	for running := true; running; {
		select {
		case s := <-sig:
			log.Printf("%v: shutting down", s)
			running = false
		case <-tick:
			us := map[string]ublk.Stats{}
			for _, d := range disks {
				us[d.BlockPath] = d.Stats()
			}
			b, _ := json.Marshal(map[string]any{"ublk": us, "nvme": tgt.Stats(), "volumes": m.Stats().Volumes})
			fmt.Println(string(b))
		}
	}
	// unmount filesystems on the devices before stopping vstored
	for _, d := range disks {
		if err := d.Close(); err != nil {
			log.Printf("ublk %s: %v", d.BlockPath, err)
		}
	}
	tgt.Close()
	must(m.Close()) // drains copy + final upload round
	log.Printf("stopped cleanly; metadata in %s", filepath.Clean(*meta))
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
