// vstore-nvme is a userspace NVMe/TCP client for checking and exercising a
// target without the kernel nvme-tcp module:
//
//	vstore-nvme discover -a 127.0.0.1:4420
//	vstore-nvme info     -a 127.0.0.1:4420 -n nqn.2026-11.io.vstore:db
//	vstore-nvme verify   -a 127.0.0.1:4420 -n nqn.2026-11.io.vstore:db [-digest]
//	vstore-nvme bench    -a 127.0.0.1:4420 -n nqn.2026-11.io.vstore:db -qd 32 -t 5s
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"vstore/internal/nvmet"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: vstore-nvme discover|info|verify|bench [flags]")
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	addr := fs.String("a", "127.0.0.1:4420", "target address")
	nqn := fs.String("n", "", "subsystem NQN")
	digest := fs.Bool("digest", false, "enable header + data digests (CRC32C)")
	qd := fs.Int("qd", 32, "bench: outstanding IOs")
	dur := fs.Duration("t", 5*time.Second, "bench: duration")
	bsz := fs.Int("bs", 4096, "bench: IO size in bytes")
	write := fs.Bool("w", false, "bench: writes instead of reads")
	seq := fs.Bool("seq", false, "bench: sequential offsets (like qemu-img bench) instead of random")
	wait := fs.Duration("wait-target", 10*time.Second, "verify: how long to wait for namespace 2 (async copy)")
	fs.Parse(os.Args[2:])
	o := nvmet.HostOptions{HeaderDigest: *digest, DataDigest: *digest, KATO: 5 * time.Second, IOQueues: 4}
	ctx := context.Background()

	switch cmd {
	case "discover":
		ents, err := nvmet.Discover(ctx, *addr, o)
		must(err)
		for i, e := range ents {
			fmt.Printf("=====Discovery Log Entry %d======\ntrtype:  tcp\nsubtype: nvme subsystem\nportid:  %d\ntrsvcid: %s\nsubnqn:  %s\ntraddr:  %s\n",
				i, e.PortID, e.TrSvcID, e.SubNQN, e.TrAddr)
		}
	case "info":
		h := connect(ctx, *addr, *nqn, o)
		defer h.Shutdown(ctx)
		c := h.Ctrl
		fmt.Printf("controller %d  model=%q serial=%s fw=%s nvme=%d.%d mdts=%dKiB cmic=%#x ioccsz=%dB\n",
			c.CNTLID, c.Model, c.Serial, c.Firmware, c.Version>>16, c.Version>>8&0xFF, 4<<c.MDTS, c.CMIC, c.IOCCSZ*16)
		st, _, err := h.ANAState(ctx)
		must(err)
		fmt.Printf("ANA group 1: %s\n", map[nvmet.ANAState]string{1: "optimized", 2: "non-optimized", 3: "inaccessible", 4: "persistent-loss", 15: "change"}[st])
		nss, err := h.Namespaces(ctx)
		must(err)
		for _, n := range nss {
			ro := "rw"
			if n.WriteProtect {
				ro = "ro"
			}
			fmt.Printf("ns %d  %s  %d x %d B = %.1f MiB  nguid=%x\n", n.ID, ro, n.Blocks, n.BlockSize,
				float64(n.Blocks*uint64(n.BlockSize))/(1<<20), n.NGUID)
		}
	case "verify":
		h := connect(ctx, *addr, *nqn, o)
		defer h.Shutdown(ctx)
		nss, err := h.Namespaces(ctx)
		must(err)
		ns := nss[0]
		bs := int(ns.BlockSize)
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		type ext struct {
			lba  uint64
			data []byte
		}
		var exts []ext
		for i := 0; i < 64; i++ {
			nlb := []int{1, 3, 16, 256}[i%4] // in-capsule and R2T paths
			lba := uint64(i) * 512
			if lba+uint64(nlb) > ns.Blocks {
				break
			}
			d := make([]byte, nlb*bs)
			rng.Read(d)
			must(h.Write(ctx, ns.ID, lba, d, bs, i%8 == 0))
			exts = append(exts, ext{lba, d})
		}
		must(h.Flush(ctx, ns.ID))
		for _, e := range exts {
			got, err := h.Read(ctx, ns.ID, e.lba, uint32(len(e.data)/bs), bs)
			must(err)
			if !bytes.Equal(got, e.data) {
				log.Fatalf("ns %d: mismatch at lba %d", ns.ID, e.lba)
			}
		}
		fmt.Printf("ns %d: %d extents written (FUA on some), flushed, read back OK\n", ns.ID, len(exts))
		if len(nss) > 1 && nss[1].WriteProtect {
			deadline := time.Now().Add(*wait)
			for {
				ok := true
				for _, e := range exts {
					got, err := h.Read(ctx, nss[1].ID, e.lba, uint32(len(e.data)/bs), bs)
					must(err)
					ok = ok && bytes.Equal(got, e.data)
				}
				if ok {
					fmt.Printf("ns %d (target, read-only): same data after async copy\n", nss[1].ID)
					break
				}
				if time.Now().After(deadline) {
					log.Fatalf("ns %d did not converge within %v", nss[1].ID, *wait)
				}
				time.Sleep(100 * time.Millisecond)
			}
			err := h.Write(ctx, nss[1].ID, 0, make([]byte, bs), bs, false)
			fmt.Printf("ns %d: write rejected as expected: %v\n", nss[1].ID, err)
		}
	case "bench":
		h := connect(ctx, *addr, *nqn, o)
		defer h.Shutdown(ctx)
		nss, err := h.Namespaces(ctx)
		must(err)
		ns := nss[0]
		bs := int(ns.BlockSize)
		nlb := uint32(max(*bsz/bs, 1))
		var ops, errs, cursor atomic.Uint64
		stop := time.Now().Add(*dur)
		var wg sync.WaitGroup
		for i := 0; i < *qd; i++ {
			wg.Add(1)
			go func(seed int64) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(seed))
				buf := make([]byte, int(nlb)*bs)
				rng.Read(buf)
				for time.Now().Before(stop) {
					lba := uint64(rng.Int63n(int64(ns.Blocks - uint64(nlb))))
					if *seq {
						lba = (cursor.Add(uint64(nlb)) - uint64(nlb)) % (ns.Blocks - uint64(nlb))
					}
					var err error
					if *write {
						err = h.Write(ctx, ns.ID, lba, buf, bs, false)
					} else {
						_, err = h.Read(ctx, ns.ID, lba, nlb, bs)
					}
					if err != nil {
						errs.Add(1)
					}
					ops.Add(1)
				}
			}(int64(i))
		}
		wg.Wait()
		n := ops.Load()
		kind := "read"
		if *write {
			kind = "write"
		}
		fmt.Printf("%s %d B, QD %d: %.0f IOPS, %.1f MiB/s, %d errors\n", kind, int(nlb)*bs, *qd,
			float64(n)/dur.Seconds(), float64(n)*float64(int(nlb)*bs)/dur.Seconds()/(1<<20), errs.Load())
	default:
		log.Fatalf("unknown command %q", cmd)
	}
}

func connect(ctx context.Context, addr, nqn string, o nvmet.HostOptions) *nvmet.Host {
	if nqn == "" {
		log.Fatal("-n <subsystem NQN> is required")
	}
	h, err := nvmet.Connect(ctx, addr, nqn, o)
	must(err)
	return h
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
