# vstore

vstore is a block storage engine written in Go using only the standard library. Each volume lives inside one pool (a local disk). A source disk takes the block IO and keeps a journal. That journal is copied asynchronously into a target virtual disk built on an LSM tree. The target's WAL segments and SSTables are then shipped to an S3 bucket, with checksums at every step and explicit protocols for writing and for recovery.

```
┌──────────────────────────── pool nvme0 (one local disk) ───────────────────────────┐
│                                                                                    │
│  block IO ─QoS─▶ SOURCE DISK                      async        TARGET VIRTUAL DISK │
│                  ├─ block journal (CRC32C) ───── copier ─────▶ LSM tree            │
│                  │  1 journal  2 image  3 ack    (queue +      ├─ WAL              │
│                  └─ source.img (flat image)       catch-up)    ├─ memtable         │
│                                                                └─ SSTables + bloom │
└───────────────────────────────────────────────────────────────────────┬────────────┘
                     sealed WAL segments + SSTables, SHA-256 + CRC32C   │
                                                                        ▼
               S3 bucket: data/<lineage>/*.sst|*.log  +  manifest/<epoch>.json (commit point)
```

## Packages

| Package | Role |
|---|---|
| `internal/source` | The **source disk**: a flat image file plus a segmented block journal. Each write is journaled, then applied to the image, then acknowledged. The **copier** ships journal records to the target in the background. It reads from an in-memory queue first, falls back to the on-disk journal when the queue overflows or a gap appears, and copies the whole image when the journal no longer has what the target needs. |
| `internal/volume` | The **volume manager**: pools, volumes, QoS, capacity, and journaled control-plane changes. `VDisk` is the **target virtual disk**, which stores 4 KiB blocks as LSM keys. It applies one atomic batch per copier batch, and that batch also records the source seq it reflects. |
| `internal/lsm` | The LSM tree: WAL, skiplist memtable, SSTables with block CRCs and a bloom filter, leveled compaction, and a manifest. It adds `SealAndPin` (a consistent, immutable file set to upload), `VerifyTable`, `VerifyLog` and a lineage ID. |
| `internal/cloud` | The **uploader** and **Restore**, which implement the write and recovery protocols described below. |
| `internal/objstore` | The object store interface with end-to-end checksums. It includes `FSStore` (a local directory that behaves like an S3 bucket) and `S3Store`, a dependency-free AWS SigV4 client that also works with MinIO, Ceph and R2. |
| `internal/wal`, `bloom`, `qos`, `journal` | CRC-framed log, bloom filter, token-bucket QoS, and the metadata intent/commit journal. |

## Write protocol

**Block IO to the source**, done under one lock so that journal order matches sequence order:
1. Assign `seq` and append `{seq, off, len, data}` to the journal. Each record is CRC32C-framed. TRIM writes a compact zero record.
2. Apply the write to `source.img`.
3. Acknowledge the write and hand the record to the copier, without blocking.

**Source to target:**
- The copier applies records strictly in sequence order. Each batch is one atomic LSM batch, including `m/applied = seq`.
- A journal segment is deleted only after the target has durably applied it **and** `source.img` has been fsynced.

**Target to S3**, one round at a time:
1. `SealAndPin`: close the active WAL segment and pin a consistent file set. The set is the tables plus every sealed segment not yet folded into a table. This invariant has its own test.
2. Upload every file not already in the bucket. Each upload is a PUT with `x-amz-checksum-crc32c`, a signed `x-amz-content-sha256`, and SHA-256/CRC32C metadata. A HEAD afterwards compares size and checksums. Failed uploads are retried with backoff.
3. Upload `manifest/<epoch+1>.json`, which lists every object with its size, SHA-256 and CRC32C, plus the source seq the target reflected. **This PUT is the commit point.** A crash before it leaves only orphan objects.
4. Garbage collection: keep the newest K manifests (default 3) and delete objects that none of them reference.

## Recovery protocol

This runs automatically every time a volume is opened:

| Situation | What happens |
|---|---|
| Process crash | The LSM tree replays its WAL. The source redoes its journal onto the image. The copier resumes from the target's `m/applied`. |
| `source.img` lost | The image is rebuilt from the target virtual disk, then the remaining journal is redone on top. |
| Target lost, no backup in the bucket | The target is recreated empty. The copier finds a gap in the journal and copies the full source image across. |
| Whole pool lost | **Restore from S3:** read manifests newest first, download every object, check size, SHA-256 and CRC32C against the manifest, run `VerifyTable` on every SSTable and `VerifyLog` on every WAL segment, and write each file atomically. Then rebuild the source from the target. |
| Bit rot or a bad object in the bucket | That manifest is rejected and recovery falls back to the previous verifiable epoch. The reason is recorded in `RecoveryInfo`. |

The metadata journal records intents and commits, so recovery knows what to do with half-finished operations. A half-done `create_volume` is rolled back (local files and bucket objects). A half-done `delete_volume` or `restore_volume` is rolled forward.

## How much data can be lost

| Failure | Data lost |
|---|---|
| Crash | Nothing acknowledged after `Flush()`, or with WAL `SyncAlways`. With `SyncInterval`, at most the sync interval. |
| Pool lost | Writes since the last committed upload round. `SyncCloud()` gives an explicit "everything is in S3" point, and `UploadInterval` sets how often rounds run in the background. |

## Block devices visible to the OS

`cmd/vstored` exposes volumes as block devices two ways: **ublk** for local `/dev/ublkbN` devices, and **NVMe/TCP** for remote hosts and VMs.

### NVMe/TCP (`internal/nvmet`)

Each volume is its own NVMe subsystem, named `<nqn-prefix>:<volume>`, with two namespaces:

| Namespace | Access | Backed by |
|---|---|---|
| `1` | read-write | Block IO path: QoS, then source disk (journal + image) |
| `2` | read-only (write-protected attribute set) | The target virtual disk (LSM tree), which trails namespace 1 by the async copy |

```bash
sudo vstored -meta /var/lib/vstore -pool nvme0=/mnt/nvme0:100G -volume db=10G@nvme0:gold \
             -bucket-dir /srv/bucket -nvme tcp://0.0.0.0:4420

sudo modprobe nvme-tcp
sudo nvme discover    -t tcp -a 10.0.0.5 -s 4420             # lists every volume
sudo nvme connect     -t tcp -a 10.0.0.5 -s 4420 -n nqn.2026-11.io.vstore:db
lsblk                                                        # nvme1n1 (rw), nvme1n2 (ro)
sudo nvme connect-all -t tcp -a 10.0.0.5 -s 4420 --hdr-digest --data-digest   # CRC32C on the wire
```

**What the target implements:**
- **Transport:** ICReq/ICResp, command and response capsules, in-capsule data up to 8 KiB, the R2T → H2CData flow for larger writes, C2HData, TermReq, and optional CRC32C header and data digests.
- **Fabrics:** Connect with the dynamic controller model, property get/set (CAP, VS, CC, CSTS), Disconnect, keep-alive with timeout teardown, and normal shutdown (which flushes the volumes).
- **Admin:** Identify (controller, namespace, active namespace list, namespace descriptors with EUI-64, NGUID, UUID and CSI), Get Log Page (error, SMART, firmware, ANA, discovery), features, async events and Abort.
- **IO:** Read, Write with FUA, Flush (including broadcast), Write Zeroes and Dataset Management deallocate. Max transfer is 1 MiB, with 64 IO queues of depth 128.
- **Discovery controller:** `nvme discover` and `connect-all` work against it.
- **ANA:** `Target.SetANAState` reports a namespace group as optimized, inaccessible and so on, and sends an ANA-change notice. Namespace IDs (NGUID, UUID) are derived from the NQN, so they stay the same across restarts and across targets. A host can therefore treat two vstore targets serving the same volume as two paths of one multipath device. That is the hook for failing over to a standby.

**`cmd/vstore-nvme`** is a userspace NVMe/TCP host for machines without the kernel module: `discover`, `info`, `verify` and `bench`. Its connection setup performs the same steps and validity checks as the Linux `nvme-tcp` driver.

**What has been verified:**
- **Conformance tests** (`internal/nvmet/nvmet_test.go`): bring-up with the Linux checks, mixed in-capsule and R2T IO on 4 queues with and without digests, a deliberately corrupted data digest (only that command fails, retryably), error statuses, discovery, ANA notices and path errors, keep-alive teardown, shutdown, and a malformed PDU answered with TermReq.
- **Against a live vstored**, with the CLI in a separate process:
  - Discovery, both namespaces, the write-protected namespace, and namespace 2 catching up with namespace 1.
  - The traffic was captured and decoded with **Wireshark's NVMe/TCP decoder**. It found no malformed PDUs and checked all 355 header and 108 data digests as good.
- **Not verified:** the Linux kernel host (`nvme connect`). The build sandbox has no `nvme-tcp` module.

### ublk: local block devices (`internal/ublk`, `internal/uring`)

On the host that runs vstored, volumes are exposed through **ublk**, the Linux userspace block driver built on io_uring (Linux 6.0 or later; 6.5 or later for ioctl-encoded commands, which are detected automatically). There is no socket in the data path. The kernel hands each request to vstored through shared memory and io_uring, and copies the data to and from per-request buffers.

```bash
sudo modprobe ublk_drv
sudo vstored ... -ublk db -ublk db.target        # or: -ublk all
#   db        → /dev/ublkb0  read-write (block IO path)
#   db.target → /dev/ublkb1  read-only  (target virtual disk)
sudo mkfs.ext4 /dev/ublkb0 && sudo mount /dev/ublkb0 /mnt/db
```

How it works:
- **One device per volume.** `ADD_DEV`, then `SET_PARAMS` (logical block size taken from the volume, volatile cache with FUA, and discard / write-zeroes when the volume is writable), then the queues are started, then `START_DEV`.
- **Per queue.** A goroutine is **locked to its OS thread**, because ublk ties a queue to the task that issues its commands. It owns an io_uring and a read-only mapping of the request descriptors, and per-request buffers mapped lazily. It sends `FETCH_REQ` for every request slot, then loops: serve the request against the volume, answer with `COMMIT_AND_FETCH_REQ`, and batch the answers into one io_uring call.
- **Requests handled:** READ, WRITE (with FUA turned into a flush), FLUSH, DISCARD and WRITE_ZEROES (both turned into a volume TRIM). Errors are returned as negative errno values, for example `-EROFS` for writes to a read-only target.
- **Shutdown.** `STOP_DEV` makes the kernel abort every waiting request slot, the queue threads exit, then the device is deleted. vstored does this on SIGTERM before it closes the volumes. Unmount any filesystem first.
- **Without the module**, vstored logs why ublk is unavailable and keeps serving NVMe/TCP.

The io_uring layer (`internal/uring`) is a dependency-free binding using raw syscalls. It supports 128-byte SQEs, which ublk control commands need.

**What has been verified:**
- **io_uring:** tested against the real kernel (NOP on both ring formats, ring wrap-around, batched file reads and writes, queue-full handling).
- **ublk commands:** every opcode is checked against the values from the kernel's `ublk_cmd.h`, and the structure layouts are tested.
- **The queue loop:** driven by a simulated ublk kernel through 300 mixed requests. That run checks the FETCH-then-COMMIT order, buffer addresses, results, data contents, read-only enforcement and abort handling.

**Not verified:** a real `/dev/ublkbN`. The build sandbox has no `ublk_drv` module.

## Run

```bash
go test -race ./...
go run ./cmd/vstore-demo          # local S3 emulator
VSTORE_S3_ENDPOINT=https://s3.eu-central-1.amazonaws.com VSTORE_S3_REGION=eu-central-1 \
VSTORE_S3_BUCKET=my-bucket AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... go run ./cmd/vstore-demo
```

```go
bucket := objstore.NewS3(objstore.S3Config{Endpoint: "...", Region: "...", Bucket: "...", AccessKey: "...", SecretKey: "..."})
m, _ := volume.Open("/var/lib/vstore", volume.Options{Cloud: bucket, CloudPrefix: "cluster1", UploadInterval: 5 * time.Second})
m.AddPool(volume.PoolSpec{Name: "nvme0", Path: "/mnt/nvme0", Capacity: 1 << 40})
v, _ := m.CreateVolume(volume.VolumeSpec{Name: "db", Size: 10 << 30, Pool: "nvme0", QoS: qos.Gold})
v.WriteAt(buf, off)      // acknowledged once it is in the source journal
v.SyncCloud(ctx)         // barrier: everything acknowledged so far is committed in S3
```

## Limits and next steps
- A volume reserves 2× its size in the pool: one copy for the source image and one for the target.
- The open WAL segment is uploaded only when a round seals it, so the bucket's lag is set by `UploadInterval`.
- Large objects are uploaded with a single PUT. Very large SSTables would need multipart upload (S3 caps a single PUT at 5 GiB).
- `S3Store` has been tested against the AWS SigV4 reference vector and a fake S3 server, but not yet against a live bucket.
