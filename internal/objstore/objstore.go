// Package objstore is a minimal S3-style object store abstraction with
// end-to-end checksumming. Every object carries a SHA-256 and a CRC32C:
//
//   - Put sends both; the store must reject the object if the body does not
//     match (S3: x-amz-checksum-crc32c → BadDigest; x-amz-content-sha256).
//   - Get re-verifies the body against the stored checksums, so bit rot or a
//     truncated transfer is detected instead of returned.
//   - PutVerified adds retries with backoff and a read-after-write HEAD check.
package objstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"time"
)

var (
	ErrNotFound = errors.New("objstore: object not found")
	ErrChecksum = errors.New("objstore: checksum mismatch")
	castagnoli  = crc32.MakeTable(crc32.Castagnoli)
)

// Checksum identifies object content.
type Checksum struct {
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	CRC32C uint32 `json:"crc32c"`
}

func Sum(b []byte) Checksum {
	h := sha256.Sum256(b)
	return Checksum{Size: int64(len(b)), SHA256: hex.EncodeToString(h[:]), CRC32C: crc32.Checksum(b, castagnoli)}
}

// Verify checks b against c. Empty fields in c are not checked.
func (c Checksum) Verify(b []byte) error {
	got := Sum(b)
	if got.Size != c.Size || (c.SHA256 != "" && got.SHA256 != c.SHA256) || (c.CRC32C != 0 && got.CRC32C != c.CRC32C) {
		return fmt.Errorf("%w: want size=%d sha256=%.12s crc=%08x, got size=%d sha256=%.12s crc=%08x",
			ErrChecksum, c.Size, c.SHA256, c.CRC32C, got.Size, got.SHA256, got.CRC32C)
	}
	return nil
}

// Info describes a stored object.
type Info struct {
	Key string
	Checksum
}

type Store interface {
	// Put stores data under key; the store must reject it if data does not match sum.
	Put(ctx context.Context, key string, data []byte, sum Checksum) error
	// Get returns the object, verified against its stored checksums.
	Get(ctx context.Context, key string) ([]byte, Info, error)
	Head(ctx context.Context, key string) (Info, error)
	// List returns objects whose key starts with prefix (Checksum may hold only Size).
	List(ctx context.Context, prefix string) ([]Info, error)
	// Delete removes key; deleting a missing key is not an error.
	Delete(ctx context.Context, key string) error
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PutVerified uploads data with retries, then HEADs the object and checks
// that the store holds exactly what was sent.
func PutVerified(ctx context.Context, s Store, key string, data []byte, attempts int) (Checksum, error) {
	if attempts < 1 {
		attempts = 1
	}
	sum := Sum(data)
	backoff := 25 * time.Millisecond
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			if e := sleepCtx(ctx, backoff); e != nil {
				return sum, e
			}
			backoff *= 2
		}
		if err = s.Put(ctx, key, data, sum); err != nil {
			continue
		}
		var info Info
		if info, err = s.Head(ctx, key); err != nil {
			continue
		}
		if info.Size != sum.Size || info.SHA256 != sum.SHA256 || (info.CRC32C != 0 && info.CRC32C != sum.CRC32C) {
			err = fmt.Errorf("%w: read-after-write check failed for %s", ErrChecksum, key)
			continue
		}
		return sum, nil
	}
	return sum, fmt.Errorf("put %s: %w", key, err)
}

// GetVerified downloads key with retries and checks it against want
// (typically the checksum recorded in a manifest).
func GetVerified(ctx context.Context, s Store, key string, want Checksum, attempts int) ([]byte, error) {
	if attempts < 1 {
		attempts = 1
	}
	backoff := 25 * time.Millisecond
	var err error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			if e := sleepCtx(ctx, backoff); e != nil {
				return nil, e
			}
			backoff *= 2
		}
		var data []byte
		if data, _, err = s.Get(ctx, key); err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil, err
			}
			continue
		}
		if err = want.Verify(data); err != nil {
			continue
		}
		return data, nil
	}
	return nil, fmt.Errorf("get %s: %w", key, err)
}
