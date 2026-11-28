package objstore

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// FSStore is a local directory that behaves like an S3 bucket: puts are
// atomic (temp file + rename), checksums are enforced on write and verified
// on every read. Useful for tests, demos and on-prem "bucket on NFS" setups.
//
// File format: "VOBJ" | uvarint len(meta) | meta JSON | body
type FSStore struct{ root string }

var fsMagic = []byte("VOBJ")

func NewFS(root string) (*FSStore, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &FSStore{root: root}, nil
}

func (s *FSStore) path(key string) (string, error) {
	if key == "" || strings.Contains(key, "..") || strings.HasPrefix(key, "/") {
		return "", fmt.Errorf("objstore: invalid key %q", key)
	}
	return filepath.Join(s.root, filepath.FromSlash(key)), nil
}

func (s *FSStore) Put(ctx context.Context, key string, data []byte, sum Checksum) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := sum.Verify(data); err != nil {
		return fmt.Errorf("BadDigest: %w", err) // what S3 does on checksum mismatch
	}
	p, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	meta, _ := json.Marshal(sum)
	buf := make([]byte, 0, len(fsMagic)+10+len(meta)+len(data))
	buf = append(buf, fsMagic...)
	buf = binary.AppendUvarint(buf, uint64(len(meta)))
	buf = append(buf, meta...)
	buf = append(buf, data...)
	f, err := os.CreateTemp(filepath.Dir(p), ".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(buf); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	f.Close()
	if err := os.Rename(tmp, p); err != nil {
		os.Remove(tmp)
		return err
	}
	d, err := os.Open(filepath.Dir(p))
	if err == nil {
		d.Sync()
		d.Close()
	}
	return nil
}

func readHeader(r *bufio.Reader) (Checksum, error) {
	var c Checksum
	magic := make([]byte, 4)
	if _, err := io.ReadFull(r, magic); err != nil || !bytes.Equal(magic, fsMagic) {
		return c, fmt.Errorf("%w: bad object header", ErrChecksum)
	}
	n, err := binary.ReadUvarint(r)
	if err != nil || n > 4096 {
		return c, fmt.Errorf("%w: bad object header", ErrChecksum)
	}
	meta := make([]byte, n)
	if _, err := io.ReadFull(r, meta); err != nil {
		return c, fmt.Errorf("%w: bad object header", ErrChecksum)
	}
	if err := json.Unmarshal(meta, &c); err != nil {
		return c, fmt.Errorf("%w: bad object metadata", ErrChecksum)
	}
	return c, nil
}

func (s *FSStore) open(key string) (*os.File, *bufio.Reader, Checksum, error) {
	p, err := s.path(key)
	if err != nil {
		return nil, nil, Checksum{}, err
	}
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil, Checksum{}, ErrNotFound
		}
		return nil, nil, Checksum{}, err
	}
	r := bufio.NewReader(f)
	c, err := readHeader(r)
	if err != nil {
		f.Close()
		return nil, nil, c, fmt.Errorf("%s: %w", key, err)
	}
	return f, r, c, nil
}

func (s *FSStore) Get(ctx context.Context, key string) ([]byte, Info, error) {
	if err := ctx.Err(); err != nil {
		return nil, Info{}, err
	}
	f, r, c, err := s.open(key)
	if err != nil {
		return nil, Info{}, err
	}
	defer f.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, Info{}, err
	}
	if err := c.Verify(data); err != nil {
		return nil, Info{}, fmt.Errorf("%s: %w", key, err)
	}
	return data, Info{Key: key, Checksum: c}, nil
}

func (s *FSStore) Head(ctx context.Context, key string) (Info, error) {
	f, _, c, err := s.open(key)
	if err != nil {
		return Info{}, err
	}
	f.Close()
	return Info{Key: key, Checksum: c}, nil
}

func (s *FSStore) List(ctx context.Context, prefix string) ([]Info, error) {
	var out []Info
	err := filepath.WalkDir(s.root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".tmp-") {
			return nil
		}
		rel, _ := filepath.Rel(s.root, p)
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key, prefix) {
			return nil
		}
		info, err := s.Head(ctx, key)
		if err != nil {
			info = Info{Key: key} // listed even if unreadable, like S3
		}
		out = append(out, info)
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, err
}

func (s *FSStore) Delete(ctx context.Context, key string) error {
	p, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
