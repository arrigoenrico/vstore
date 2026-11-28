package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// AWS documentation example "GET Object" (examplebucket, test.txt, Range).
func TestSigV4KnownVector(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	req.Header.Set("Range", "bytes=0-9")
	empty := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	req.Header.Set("X-Amz-Content-Sha256", empty)
	req.Header.Set("X-Amz-Date", "20130524T000000Z")
	SignV4(req, empty, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", time.Time{})
	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, " +
		"Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("signature mismatch\n got: %s\nwant: %s", got, want)
	}
}

func exercise(t *testing.T, s Store) {
	ctx := context.Background()
	data := bytes.Repeat([]byte("vstore"), 1000)
	if _, err := PutVerified(ctx, s, "vol/a/000001.sst", data, 3); err != nil {
		t.Fatal(err)
	}
	PutVerified(ctx, s, "vol/a/000002.log", []byte("log"), 3)
	PutVerified(ctx, s, "other/x", []byte("x"), 3)
	got, err := GetVerified(ctx, s, "vol/a/000001.sst", Sum(data), 2)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("get: %v", err)
	}
	if err := s.Put(ctx, "vol/bad", []byte("abc"), Sum([]byte("abd"))); !errors.Is(err, ErrChecksum) {
		t.Fatalf("store accepted a body that does not match its checksum: %v", err)
	}
	ls, _ := s.List(ctx, "vol/")
	if len(ls) != 2 {
		t.Fatalf("list: %+v", ls)
	}
	s.Delete(ctx, "vol/a/000002.log")
	if _, _, err := s.Get(ctx, "vol/a/000002.log"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected not found, got %v", err)
	}
	if err := s.Delete(ctx, "vol/missing"); err != nil {
		t.Fatal(err)
	}
}

func TestFSStore(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewFS(dir)
	exercise(t, s)
	// bit rot on disk is detected on read
	p := filepath.Join(dir, "vol", "a", "000001.sst")
	b, _ := os.ReadFile(p)
	b[len(b)-10] ^= 0x01
	os.WriteFile(p, b, 0o644)
	if _, _, err := s.Get(context.Background(), "vol/a/000001.sst"); !errors.Is(err, ErrChecksum) {
		t.Fatalf("corruption not detected: %v", err)
	}
}

// fakeS3 is a tiny in-memory S3 that enforces the checksum headers.
type fakeS3 struct {
	mu   sync.Mutex
	objs map[string][]byte
	meta map[string]http.Header
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AK/") {
		http.Error(w, "AccessDenied", 403)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	switch {
	case r.Method == "PUT":
		body, _ := io.ReadAll(r.Body)
		h := sha256.Sum256(body)
		if hex.EncodeToString(h[:]) != r.Header.Get("X-Amz-Content-Sha256") {
			http.Error(w, "<Code>XAmzContentSHA256Mismatch</Code>", 400)
			return
		}
		if crcB64(Sum(body).CRC32C) != r.Header.Get("X-Amz-Checksum-Crc32c") {
			http.Error(w, "<Code>BadDigest</Code>", 400)
			return
		}
		f.objs[key] = body
		f.meta[key] = r.Header.Clone()
	case r.Method == "GET" && r.URL.Query().Get("list-type") == "2":
		var lr listResult
		var keys []string
		for k := range f.objs {
			if strings.HasPrefix(k, r.URL.Query().Get("prefix")) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			lr.Contents = append(lr.Contents, struct {
				Key  string `xml:"Key"`
				Size int64  `xml:"Size"`
			}{k, int64(len(f.objs[k]))})
		}
		xml.NewEncoder(w).Encode(lr)
	case r.Method == "GET" || r.Method == "HEAD":
		b, ok := f.objs[key]
		if !ok {
			http.Error(w, "NoSuchKey", 404)
			return
		}
		for _, h := range []string{"X-Amz-Meta-Sha256", "X-Amz-Meta-Crc32c", "X-Amz-Checksum-Crc32c"} {
			w.Header().Set(h, f.meta[key].Get(h))
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		if r.Method == "GET" {
			w.Write(b)
		}
	case r.Method == "DELETE":
		delete(f.objs, key)
		w.WriteHeader(204)
	}
}

func TestS3StoreAgainstFake(t *testing.T) {
	srv := httptest.NewServer(&fakeS3{objs: map[string][]byte{}, meta: map[string]http.Header{}})
	defer srv.Close()
	s := NewS3(S3Config{Endpoint: srv.URL, Region: "eu-central-1", Bucket: "bucket",
		AccessKey: "AK", SecretKey: "SK", PathStyle: true})
	exercise(t, s)
}
