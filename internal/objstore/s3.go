package objstore

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// S3Config configures an S3 (or S3-compatible: MinIO, Ceph RGW, R2...) bucket.
type S3Config struct {
	Endpoint     string // e.g. https://s3.eu-central-1.amazonaws.com or http://localhost:9000
	Region       string
	Bucket       string
	AccessKey    string
	SecretKey    string
	SessionToken string
	PathStyle    bool // http://host/bucket/key instead of http://bucket.host/key
	Client       *http.Client
}

// S3Store is a dependency-free S3 client (AWS Signature Version 4).
// Uploads send x-amz-checksum-crc32c and a signed x-amz-content-sha256 so
// S3 rejects corrupted bodies; the SHA-256 and CRC32C are also stored as
// object metadata and re-verified on every Get.
type S3Store struct {
	cfg S3Config
	now func() time.Time
}

func NewS3(cfg S3Config) *S3Store {
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 60 * time.Second}
	}
	cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	return &S3Store{cfg: cfg, now: time.Now}
}

func (s *S3Store) url(key string, q url.Values) (*url.URL, error) {
	u, err := url.Parse(s.cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	p := "/" + key
	if s.cfg.PathStyle {
		p = "/" + s.cfg.Bucket + p
	} else {
		u.Host = s.cfg.Bucket + "." + u.Host
	}
	if key == "" && !s.cfg.PathStyle {
		p = "/"
	}
	u.Path = p
	u.RawPath = uriEncode(p, false)
	if q != nil {
		u.RawQuery = canonicalQuery(q)
	}
	return u, nil
}

func (s *S3Store) do(ctx context.Context, method, key string, q url.Values, body []byte, hdr http.Header) (*http.Response, error) {
	u, err := s.url(key, q)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(body))
	for k, v := range hdr {
		req.Header[k] = v
	}
	h := sha256.Sum256(body)
	payload := hex.EncodeToString(h[:])
	req.Header.Set("X-Amz-Content-Sha256", payload)
	if s.cfg.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.cfg.SessionToken)
	}
	SignV4(req, payload, s.cfg.AccessKey, s.cfg.SecretKey, s.cfg.Region, s.now())
	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusNotFound:
			return nil, ErrNotFound
		case bytes.Contains(msg, []byte("BadDigest")) || bytes.Contains(msg, []byte("XAmzContentSHA256Mismatch")):
			return nil, fmt.Errorf("%w: %s", ErrChecksum, msg)
		}
		return nil, fmt.Errorf("s3 %s %s: %s: %s", method, key, resp.Status, bytes.TrimSpace(msg))
	}
	return resp, nil
}

func crcB64(c uint32) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], c)
	return base64.StdEncoding.EncodeToString(b[:])
}

func (s *S3Store) Put(ctx context.Context, key string, data []byte, sum Checksum) error {
	h := http.Header{}
	h.Set("X-Amz-Checksum-Crc32c", crcB64(sum.CRC32C))
	h.Set("X-Amz-Meta-Sha256", sum.SHA256)
	h.Set("X-Amz-Meta-Crc32c", strconv.FormatUint(uint64(sum.CRC32C), 10))
	h.Set("Content-Type", "application/octet-stream")
	resp, err := s.do(ctx, http.MethodPut, key, nil, data, h)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, resp.Body)
	return resp.Body.Close()
}

func infoFromHeaders(key string, h http.Header, size int64) Info {
	in := Info{Key: key, Checksum: Checksum{Size: size, SHA256: h.Get("X-Amz-Meta-Sha256")}}
	if c, err := strconv.ParseUint(h.Get("X-Amz-Meta-Crc32c"), 10, 32); err == nil {
		in.CRC32C = uint32(c)
	}
	return in
}

func (s *S3Store) Get(ctx context.Context, key string) ([]byte, Info, error) {
	h := http.Header{}
	h.Set("X-Amz-Checksum-Mode", "ENABLED")
	resp, err := s.do(ctx, http.MethodGet, key, nil, nil, h)
	if err != nil {
		return nil, Info{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, Info{}, err
	}
	info := infoFromHeaders(key, resp.Header, int64(len(data)))
	if want := resp.Header.Get("X-Amz-Checksum-Crc32c"); want != "" && want != crcB64(Sum(data).CRC32C) {
		return nil, info, fmt.Errorf("%s: %w: crc32c header mismatch", key, ErrChecksum)
	}
	if resp.ContentLength >= 0 && resp.ContentLength != int64(len(data)) {
		return nil, info, fmt.Errorf("%s: %w: short body", key, ErrChecksum)
	}
	if err := info.Checksum.Verify(data); err != nil {
		return nil, info, fmt.Errorf("%s: %w", key, err)
	}
	return data, info, nil
}

func (s *S3Store) Head(ctx context.Context, key string) (Info, error) {
	resp, err := s.do(ctx, http.MethodHead, key, nil, nil, nil)
	if err != nil {
		return Info{}, err
	}
	resp.Body.Close()
	return infoFromHeaders(key, resp.Header, resp.ContentLength), nil
}

type listResult struct {
	Contents []struct {
		Key  string `xml:"Key"`
		Size int64  `xml:"Size"`
	} `xml:"Contents"`
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
}

func (s *S3Store) List(ctx context.Context, prefix string) ([]Info, error) {
	var out []Info
	token := ""
	for {
		q := url.Values{"list-type": {"2"}, "prefix": {prefix}}
		if token != "" {
			q.Set("continuation-token", token)
		}
		resp, err := s.do(ctx, http.MethodGet, "", q, nil, nil)
		if err != nil {
			return nil, err
		}
		var lr listResult
		err = xml.NewDecoder(resp.Body).Decode(&lr)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		for _, c := range lr.Contents {
			out = append(out, Info{Key: c.Key, Checksum: Checksum{Size: c.Size}})
		}
		if !lr.IsTruncated || lr.NextContinuationToken == "" {
			return out, nil
		}
		token = lr.NextContinuationToken
	}
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	resp, err := s.do(ctx, http.MethodDelete, key, nil, nil, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// ---------------------------------------------------------------------------
// AWS Signature Version 4

func hmacSHA256(key []byte, s string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(s))
	return m.Sum(nil)
}

func uriEncode(s string, encodeSlash bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || (c == '/' && !encodeSlash) {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

func canonicalQuery(q url.Values) string {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vs := append([]string(nil), q[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			parts = append(parts, uriEncode(k, true)+"="+uriEncode(v, true))
		}
	}
	return strings.Join(parts, "&")
}

// SignV4 adds an AWS SigV4 Authorization header for service "s3". All
// headers already present on req (plus host) are signed. If X-Amz-Date is
// already set it is used, otherwise t is.
func SignV4(req *http.Request, payloadHash, accessKey, secretKey, region string, t time.Time) {
	amzDate := req.Header.Get("X-Amz-Date")
	if amzDate == "" {
		amzDate = t.UTC().Format("20060102T150405Z")
		req.Header.Set("X-Amz-Date", amzDate)
	}
	date := amzDate[:8]
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	hdrs := map[string]string{"host": host}
	for k, v := range req.Header {
		lk := strings.ToLower(k)
		if lk == "authorization" || lk == "user-agent" {
			continue
		}
		hdrs[lk] = strings.Join(strings.Fields(strings.Join(v, ",")), " ")
	}
	names := make([]string, 0, len(hdrs))
	for k := range hdrs {
		names = append(names, k)
	}
	sort.Strings(names)
	var ch strings.Builder
	for _, n := range names {
		ch.WriteString(n + ":" + hdrs[n] + "\n")
	}
	signed := strings.Join(names, ";")
	path := req.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	creq := strings.Join([]string{req.Method, path, canonicalQuery(req.URL.Query()), ch.String(), signed, payloadHash}, "\n")
	scope := date + "/" + region + "/s3/aws4_request"
	ch2 := sha256.Sum256([]byte(creq))
	sts := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(ch2[:])
	k := hmacSHA256([]byte("AWS4"+secretKey), date)
	k = hmacSHA256(k, region)
	k = hmacSHA256(k, "s3")
	k = hmacSHA256(k, "aws4_request")
	sig := hex.EncodeToString(hmacSHA256(k, sts))
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, signed, sig))
}
