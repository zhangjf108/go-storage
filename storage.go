// Package storage provides private object storage for files and S3 endpoints.
package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

var (
	ErrExists      = fs.ErrExist
	ErrNotFound    = fs.ErrNotExist
	ErrIntegrity   = errors.New("storage: integrity mismatch")
	ErrRange       = errors.New("storage: invalid range")
	ErrUnsupported = errors.New("storage: unsupported operation")
)

type Config struct {
	Driver, Region, Bucket, Endpoint, PublicEndpoint string
	Prefix, SignEndpoint                            string
	AccessKey, Secret, SessionToken                  string
	PathStyle                                        bool
	PreferChecksum                                   bool
	Root, SigningKey                                 string
}

type Info struct {
	Size                int64
	SHA256, ContentType string
}

type PutOptions struct {
	ContentType, SHA256 string
	IfAbsent            bool
}

type Store struct {
	root        fs.FileInfo
	fingerprint string
	id          string
	probed      atomic.Bool
	cfg         Config
	remote      *remote
}

func New(c Config) (*Store, error) {
	s := &Store{cfg: c}
	switch c.Driver {
	case "local":
		if err := s.validateLocal(); err != nil {
			return nil, err
		}
	case "s3":
		if c.Bucket == "" || c.Region == "" || c.AccessKey == "" || c.Secret == "" {
			return nil, errors.New("storage: missing S3 settings")
		}
		for _, v := range []string{c.Endpoint, c.PublicEndpoint, c.SignEndpoint} {
			if v != "" && !validURL(v) {
				return nil, errors.New("storage: invalid S3 endpoint")
			}
		}
		if c.SignEndpoint != "" && c.PublicEndpoint != "" {
			sign, _ := url.Parse(c.SignEndpoint)
			public, _ := url.Parse(c.PublicEndpoint)
			if strings.TrimSuffix(sign.EscapedPath(), "/") != strings.TrimSuffix(public.EscapedPath(), "/") {
				return nil, errors.New("storage: signing and public paths must match")
			}
		}
		s.remote = newRemote(c)
	default:
		return nil, errors.New("storage: unknown driver")
	}
	return s, nil
}

func validURL(v string) bool {
	u, e := url.Parse(v)
	return e == nil && (u.Scheme == "https" || u.Scheme == "http" && u.Hostname() == "127.0.0.1") && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

func validate(ctx context.Context, k string) error {
	if !fs.ValidPath(k) || k == "." || len(k) > 1024 || strings.ContainsAny(k, "\\\x00\r\n") {
		return fs.ErrInvalid
	}
	return ctx.Err()
}

// Put reads exactly size bytes from offset zero. The caller retains ownership of src.
func (s *Store) Put(ctx context.Context, k string, src io.ReaderAt, size int64, o PutOptions) (Info, error) {
	if e := validate(ctx, k); e != nil {
		return Info{}, e
	}
	if size < 0 || src == nil {
		return Info{}, fs.ErrInvalid
	}
	if o.IfAbsent && s.remote != nil && !s.probed.Load() {
		if err := s.Check(ctx, k[:strings.LastIndex(k, "/")+1], true); err != nil {
			return Info{}, err
		}
		s.probed.Store(true)
	}
	return s.put(ctx, k, src, size, o)
}

func (s *Store) put(ctx context.Context, k string, src io.ReaderAt, size int64, o PutOptions) (Info, error) {
	h := sha256.New()
	n, e := io.Copy(h, contextReader{ctx, io.NewSectionReader(src, 0, size)})
	if e != nil {
		return Info{}, e
	}
	digest := fmt.Sprintf("%x", h.Sum(nil))
	if n != size || o.SHA256 != "" && digest != o.SHA256 {
		return Info{}, ErrIntegrity
	}
	o.SHA256 = digest
	if s.remote != nil {
		e = s.remote.put(ctx, k, src, size, o)
	} else {
		e = s.writeLocal(ctx, k, src, size, o)
	}
	if e != nil {
		return Info{}, e
	}
	return s.Verify(ctx, k, size, digest)
}

// Verify compares stored bytes with the expected digest, using a full S3 readback when needed.
func (s *Store) Verify(ctx context.Context, k string, size int64, digest string) (Info, error) {
	info, err := s.Head(ctx, k)
	if err != nil {
		return Info{}, err
	}
	if info.Size != size || info.SHA256 != digest {
		return Info{}, ErrIntegrity
	}
	if s.remote != nil {
		if s.cfg.PreferChecksum && s.remote.matchesChecksum(ctx, k, digest) {
			return info, nil
		}
		resp, err := s.Get(ctx, k, "")
		if err != nil {
			return Info{}, err
		}
		defer resp.Body.Close()
		h := sha256.New()
		n, err := io.Copy(h, io.LimitReader(resp.Body, size+1))
		if err != nil {
			return Info{}, err
		}
		if n != size || fmt.Sprintf("%x", h.Sum(nil)) != digest {
			return Info{}, ErrIntegrity
		}
	}
	return info, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.r.Read(p)
}

func (s *Store) Head(ctx context.Context, k string) (Info, error) {
	if e := validate(ctx, k); e != nil {
		return Info{}, e
	}
	if s.remote != nil {
		return s.remote.head(ctx, k)
	}
	return s.localHead(ctx, k)
}

func (s *Store) Exists(ctx context.Context, k string) (bool, error) {
	_, e := s.Head(ctx, k)
	if errors.Is(e, ErrNotFound) {
		return false, nil
	}
	return e == nil, e
}

// Get accepts one HTTP byte range or "". Callers must close the response body.
func (s *Store) Get(ctx context.Context, k, r string) (*http.Response, error) {
	if e := validate(ctx, k); e != nil {
		return nil, e
	}
	if r != "" && !byteRange.MatchString(r) {
		return nil, ErrRange
	}
	if s.remote != nil {
		return s.remote.get(ctx, k, r)
	}
	return s.localGet(ctx, k, r)
}

func (s *Store) Delete(ctx context.Context, k string) error {
	if e := validate(ctx, k); e != nil {
		return e
	}
	var e error
	if s.remote != nil {
		e = s.remote.delete(ctx, k)
	} else {
		e = s.localDelete(k)
	}
	if errors.Is(e, ErrNotFound) {
		return nil
	}
	return e
}

func (s *Store) PresignGet(ctx context.Context, k string, ttl time.Duration, download bool) (string, error) {
	if e := validate(ctx, k); e != nil {
		return "", e
	}
	if ttl < time.Second || ttl > 7*24*time.Hour {
		return "", fs.ErrInvalid
	}
	if s.remote != nil {
		return s.remote.sign(ctx, k, ttl, download)
	}
	return s.localSign(k, ttl, download)
}

// ID returns the configured profile name, or empty for standalone clients.
func (s *Store) ID() string { return s.id }
