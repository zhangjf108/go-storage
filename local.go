package storage

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

func (s *Store) validateLocal() error {
	c := s.cfg
	if !filepath.IsAbs(c.Root) || c.PublicEndpoint != "" && (!validURL(c.PublicEndpoint) || len(c.SigningKey) < 32) {
		return errors.New("storage: invalid local settings")
	}
	r, e := os.OpenRoot(c.Root)
	if e != nil {
		return e
	}
	defer r.Close()
	s.root, e = r.Stat(".")
	return e
}

func (s *Store) writeLocal(ctx context.Context, k string, src io.ReaderAt, size int64, o PutOptions) error {
	r, e := s.openRoot()
	if e != nil {
		return e
	}
	defer r.Close()
	if e = r.MkdirAll(path.Dir(k), 0700); e != nil {
		return e
	}
	tmp := ".upload-" + rand.Text()
	f, e := r.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer r.Remove(tmp)
	h := sha256.New()
	n, e := io.Copy(io.MultiWriter(f, h), contextReader{ctx, io.NewSectionReader(src, 0, size)})
	if e == nil {
		e = f.Sync()
	}
	closeErr := f.Close()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != o.SHA256 {
		return ErrIntegrity
	}
	if e = ctx.Err(); e != nil {
		return e
	}
	if o.IfAbsent {
		return r.Link(tmp, k)
	}
	return r.Rename(tmp, k)
}

func (s *Store) localDelete(k string) error {
	r, e := s.openRoot()
	if e != nil {
		return e
	}
	defer r.Close()
	st, e := r.Lstat(k)
	if e != nil {
		return e
	}
	if !st.Mode().IsRegular() {
		return fs.ErrInvalid
	}
	return r.Remove(k)
}

func (s *Store) open(k string) (*os.File, fs.FileInfo, error) {
	r, e := s.openRoot()
	if e != nil {
		return nil, nil, e
	}
	defer r.Close()
	f, e := r.Open(k)
	if e != nil {
		return nil, nil, e
	}
	st, e := f.Stat()
	if e == nil && !st.Mode().IsRegular() {
		e = fs.ErrInvalid
	}
	if e != nil {
		f.Close()
		return nil, nil, e
	}
	return f, st, nil
}

func (s *Store) localHead(ctx context.Context, k string) (Info, error) {
	f, st, e := s.open(k)
	if e != nil {
		return Info{}, e
	}
	defer f.Close()
	h := sha256.New()
	_, e = io.Copy(h, contextReader{ctx, f})
	return Info{st.Size(), hex.EncodeToString(h.Sum(nil)), mime.TypeByExtension(path.Ext(k))}, e
}

var byteRange = regexp.MustCompile(`^bytes=([0-9]+-[0-9]*|-[0-9]+)$`)

func bounds(br string, n int64) (int64, int64, error) {
	a, b, _ := strings.Cut(strings.TrimPrefix(br, "bytes="), "-")
	start, end := int64(0), n-1
	if a != "" {
		v, e := strconv.ParseInt(a, 10, 64)
		if e != nil {
			return 0, 0, ErrRange
		}
		start = v
	}
	if b != "" {
		v, e := strconv.ParseInt(b, 10, 64)
		if e != nil {
			return 0, 0, ErrRange
		}
		if a == "" {
			start = max(0, n-v)
		} else {
			end = min(end, v)
		}
	}
	if start > end {
		return 0, 0, ErrRange
	}
	return start, end, nil
}

type localBody struct {
	io.Reader
	io.Closer
}

func (s *Store) localGet(ctx context.Context, k, br string) (*http.Response, error) {
	f, st, e := s.open(k)
	if e != nil {
		return nil, e
	}
	n := st.Size()
	off := int64(0)
	status := 200
	h := make(http.Header)
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Type", mime.TypeByExtension(path.Ext(k)))
	if br != "" {
		start, end, e := bounds(br, n)
		if e != nil {
			f.Close()
			return nil, e
		}
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, n))
		status = 206
		off = start
		n = end - start + 1
	}
	h.Set("Content-Length", strconv.FormatInt(n, 10))
	return &http.Response{StatusCode: status, Header: h, ContentLength: n, Body: localBody{contextReader{ctx, io.NewSectionReader(f, off, n)}, f}}, nil
}

func (s *Store) mac(q url.Values) []byte {
	m := hmac.New(sha256.New, []byte(s.cfg.SigningKey))
	m.Write([]byte(s.cfg.PublicEndpoint + "?" + q.Encode()))
	return m.Sum(nil)
}

func (s *Store) localSign(k string, ttl time.Duration, download bool) (string, error) {
	if s.cfg.PublicEndpoint == "" {
		return "", ErrUnsupported
	}
	q := url.Values{"key": {k}, "expires": {strconv.FormatInt(time.Now().Add(ttl).Unix(), 10)}}
	if download {
		q.Set("download", "1")
	}
	q.Set("sig", hex.EncodeToString(s.mac(q)))
	return s.cfg.PublicEndpoint + "?" + q.Encode(), nil
}

// ServeHTTP serves only signed local downloads. Mount on the configured public path.
func (s *Store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	k := q.Get("key")
	sig, _ := hex.DecodeString(q.Get("sig"))
	q.Del("sig")
	exp, e := strconv.ParseInt(q.Get("expires"), 10, 64)
	if s.remote != nil || s.cfg.PublicEndpoint == "" || r.Method != "GET" && r.Method != "HEAD" || e != nil || exp <= time.Now().Unix() || validate(r.Context(), k) != nil || !hmac.Equal(sig, s.mac(q)) {
		http.NotFound(w, r)
		return
	}
	f, st, e := s.open(k)
	if e != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox")
	if q.Get("download") == "1" {
		w.Header().Set("Content-Disposition", "attachment")
	}
	http.ServeContent(w, r, k, st.ModTime(), f)
}

var ErrRootUnavailable = errors.New("storage: root unavailable or replaced")

func (s *Store) openRoot() (*os.Root, error) {
	r, err := os.OpenRoot(s.cfg.Root)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRootUnavailable, err)
	}
	info, err := r.Stat(".")
	if err != nil || !os.SameFile(s.root, info) {
		r.Close()
		return nil, ErrRootUnavailable
	}
	return r, nil
}
