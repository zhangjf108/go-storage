package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func contract(t *testing.T, s *Store) {
	ctx := t.Context()
	if err := s.Check(ctx, "checks/", true); err != nil {
		t.Fatal(err)
	}
	k := "测试/a +.mp3"
	if ok, e := s.Exists(ctx, k); e != nil || ok {
		t.Fatal(ok, e)
	}
	put := func(data string) error {
		_, e := s.Put(ctx, k, strings.NewReader(data), int64(len(data)), PutOptions{IfAbsent: true})
		return e
	}
	if e := put("12345"); e != nil {
		t.Fatal(e)
	}
	if e := put("xxx"); !errors.Is(e, ErrExists) {
		t.Fatal(e)
	}
	resp, e := s.Get(ctx, k, "bytes=-2")
	if e != nil {
		t.Fatal(e)
	}
	b, e := io.ReadAll(resp.Body)
	resp.Body.Close()
	if e != nil || string(b) != "45" {
		t.Fatal(e, string(b))
	}
	link, e := s.PresignGet(ctx, k, time.Minute, true)
	if e != nil {
		t.Fatal(e)
	}
	if s.remote == nil {
		for _, bad := range []bool{false, true} {
			u := link
			if bad {
				u += "&changed=true"
			}
			req := httptest.NewRequest("GET", u, nil)
			req.Header.Set("Range", "bytes=1-2")
			w := httptest.NewRecorder()
			s.ServeHTTP(w, req)
			if bad && w.Code != 404 || !bad && (w.Code != 206 || w.Body.String() != "23" || w.Header().Get("Content-Disposition") != "attachment") {
				t.Fatal(w.Code)
			}
		}
	} else {
		resp, e := http.Get(link)
		if e != nil {
			t.Fatal(e)
		}
		defer resp.Body.Close()
		b, e := io.ReadAll(resp.Body)
		if e != nil || string(b) != "12345" {
			t.Fatal(resp.Status, e)
		}
	}
	for range 2 {
		if e := s.Delete(ctx, k); e != nil {
			t.Fatal(e)
		}
	}
}

func TestLocal(t *testing.T) {
	root := t.TempDir()
	s, e := New(Config{Driver: "local", Root: root, PublicEndpoint: "https://example.org/file", SigningKey: strings.Repeat("k", 32)})
	if e != nil {
		t.Fatal(e)
	}
	contract(t, s)
	if e = os.Symlink(t.TempDir(), root+"/link"); e != nil {
		t.Fatal(e)
	}
	for _, k := range []string{".", "../a", "link/out", "/abc", "a//b"} {
		if _, e := s.Put(t.Context(), k, strings.NewReader(""), 0, PutOptions{}); e == nil {
			t.Fatal(k)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := s.Head(ctx, "x"); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if _, e := s.Put(t.Context(), "key", strings.NewReader("a"), 1, PutOptions{SHA256: "wrong"}); !errors.Is(e, ErrIntegrity) {
		t.Fatal(e)
	}
}

func TestS3Emulator(t *testing.T) {
	if os.Getenv("STORAGE_MOTO") != "1" {
		t.Skip("requires isolated moto on loopback")
	}
	s, e := New(Config{Driver: "s3", Bucket: "storage-test", Region: "us-east-1", PathStyle: true, Endpoint: "http://127.0.0.1:19473", AccessKey: "testing", Secret: "testing"})
	if e != nil {
		t.Fatal(e)
	}
	contract(t, s)
	data := bytes.Repeat([]byte("x"), partSize+1)
	if _, e = s.Put(t.Context(), "large", bytes.NewReader(data), int64(len(data)), PutOptions{}); e != nil {
		t.Fatal(e)
	}
	if e = s.Delete(t.Context(), "large"); e != nil {
		t.Fatal(e)
	}
}

// A gateway that silently ignores If-None-Match must never receive the archive.
func TestRejectIgnoredCondition(t *testing.T) {
	var data []byte
	var digest string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !strings.Contains(r.URL.Path, ".check-") {
			t.Error("business key reached incompatible gateway")
			w.WriteHeader(500)
			return
		}
		switch r.Method {
		case "PUT":
			data, _ = io.ReadAll(r.Body)
			digest = r.Header.Get("X-Amz-Meta-Sha256")
		case "HEAD", "GET":
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("X-Amz-Meta-Sha256", digest)
			if r.Method == "GET" {
				_, _ = w.Write(data)
			}
		case "DELETE":
			w.WriteHeader(204)
		}
	}))
	defer srv.Close()
	s, err := New(Config{Driver: "s3", Endpoint: srv.URL, Region: "us-east-1", PathStyle: true, Bucket: "fixture", AccessKey: "test", Secret: "test"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Put(t.Context(), "archive", strings.NewReader("test"), 4, PutOptions{IfAbsent: true})
	if !errors.Is(err, ErrUnsupported) {
		t.Fatal(err)
	}
}

func TestLocalConcurrentCreate(t *testing.T) {
	s, err := New(Config{Driver: "local", Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 12)
	for i := range cap(results) {
		go func() {
			_, e := s.Put(t.Context(), "same", strings.NewReader(strconv.Itoa(i)), int64(len(strconv.Itoa(i))), PutOptions{IfAbsent: true})
			results <- e
		}()
	}
	successes := 0
	for range cap(results) {
		if e := <-results; e == nil {
			successes++
		} else if !errors.Is(e, ErrExists) {
			t.Fatal(e)
		}
	}
	if successes != 1 {
		t.Fatal(successes)
	}
}

func TestPublicEndpoint(t *testing.T) {
	s, err := New(Config{Driver: "s3", Endpoint: "https://internal.invalid", PublicEndpoint: "https://public.invalid", Region: "us-east-1", Bucket: "fixture", AccessKey: "test", Secret: "test"})
	if err != nil {
		t.Fatal(err)
	}
	link, err := s.PresignGet(t.Context(), "dir/a +.mp3", time.Minute, true)
	if err != nil || !strings.HasPrefix(link, "https://fixture.public.invalid/dir/a%20%2B.mp3?") || !strings.Contains(link, "X-Amz-Signature=") {
		t.Fatal("wrong signed endpoint", err)
	}
}

func TestUnavailableRoot(t *testing.T) {
	root := t.TempDir()
	s, e := New(Config{Driver: "local", Root: root})
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Rename(root, root+".old"); e != nil {
		t.Fatal(e)
	}
	defer os.Rename(root+".old", root)
	check := func() {
		if s.Delete(t.Context(), "obj") == nil {
			t.Error("delete succeeded without original root")
		}
		if _, e := s.Exists(t.Context(), "obj"); e == nil {
			t.Error("unavailable root treated as missing key")
		}
	}
	check()
	if e = os.Mkdir(root, 0700); e != nil {
		t.Fatal(e)
	}
	defer os.Remove(root)
	check()
}

func TestProfileBinding(t *testing.T) {
	cfg := t.TempDir() + "/profiles"
	load := func(bucket, secret string) *Profiles {
		raw := `{"Active":"one","Stores":{"one":{"Driver":"s3","Region":"us-east-1","Bucket":"` + bucket + `","AccessKey":"test","Secret":"` + secret + `"}}}`
		if err := os.WriteFile(cfg, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		p, err := Load(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := load("first", "test")
	key := namespace + first.Active() + "/" + first.stores[first.Active()].fingerprint + "file"
	if _, err := load("second", "test").Resolve(key); !errors.Is(err, ErrProfile) {
		t.Fatal(err)
	}
	p := load("first", "rotated")
	for _, k := range []string{key, "_storage/one/file"} {
		if s, err := p.Resolve(k); err != nil || s == nil {
			t.Fatal(err)
		}
	}
}

func TestServerChecksum(t *testing.T) {
	for _, available := range []bool{false, true} {
		var reads atomic.Int32
		const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case "PUT":
				if r.Header.Get("X-Amz-Checksum-Sha256") != encodedDigest(digest) {
					t.Error("missing checksum")
				}
			case "HEAD":
				w.Header().Set("Content-Length", "3")
				w.Header().Set("X-Amz-Meta-Sha256", digest)
				if available && r.Header.Get("X-Amz-Checksum-Mode") == "ENABLED" {
					w.Header().Set("X-Amz-Checksum-Sha256", encodedDigest(digest))
				}
			case "GET":
				reads.Add(1)
				_, _ = w.Write([]byte("abc"))
			}
		}))
		s, err := New(Config{Driver: "s3", Region: "us-east-1", Bucket: "test", AccessKey: "test", Secret: "test", Endpoint: srv.URL, PathStyle: true, PreferChecksum: true})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Put(t.Context(), "file", strings.NewReader("abc"), 3, PutOptions{})
		srv.Close()
		if err != nil || available != (reads.Load() == 0) {
			t.Fatal(available, reads.Load(), err)
		}
	}
}
