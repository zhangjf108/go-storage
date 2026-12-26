package storage

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

// Profiles binds new writes to Active. Historical keys always select their original ID.
type Profiles struct {
	active string
	stores map[string]*Store
}

const namespace = "_storage/"

var identifier = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
var ErrProfile = errors.New("storage: unavailable profile")

// Load reads a private JSON file. An empty filename keeps legacy routing.
func Load(filename string) (*Profiles, error) {
	if filename == "" {
		return nil, nil
	}
	f, e := os.Open(filename)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	var cfg struct {
		Active string
		Stores map[string]Config
	}
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF {
		return nil, ErrProfile
	}
	p := &Profiles{active: cfg.Active, stores: make(map[string]*Store)}
	for id, c := range cfg.Stores {
		if !identifier.MatchString(id) || c.Driver == "local" && c.PublicEndpoint == "" {
			return nil, ErrProfile
		}
		s, e := New(c)
		if e != nil {
			return nil, e
		}
		s.id = id
		p.stores[id] = s
	}
	if len(p.stores) == 0 || p.active != "" && p.stores[p.active] == nil {
		return nil, ErrProfile
	}
	return p, nil
}

func (p *Profiles) Active() string {
	if p == nil {
		return ""
	}
	return p.active
}

func (p *Profiles) Key(k string) string {
	if p.Active() == "" {
		return k
	}
	return namespace + p.active + "/" + k
}

// Resolve returns (nil,nil) only for legacy objects.
func (p *Profiles) Resolve(k string) (*Store, error) {
	tail, ok := strings.CutPrefix(k, namespace)
	if !ok {
		return nil, nil
	}
	id, rest, ok := strings.Cut(tail, "/")
	if !ok || rest == "" || p == nil || p.stores[id] == nil {
		return nil, ErrProfile
	}
	return p.stores[id], nil
}

func (p *Profiles) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s, e := p.Resolve(r.URL.Query().Get("key"))
	if e != nil || s == nil {
		http.NotFound(w, r)
		return
	}
	s.ServeHTTP(w, r)
}

// Check uses a disposable key.
func (s *Store) Check(ctx context.Context, prefix string, conditional bool) (err error) {
	k := prefix + ".check-" + rand.Text()
	if e := validate(ctx, k); e != nil {
		return e
	}
	const data = "storage"
	_, err = s.put(ctx, k, strings.NewReader(data), int64(len(data)), PutOptions{IfAbsent: conditional})
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		err = errors.Join(err, s.Delete(c, k))
	}()
	if conditional {
		_, e := s.put(ctx, k, strings.NewReader("changed"), 7, PutOptions{IfAbsent: true})
		if !errors.Is(e, ErrExists) {
			return ErrUnsupported
		}
	}
	resp, e := s.Get(ctx, k, "bytes=1-3")
	if e != nil {
		return e
	}
	defer resp.Body.Close()
	b, e := io.ReadAll(io.LimitReader(resp.Body, 4))
	if e != nil {
		return e
	}
	if resp.StatusCode != 206 || string(b) != "tor" {
		return ErrIntegrity
	}
	return nil
}
