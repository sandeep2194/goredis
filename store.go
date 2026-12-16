package goredis

import (
	"sync"
	"time"
)

type entry struct {
	val    string
	expiry time.Time // zero = no expiry
}

// Store is a concurrency-safe key/value map with lazy expiry.
type Store struct {
	mu  sync.Mutex
	m   map[string]entry
	now func() time.Time
}

func NewStore(now func() time.Time) *Store {
	if now == nil {
		now = time.Now
	}
	return &Store{m: map[string]entry{}, now: now}
}

func (s *Store) live(k string) (entry, bool) {
	e, ok := s.m[k]
	if ok && !e.expiry.IsZero() && !s.now().Before(e.expiry) {
		delete(s.m, k)
		return entry{}, false
	}
	return e, ok
}

func (s *Store) Get(k string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(k)
	return e.val, ok
}

// Set stores a value; ttl <= 0 means no expiry.
func (s *Store) Set(k, v string, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := entry{val: v}
	if ttl > 0 {
		e.expiry = s.now().Add(ttl)
	}
	s.m[k] = e
}

func (s *Store) Del(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.live(k)
	delete(s.m, k)
	return ok
}

func (s *Store) Expire(k string, ttl time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(k)
	if !ok {
		return false
	}
	e.expiry = s.now().Add(ttl)
	s.m[k] = e
	return true
}

// TTL returns seconds left, -1 if no expiry, -2 if missing (Redis semantics).
func (s *Store) TTL(k string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(k)
	switch {
	case !ok:
		return -2
	case e.expiry.IsZero():
		return -1
	}
	return int64(e.expiry.Sub(s.now()).Round(time.Second) / time.Second)
}
