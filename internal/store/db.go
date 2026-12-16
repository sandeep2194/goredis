// Package store holds the keyspace: typed values, key expiry and the data
// structures behind lists and sorted sets.
//
// A DB does no locking. The server runs every command under one mutex, which
// is what makes a command, and a MULTI/EXEC block, atomic.
package store

import (
	"errors"
	"time"
)

// Kind is the type of value a key holds, as TYPE reports it.
type Kind string

// The value types.
const (
	KindString Kind = "string"
	KindList   Kind = "list"
	KindHash   Kind = "hash"
	KindSet    Kind = "set"
	KindZSet   Kind = "zset"
)

// ErrWrongType is returned when a command meets a key of another type.
var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// Hash and Set are plain maps; List and ZSet have their own types.
type (
	Hash = map[string]string
	Set  = map[string]struct{}
)

type entry struct {
	val      any   // string, *List, Hash, Set or *ZSet
	expireAt int64 // unix milliseconds; 0 means no expiry
}

// DB is a single keyspace.
type DB struct {
	data     map[string]*entry
	volatile map[string]struct{} // keys that have an expiry: what the sweeper samples
	now      func() time.Time
	onExpire func(key string)
}

// New returns an empty DB. now may be nil (the wall clock). onExpire, if not
// nil, is called after a key is removed because its time ran out, whether
// noticed lazily or by ActiveExpire; the server uses it to log the removal.
func New(now func() time.Time, onExpire func(key string)) *DB {
	if now == nil {
		now = time.Now
	}
	return &DB{
		data:     make(map[string]*entry),
		volatile: make(map[string]struct{}),
		now:      now,
		onExpire: onExpire,
	}
}

// NowMillis is the DB's clock in unix milliseconds.
func (d *DB) NowMillis() int64 { return d.now().UnixMilli() }

// lookup returns the live entry for key. An expired entry is removed on the
// spot ("lazy expiry") and reported as missing.
func (d *DB) lookup(key string) *entry {
	e := d.data[key]
	if e == nil {
		return nil
	}
	if e.expireAt != 0 && d.NowMillis() >= e.expireAt {
		d.remove(key)
		if d.onExpire != nil {
			d.onExpire(key)
		}
		return nil
	}
	return e
}

func (d *DB) remove(key string) {
	delete(d.data, key)
	delete(d.volatile, key)
}

// Len is the number of keys held, including keys that have expired but were
// not yet noticed by a lookup or the sweeper (Redis' DBSIZE behaves the same).
func (d *DB) Len() int { return len(d.data) }

// Exists reports whether key holds a live value.
func (d *DB) Exists(key string) bool { return d.lookup(key) != nil }

// Remove deletes key and reports whether it existed.
func (d *DB) Remove(key string) bool {
	if d.lookup(key) == nil {
		return false
	}
	d.remove(key)
	return true
}

// Flush removes every key.
func (d *DB) Flush() {
	clear(d.data)
	clear(d.volatile)
}

// Kind returns the type of the value at key.
func (d *DB) Kind(key string) (Kind, bool) {
	e := d.lookup(key)
	if e == nil {
		return "", false
	}
	switch e.val.(type) {
	case string:
		return KindString, true
	case *List:
		return KindList, true
	case Hash:
		return KindHash, true
	case Set:
		return KindSet, true
	case *ZSet:
		return KindZSet, true
	}
	panic("store: unknown value type") // a bug here, not bad input
}

// Get returns the string at key.
func (d *DB) Get(key string) (value string, ok bool, err error) {
	e := d.lookup(key)
	if e == nil {
		return "", false, nil
	}
	s, isString := e.val.(string)
	if !isString {
		return "", false, ErrWrongType
	}
	return s, true, nil
}

// Put stores a string, replacing any value of any type. The key's expiry is
// cleared unless keepTTL is set.
func (d *DB) Put(key, value string, keepTTL bool) {
	var expireAt int64
	if keepTTL {
		if e := d.lookup(key); e != nil {
			expireAt = e.expireAt
		}
	}
	d.data[key] = &entry{val: value, expireAt: expireAt}
	if expireAt == 0 {
		delete(d.volatile, key)
	} else {
		d.volatile[key] = struct{}{}
	}
}

// typed returns the value at key as T. A missing key gives the zero value, or
// a new value from create when create is not nil. A value of another type is
// ErrWrongType.
func typed[T any](d *DB, key string, create func() T) (T, error) {
	var zero T
	e := d.lookup(key)
	if e == nil {
		if create == nil {
			return zero, nil
		}
		v := create()
		d.data[key] = &entry{val: v}
		return v, nil
	}
	v, ok := e.val.(T)
	if !ok {
		return zero, ErrWrongType
	}
	return v, nil
}

// List returns the list at key, or nil. With create, a missing key gets an
// empty list; call DropIfEmpty after the command so it does not stay.
func (d *DB) List(key string, create bool) (*List, error) {
	if create {
		return typed(d, key, func() *List { return new(List) })
	}
	return typed[*List](d, key, nil)
}

// Hash returns the hash at key, or nil. See List for create.
func (d *DB) Hash(key string, create bool) (Hash, error) {
	if create {
		return typed(d, key, func() Hash { return Hash{} })
	}
	return typed[Hash](d, key, nil)
}

// Set returns the set at key, or nil. See List for create.
func (d *DB) Set(key string, create bool) (Set, error) {
	if create {
		return typed(d, key, func() Set { return Set{} })
	}
	return typed[Set](d, key, nil)
}

// ZSet returns the sorted set at key, or nil. See List for create.
func (d *DB) ZSet(key string, create bool) (*ZSet, error) {
	if create {
		return typed(d, key, NewZSet)
	}
	return typed[*ZSet](d, key, nil)
}

// DropIfEmpty removes a collection that has no members left: Redis has no
// empty lists, hashes, sets or sorted sets.
func (d *DB) DropIfEmpty(key string) {
	e := d.data[key]
	if e == nil {
		return
	}
	empty := false
	switch v := e.val.(type) {
	case *List:
		empty = v.Len() == 0
	case Hash:
		empty = len(v) == 0
	case Set:
		empty = len(v) == 0
	case *ZSet:
		empty = v.Len() == 0
	}
	if empty {
		d.remove(key)
	}
}

// ExpireAt returns the expiry of key in unix milliseconds, 0 if it has none.
func (d *DB) ExpireAt(key string) (ms int64, exists bool) {
	e := d.lookup(key)
	if e == nil {
		return 0, false
	}
	return e.expireAt, true
}

// SetExpireAt sets the expiry of key in unix milliseconds. A time that has
// already passed removes the key. It reports whether the key existed.
func (d *DB) SetExpireAt(key string, ms int64) bool {
	e := d.lookup(key)
	if e == nil {
		return false
	}
	if ms <= d.NowMillis() {
		d.remove(key)
		return true
	}
	e.expireAt = ms
	d.volatile[key] = struct{}{}
	return true
}

// Persist removes the expiry of key and reports whether there was one.
func (d *DB) Persist(key string) bool {
	e := d.lookup(key)
	if e == nil || e.expireAt == 0 {
		return false
	}
	e.expireAt = 0
	delete(d.volatile, key)
	return true
}

// Rename moves src to dst, replacing dst, expiry included. It reports whether
// src existed.
func (d *DB) Rename(src, dst string) bool {
	e := d.lookup(src)
	if e == nil {
		return false
	}
	if src == dst {
		return true
	}
	d.remove(src)
	d.remove(dst)
	d.data[dst] = e
	if e.expireAt != 0 {
		d.volatile[dst] = struct{}{}
	}
	return true
}

// Keys returns the live keys matching a glob pattern.
func (d *DB) Keys(pattern string) []string {
	var keys []string
	for k := range d.data {
		if GlobMatch(pattern, k) && d.lookup(k) != nil {
			keys = append(keys, k)
		}
	}
	return keys
}

// Each calls fn for every live key with its value and expiry. fn must not
// change the DB.
func (d *DB) Each(fn func(key string, val any, expireAt int64)) {
	now := d.NowMillis()
	for k, e := range d.data {
		if e.expireAt != 0 && now >= e.expireAt {
			continue
		}
		fn(k, e.val, e.expireAt)
	}
}

// ActiveExpire is one round of the sweeper, modelled on Redis: sample up to
// sample keys that have an expiry, remove the expired ones, and sample again
// while more than a quarter of the sample was expired, at most rounds times.
// Lazy expiry alone would leave keys nobody reads in memory forever. It
// returns the number of keys removed.
func (d *DB) ActiveExpire(sample, rounds int) int {
	removed := 0
	for range rounds {
		if len(d.volatile) == 0 {
			break
		}
		seen, expired := 0, 0
		now := d.NowMillis()
		// Map iteration starts at a random position, so this is a random
		// sample without keeping a separate index.
		for k := range d.volatile {
			if seen == sample {
				break
			}
			seen++
			if e := d.data[k]; e != nil && e.expireAt != 0 && now >= e.expireAt {
				d.remove(k)
				if d.onExpire != nil {
					d.onExpire(k)
				}
				expired++
			}
		}
		removed += expired
		if expired*4 <= seen {
			break
		}
	}
	return removed
}

// VolatileLen is the number of keys that carry an expiry.
func (d *DB) VolatileLen() int { return len(d.volatile) }
