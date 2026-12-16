package store

import (
	"errors"
	"slices"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestDB() (*DB, *clock, *[]string) {
	c := &clock{t: time.UnixMilli(1_700_000_000_000)}
	var expired []string
	return New(c.now, func(k string) { expired = append(expired, k) }), c, &expired
}

func TestLazyExpiry(t *testing.T) {
	d, c, expired := newTestDB()
	d.Put("k", "v", false)
	d.SetExpireAt("k", c.t.UnixMilli()+1000)

	c.advance(999 * time.Millisecond)
	if _, ok, _ := d.Get("k"); !ok {
		t.Fatal("key must live until its time")
	}
	c.advance(time.Millisecond)
	if _, ok, _ := d.Get("k"); ok {
		t.Fatal("key must be gone at its expiry time")
	}
	if !slices.Equal(*expired, []string{"k"}) {
		t.Fatalf("onExpire calls: %v", *expired)
	}
	if d.Len() != 0 || d.VolatileLen() != 0 {
		t.Fatal("expired key must leave both indexes")
	}
}

func TestPutClearsTTLUnlessKept(t *testing.T) {
	d, c, _ := newTestDB()
	d.Put("k", "v", false)
	d.SetExpireAt("k", c.t.UnixMilli()+1000)
	d.Put("k", "w", true)
	if ms, _ := d.ExpireAt("k"); ms == 0 {
		t.Fatal("KEEPTTL must keep the expiry")
	}
	d.Put("k", "x", false)
	if ms, _ := d.ExpireAt("k"); ms != 0 {
		t.Fatal("a plain overwrite must clear the expiry")
	}
	if d.VolatileLen() != 0 {
		t.Fatal("volatile index must follow")
	}
}

func TestSetExpireAtInThePastRemoves(t *testing.T) {
	d, c, expired := newTestDB()
	d.Put("k", "v", false)
	if !d.SetExpireAt("k", c.t.UnixMilli()-1) {
		t.Fatal("key existed")
	}
	if d.Exists("k") {
		t.Fatal("a past expiry must remove the key")
	}
	if len(*expired) != 0 {
		t.Fatal("an explicit past expiry is not an expiry event: the caller logs it")
	}
	if d.SetExpireAt("missing", c.t.UnixMilli()+5) {
		t.Fatal("missing key")
	}
}

func TestActiveExpireRemovesUnreadKeys(t *testing.T) {
	d, c, expired := newTestDB()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		d.Put(k, "v", false)
		d.SetExpireAt(k, c.t.UnixMilli()+100)
	}
	d.Put("forever", "v", false)
	if n := d.ActiveExpire(20, 10); n != 0 {
		t.Fatalf("nothing is due yet, removed %d", n)
	}
	c.advance(time.Second)
	if n := d.ActiveExpire(20, 10); n != 5 {
		t.Fatalf("removed %d, want 5", n)
	}
	if d.Len() != 1 || len(*expired) != 5 {
		t.Fatalf("len %d, expired %v", d.Len(), *expired)
	}
}

func TestActiveExpireKeepsSamplingWhileMostAreDue(t *testing.T) {
	d, c, _ := newTestDB()
	for i := range 1000 {
		k := string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676))
		d.Put(k, "v", false)
		d.SetExpireAt(k, c.t.UnixMilli()+10)
	}
	c.advance(time.Second)
	// Samples of 20, so one round cannot finish; many rounds can.
	if n := d.ActiveExpire(20, 1); n != 20 {
		t.Fatalf("one round removed %d, want 20", n)
	}
	if n := d.ActiveExpire(20, 100); n != 980 {
		t.Fatalf("many rounds removed %d, want 980", n)
	}
}

func TestWrongType(t *testing.T) {
	d, _, _ := newTestDB()
	d.Put("s", "v", false)
	if _, err := d.List("s", false); !errors.Is(err, ErrWrongType) {
		t.Fatalf("List on a string: %v", err)
	}
	if _, err := d.Hash("s", true); !errors.Is(err, ErrWrongType) {
		t.Fatalf("Hash on a string: %v", err)
	}
	l, _ := d.List("l", true)
	l.PushBack("x")
	if _, _, err := d.Get("l"); !errors.Is(err, ErrWrongType) {
		t.Fatalf("Get on a list: %v", err)
	}
	if k, _ := d.Kind("l"); k != KindList {
		t.Fatalf("kind %q", k)
	}
}

func TestDropIfEmpty(t *testing.T) {
	d, _, _ := newTestDB()
	if _, err := d.Hash("h", true); err != nil {
		t.Fatal(err)
	}
	d.DropIfEmpty("h")
	if d.Exists("h") {
		t.Fatal("an empty hash must not stay")
	}
	h, _ := d.Hash("h", true)
	h["f"] = "v"
	d.DropIfEmpty("h")
	if !d.Exists("h") {
		t.Fatal("a hash with a field must stay")
	}
}

func TestRenameKeepsExpiry(t *testing.T) {
	d, c, _ := newTestDB()
	d.Put("a", "v", false)
	d.Put("b", "old", false)
	d.SetExpireAt("a", c.t.UnixMilli()+500)
	if !d.Rename("a", "b") {
		t.Fatal("rename failed")
	}
	if d.Exists("a") {
		t.Fatal("source must be gone")
	}
	if v, _, _ := d.Get("b"); v != "v" {
		t.Fatalf("dest value %q", v)
	}
	if ms, _ := d.ExpireAt("b"); ms == 0 {
		t.Fatal("expiry must move with the key")
	}
	c.advance(time.Second)
	if d.Exists("b") {
		t.Fatal("moved key must still expire")
	}
}

func TestKeysSkipsExpired(t *testing.T) {
	d, c, _ := newTestDB()
	d.Put("user:1", "a", false)
	d.Put("user:2", "b", false)
	d.Put("other", "c", false)
	d.SetExpireAt("user:2", c.t.UnixMilli()+10)
	c.advance(time.Second)
	got := d.Keys("user:*")
	if !slices.Equal(got, []string{"user:1"}) {
		t.Fatalf("keys %v", got)
	}
}

func TestListRing(t *testing.T) {
	var l List
	for i := range 20 {
		if i%2 == 0 {
			l.PushBack(string(rune('a' + i)))
		} else {
			l.PushFront(string(rune('a' + i)))
		}
	}
	want := "trpnljhfdbacegikmoqs"
	got := ""
	for i := range l.Len() {
		got += l.At(i)
	}
	if got != want {
		t.Fatalf("order %q want %q", got, want)
	}
	if v, _ := l.PopFront(); v != "t" {
		t.Fatalf("PopFront %q", v)
	}
	if v, _ := l.PopBack(); v != "s" {
		t.Fatalf("PopBack %q", v)
	}
	l.Trim(2, 5)
	if s := l.Slice(0, l.Len()-1); !slices.Equal(s, []string{"n", "l", "j", "h"}) {
		t.Fatalf("after trim: %v", s)
	}
	l.Trim(3, 1)
	if l.Len() != 0 {
		t.Fatal("empty trim")
	}
	if _, ok := l.PopFront(); ok {
		t.Fatal("pop on empty")
	}
}

func TestListWrapsAroundWithoutLoss(t *testing.T) {
	var l List
	next, want := 0, []string{}
	for round := range 200 {
		for range 5 {
			s := string(rune('A' + next%26))
			next++
			l.PushBack(s)
			want = append(want, s)
		}
		for range 3 + round%2 {
			v, _ := l.PopFront()
			if v != want[0] {
				t.Fatalf("got %q want %q", v, want[0])
			}
			want = want[1:]
		}
	}
	if !slices.Equal(l.Slice(0, l.Len()-1), want) {
		t.Fatal("contents diverged")
	}
}
