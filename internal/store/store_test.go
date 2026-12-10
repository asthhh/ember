package store

import (
	"strconv"
	"testing"
	"time"
)

// fakeClock lets tests move time forward instantly.
type fakeClock struct{ ms int64 }

func (c *fakeClock) now() int64 { return c.ms }

func TestLazyExpiration(t *testing.T) {
	clock := &fakeClock{ms: 1000}
	db := New()
	db.SetClock(clock.now)

	db.Set("k", NewString("v"))
	db.SetExpire("k", 1500)
	if db.Get("k") == nil {
		t.Fatal("key should still exist")
	}
	clock.ms = 1500
	if db.Get("k") != nil {
		t.Fatal("key should be gone at its deadline")
	}
	if db.Len() != 0 || db.ExpiredKeys != 1 {
		t.Fatalf("len=%d expired=%d, want 0 and 1", db.Len(), db.ExpiredKeys)
	}
}

func TestSetClearsTTL(t *testing.T) {
	db := New()
	db.Set("k", NewString("v"))
	db.SetExpire("k", db.Now()+10_000)
	db.Set("k", NewString("v2"))
	if db.ExpireAt("k") != 0 {
		t.Fatal("SET must clear the TTL")
	}
}

func TestActiveExpireCycleCollectsUnreadKeys(t *testing.T) {
	clock := &fakeClock{ms: 0}
	db := New()
	db.SetClock(clock.now)
	for i := 0; i < 1000; i++ {
		k := "k" + strconv.Itoa(i)
		db.Set(k, NewString("v"))
		if i%2 == 0 {
			db.SetExpire(k, 100)
		}
	}
	clock.ms = 200
	// Nobody reads the keys, so only the active cycle can remove them.
	for i := 0; i < 100 && db.ExpiresLen() > 0; i++ {
		db.ActiveExpireCycle(time.Second)
	}
	if db.Len() != 500 || db.ExpiresLen() != 0 {
		t.Fatalf("len=%d expires=%d, want 500 and 0", db.Len(), db.ExpiresLen())
	}
}

func TestRenameKeepsTTL(t *testing.T) {
	db := New()
	db.Set("a", NewString("v"))
	at := db.Now() + 60_000
	db.SetExpire("a", at)
	if !db.Rename("a", "b") {
		t.Fatal("rename failed")
	}
	if db.Get("a") != nil || db.ExpireAt("b") != at {
		t.Fatal("value and TTL must move to the new name")
	}
}

func TestDeque(t *testing.T) {
	var d Deque
	for i := 0; i < 100; i++ {
		d.PushBack(strconv.Itoa(i))
		d.PushFront(strconv.Itoa(-i - 1))
	}
	if d.Len() != 200 || d.At(0) != "-100" || d.At(199) != "99" {
		t.Fatalf("len=%d first=%s last=%s", d.Len(), d.At(0), d.At(199))
	}
	if d.PopFront() != "-100" || d.PopBack() != "99" || d.Len() != 198 {
		t.Fatal("pop returned the wrong element")
	}
	for d.Len() > 0 {
		d.PopBack()
	}
	d.PushFront("x") // reuse after draining
	if d.At(0) != "x" {
		t.Fatal("deque broken after draining")
	}
}
