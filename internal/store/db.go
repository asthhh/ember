// Package store holds the keyspace: a map from keys to typed values, plus TTLs.
package store

import (
	"time"

	"github.com/yourname/ember/internal/glob"
)

type Kind uint8

const (
	String Kind = iota
	List
	Hash
	Set
)

func (k Kind) String() string {
	return [...]string{"string", "list", "hash", "set"}[k]
}

// Value is what a key points to. Only the field that matches Kind is used.
type Value struct {
	Kind Kind
	Str  string
	List Deque
	Hash map[string]string
	Set  map[string]struct{}
}

func NewString(s string) *Value { return &Value{Kind: String, Str: s} }
func NewList() *Value           { return &Value{Kind: List} }
func NewHash() *Value           { return &Value{Kind: Hash, Hash: map[string]string{}} }
func NewSet() *Value            { return &Value{Kind: Set, Set: map[string]struct{}{}} }

// DB is the keyspace.
//
// It is deliberately NOT safe for concurrent use. The server calls it while
// holding one global lock, which mirrors how Redis works: a single thread
// executes every command, so no command can ever observe another one
// half-done, and the data structures need no locking of their own.
type DB struct {
	data map[string]*Value

	// expires holds deadlines (unix ms) for keys that have a TTL, and only
	// for those. Redis keeps a separate dict the same way, so the active
	// expiration cycle can sample keys with a TTL without scanning all keys.
	expires map[string]int64

	now func() int64

	ExpiredKeys int64 // how many keys expired so far, reported by INFO
}

func New() *DB {
	return &DB{
		data:    map[string]*Value{},
		expires: map[string]int64{},
		now:     func() int64 { return time.Now().UnixMilli() },
	}
}

// SetClock replaces the clock. Tests use it to make time jump.
func (db *DB) SetClock(now func() int64) { db.now = now }

// Now returns the current time in unix milliseconds.
func (db *DB) Now() int64 { return db.now() }

// Get returns the value of key, or nil if there is none.
//
// This is "lazy expiration": a key whose deadline has passed is still in
// memory until someone touches it. Get notices that and deletes it before
// answering, so callers never see an expired key.
func (db *DB) Get(key string) *Value {
	v, ok := db.data[key]
	if !ok {
		return nil
	}
	if when, ok := db.expires[key]; ok && when <= db.now() {
		db.remove(key)
		db.ExpiredKeys++
		return nil
	}
	return v
}

// Set stores v under key and clears its TTL, the way Redis SET does.
// Commands that modify a value in place (INCR, LPUSH, ...) keep the TTL.
func (db *DB) Set(key string, v *Value) {
	db.data[key] = v
	delete(db.expires, key)
}

// Delete removes key and reports whether it existed.
func (db *DB) Delete(key string) bool {
	if db.Get(key) == nil {
		return false
	}
	db.remove(key)
	return true
}

func (db *DB) remove(key string) {
	delete(db.data, key)
	delete(db.expires, key)
}

// SetExpire sets an absolute deadline in unix ms. The key must exist.
func (db *DB) SetExpire(key string, at int64) { db.expires[key] = at }

// ExpireAt returns the deadline of key, or 0 if it has no TTL.
func (db *DB) ExpireAt(key string) int64 { return db.expires[key] }

// Persist removes the TTL of key and reports whether it had one.
func (db *DB) Persist(key string) bool {
	if db.Get(key) == nil {
		return false
	}
	_, had := db.expires[key]
	delete(db.expires, key)
	return had
}

// Rename moves the value and the TTL of src to dst, overwriting dst.
func (db *DB) Rename(src, dst string) bool {
	v := db.Get(src)
	if v == nil {
		return false
	}
	at := db.expires[src]
	db.remove(src)
	db.Set(dst, v)
	if at != 0 {
		db.expires[dst] = at
	}
	return true
}

// Len returns the number of keys. Like Redis DBSIZE it may count keys that
// have expired but were not collected yet.
func (db *DB) Len() int { return len(db.data) }

// ExpiresLen returns how many keys have a TTL.
func (db *DB) ExpiresLen() int { return len(db.expires) }

func (db *DB) Flush() {
	db.data = map[string]*Value{}
	db.expires = map[string]int64{}
}

// Keys returns the live keys matching a glob pattern, in no particular order.
func (db *DB) Keys(pattern string) []string {
	var out []string
	for k := range db.data {
		if glob.Match(pattern, k) && db.Get(k) != nil {
			out = append(out, k)
		}
	}
	return out
}

// ForEach calls fn for every live key with its value and deadline (0 if none).
func (db *DB) ForEach(fn func(key string, v *Value, expireAt int64)) {
	for k := range db.data {
		if v := db.Get(k); v != nil {
			fn(k, v, db.expires[k])
		}
	}
}

// ActiveExpireCycle is Redis's "active expiration".
//
// Lazy expiration alone would keep keys that nobody reads in memory forever.
// So a few times per second the server samples random keys that have a TTL
// and deletes the expired ones. If more than 25% of the sample had expired,
// there are probably many more, so it samples again, until the time budget
// runs out. This keeps memory bounded without ever scanning the whole
// keyspace and blocking the server.
//
// Go randomizes the starting point of map iteration, which gives us cheap
// random sampling.
func (db *DB) ActiveExpireCycle(budget time.Duration) (expired int) {
	const sampleSize = 20
	start := time.Now()
	for {
		checked, found := 0, 0
		now := db.now()
		for key, when := range db.expires {
			if checked == sampleSize {
				break
			}
			checked++
			if when <= now {
				db.remove(key)
				db.ExpiredKeys++
				found++
			}
		}
		expired += found
		if checked == 0 || found*4 <= checked || time.Since(start) > budget {
			return expired
		}
	}
}
