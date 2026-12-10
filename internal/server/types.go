package server

import (
	"math"
	"strings"

	"github.com/yourname/ember/internal/store"
)

// ---- lists -----------------------------------------------------------------

// cmdPush implements LPUSH and RPUSH. LPUSH k a b c pushes a, then b, then c
// to the head, so the list reads c b a.
func cmdPush(s *Server, c *client, args []string) {
	key := args[1]
	v, ok := s.lookup(c, key, store.List)
	if !ok {
		return
	}
	if v == nil {
		v = store.NewList()
		s.db.Set(key, v)
	}
	left := strings.EqualFold(args[0], "lpush")
	for _, e := range args[2:] {
		if left {
			v.List.PushFront(e)
		} else {
			v.List.PushBack(e)
		}
	}
	s.propagate(args...)
	c.w.Int(int64(v.List.Len()))
}

// cmdPop implements LPOP and RPOP: key [count].
func cmdPop(s *Server, c *client, args []string) {
	if len(args) > 3 {
		c.w.Error(errSyntax)
		return
	}
	count := -1 // no count given: reply with a single bulk string
	if len(args) == 3 {
		n, ok := parseInt(args[2])
		if !ok || n < 0 {
			c.w.Error("ERR value is out of range, must be positive")
			return
		}
		count = int(min(n, 1<<31))
	}
	key := args[1]
	v, ok := s.lookup(c, key, store.List)
	if !ok {
		return
	}
	if v == nil {
		if count >= 0 {
			c.w.NullArray()
		} else {
			c.w.Null()
		}
		return
	}
	left := strings.EqualFold(args[0], "lpop")
	pop := func() string {
		if left {
			return v.List.PopFront()
		}
		return v.List.PopBack()
	}
	if count < 0 {
		c.w.Bulk(pop())
	} else {
		n := min(count, v.List.Len())
		c.w.Array(n)
		for i := 0; i < n; i++ {
			c.w.Bulk(pop())
		}
	}
	if v.List.Len() == 0 {
		s.db.Delete(key) // Redis never keeps empty collections around
	}
	s.propagate(args...)
}

func cmdLLen(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.List)
	switch {
	case !ok:
	case v == nil:
		c.w.Int(0)
	default:
		c.w.Int(int64(v.List.Len()))
	}
}

// cmdLRange: LRANGE key start stop. Negative indexes count from the end,
// so LRANGE k 0 -1 is the whole list. Out-of-range indexes are clamped.
func cmdLRange(s *Server, c *client, args []string) {
	start, ok1 := parseInt(args[2])
	stop, ok2 := parseInt(args[3])
	if !ok1 || !ok2 {
		c.w.Error(errNotInt)
		return
	}
	v, ok := s.lookup(c, args[1], store.List)
	if !ok {
		return
	}
	if v == nil {
		c.w.Array(0)
		return
	}
	n := int64(v.List.Len())
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	start = max(start, 0)
	if start > stop || start >= n {
		c.w.Array(0)
		return
	}
	stop = min(stop, n-1)
	c.w.Array(int(stop - start + 1))
	for i := start; i <= stop; i++ {
		c.w.Bulk(v.List.At(int(i)))
	}
}

func cmdLIndex(s *Server, c *client, args []string) {
	idx, ok := parseInt(args[2])
	if !ok {
		c.w.Error(errNotInt)
		return
	}
	v, ok := s.lookup(c, args[1], store.List)
	if !ok {
		return
	}
	if v == nil {
		c.w.Null()
		return
	}
	n := int64(v.List.Len())
	if idx < 0 {
		idx += n
	}
	if idx < 0 || idx >= n {
		c.w.Null()
		return
	}
	c.w.Bulk(v.List.At(int(idx)))
}

// ---- hashes ----------------------------------------------------------------

func cmdHSet(s *Server, c *client, args []string) {
	if (len(args)-2)%2 != 0 {
		c.w.Error("ERR wrong number of arguments for 'hset' command")
		return
	}
	key := args[1]
	v, ok := s.lookup(c, key, store.Hash)
	if !ok {
		return
	}
	if v == nil {
		v = store.NewHash()
		s.db.Set(key, v)
	}
	added := 0
	for i := 2; i < len(args); i += 2 {
		if _, exists := v.Hash[args[i]]; !exists {
			added++
		}
		v.Hash[args[i]] = args[i+1]
	}
	s.propagate(args...)
	c.w.Int(int64(added))
}

func cmdHGet(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Hash)
	if !ok {
		return
	}
	if v != nil {
		if val, found := v.Hash[args[2]]; found {
			c.w.Bulk(val)
			return
		}
	}
	c.w.Null()
}

func cmdHDel(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Hash)
	if !ok {
		return
	}
	removed := 0
	if v != nil {
		for _, f := range args[2:] {
			if _, found := v.Hash[f]; found {
				delete(v.Hash, f)
				removed++
			}
		}
		if len(v.Hash) == 0 {
			s.db.Delete(args[1])
		}
	}
	if removed > 0 {
		s.propagate(args...)
	}
	c.w.Int(int64(removed))
}

func cmdHGetAll(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Hash)
	if !ok {
		return
	}
	if v == nil {
		c.w.Array(0)
		return
	}
	c.w.Array(2 * len(v.Hash))
	for f, val := range v.Hash {
		c.w.Bulk(f)
		c.w.Bulk(val)
	}
}

func cmdHExists(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Hash)
	if !ok {
		return
	}
	found := false
	if v != nil {
		_, found = v.Hash[args[2]]
	}
	c.w.Int(boolInt(found))
}

func cmdHLen(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Hash)
	switch {
	case !ok:
	case v == nil:
		c.w.Int(0)
	default:
		c.w.Int(int64(len(v.Hash)))
	}
}

func cmdHKeys(s *Server, c *client, args []string) { hashList(s, c, args, true) }
func cmdHVals(s *Server, c *client, args []string) { hashList(s, c, args, false) }

func hashList(s *Server, c *client, args []string, keys bool) {
	v, ok := s.lookup(c, args[1], store.Hash)
	if !ok {
		return
	}
	if v == nil {
		c.w.Array(0)
		return
	}
	c.w.Array(len(v.Hash))
	for f, val := range v.Hash {
		if keys {
			c.w.Bulk(f)
		} else {
			c.w.Bulk(val)
		}
	}
}

func cmdHIncrBy(s *Server, c *client, args []string) {
	delta, ok := parseInt(args[3])
	if !ok {
		c.w.Error(errNotInt)
		return
	}
	v, ok := s.lookup(c, args[1], store.Hash)
	if !ok {
		return
	}
	var cur int64
	if v != nil {
		if raw, found := v.Hash[args[2]]; found {
			if cur, ok = parseInt(raw); !ok {
				c.w.Error("ERR hash value is not an integer")
				return
			}
		}
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		c.w.Error(errOverflow)
		return
	}
	if v == nil {
		v = store.NewHash()
		s.db.Set(args[1], v)
	}
	cur += delta
	v.Hash[args[2]] = itoa(cur)
	s.propagate(args...)
	c.w.Int(cur)
}

// ---- sets ------------------------------------------------------------------

func cmdSAdd(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Set)
	if !ok {
		return
	}
	if v == nil {
		v = store.NewSet()
		s.db.Set(args[1], v)
	}
	added := 0
	for _, m := range args[2:] {
		if _, exists := v.Set[m]; !exists {
			v.Set[m] = struct{}{}
			added++
		}
	}
	if added > 0 {
		s.propagate(args...)
	}
	c.w.Int(int64(added))
}

func cmdSRem(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Set)
	if !ok {
		return
	}
	removed := 0
	if v != nil {
		for _, m := range args[2:] {
			if _, found := v.Set[m]; found {
				delete(v.Set, m)
				removed++
			}
		}
		if len(v.Set) == 0 {
			s.db.Delete(args[1])
		}
	}
	if removed > 0 {
		s.propagate(args...)
	}
	c.w.Int(int64(removed))
}

func cmdSMembers(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Set)
	if !ok {
		return
	}
	if v == nil {
		c.w.Array(0)
		return
	}
	c.w.Array(len(v.Set))
	for m := range v.Set {
		c.w.Bulk(m)
	}
}

func cmdSIsMember(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Set)
	if !ok {
		return
	}
	found := false
	if v != nil {
		_, found = v.Set[args[2]]
	}
	c.w.Int(boolInt(found))
}

func cmdSCard(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.Set)
	switch {
	case !ok:
	case v == nil:
		c.w.Int(0)
	default:
		c.w.Int(int64(len(v.Set)))
	}
}

// cmdSPop removes random members: SPOP key [count].
//
// Randomness and replication don't mix: replaying "SPOP k" from the AOF
// would pop a different random member than the one the client received.
// So, like Redis, we log what actually happened: SREM k <popped members>.
func cmdSPop(s *Server, c *client, args []string) {
	if len(args) > 3 {
		c.w.Error(errSyntax)
		return
	}
	count := -1
	if len(args) == 3 {
		n, ok := parseInt(args[2])
		if !ok || n < 0 {
			c.w.Error("ERR value is out of range, must be positive")
			return
		}
		count = int(min(n, 1<<31))
	}
	key := args[1]
	v, ok := s.lookup(c, key, store.Set)
	if !ok {
		return
	}
	if v == nil {
		if count >= 0 {
			c.w.Array(0)
		} else {
			c.w.Null()
		}
		return
	}
	want := 1
	if count >= 0 {
		want = min(count, len(v.Set))
	}
	popped := make([]string, 0, want)
	for m := range v.Set { // Go map iteration starts at a random position
		if len(popped) == want {
			break
		}
		popped = append(popped, m)
	}
	for _, m := range popped {
		delete(v.Set, m)
	}
	if len(v.Set) == 0 {
		s.db.Delete(key)
	}
	if len(popped) > 0 {
		s.propagate(append([]string{"SREM", key}, popped...)...)
	}
	if count < 0 {
		c.w.Bulk(popped[0])
	} else {
		c.w.BulkArray(popped...)
	}
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
