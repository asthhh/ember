package server

import (
	"time"

	"github.com/yourname/ember/internal/store"
)

// cmdRewriteAOF compacts the append-only file (see aof.Rewrite).
func cmdRewriteAOF(s *Server, c *client, args []string) {
	if s.aof == nil {
		c.w.Error("ERR AOF is disabled, start the server with -appendonly=true")
		return
	}
	start := time.Now()
	before := s.aof.Size()
	if err := s.aof.Rewrite(s.dump); err != nil {
		s.log.Error("AOF rewrite failed", "err", err)
		c.w.Error("ERR AOF rewrite failed: " + err.Error())
		return
	}
	s.log.Info("AOF rewritten", "bytes_before", before, "bytes_after", s.aof.Size(),
		"took", time.Since(start).Round(time.Millisecond))
	c.w.Simple("Append only file rewritten")
}

// rewriteBatch caps the size of one command in a rewritten AOF, so a list of
// a million items becomes many RPUSHes instead of one gigantic one. Redis
// uses the same number (AOF_REWRITE_ITEMS_PER_CMD).
const rewriteBatch = 64

// dump emits the shortest sequence of commands that rebuilds the dataset.
func (s *Server) dump(emit func(args []string) error) error {
	var err error
	batched := func(cmd, key string, items []string, per int) {
		for i := 0; i < len(items) && err == nil; i += per {
			end := min(i+per, len(items))
			err = emit(append([]string{cmd, key}, items[i:end]...))
		}
	}
	s.db.ForEach(func(key string, v *store.Value, expireAt int64) {
		if err != nil {
			return
		}
		switch v.Kind {
		case store.String:
			err = emit([]string{"SET", key, v.Str})
		case store.List:
			items := make([]string, v.List.Len())
			for i := range items {
				items[i] = v.List.At(i)
			}
			batched("RPUSH", key, items, rewriteBatch)
		case store.Hash:
			items := make([]string, 0, 2*len(v.Hash))
			for f, val := range v.Hash {
				items = append(items, f, val)
			}
			batched("HSET", key, items, 2*rewriteBatch)
		case store.Set:
			items := make([]string, 0, len(v.Set))
			for m := range v.Set {
				items = append(items, m)
			}
			batched("SADD", key, items, rewriteBatch)
		}
		if err == nil && expireAt != 0 {
			err = emit([]string{"PEXPIREAT", key, itoa(expireAt)})
		}
	})
	return err
}
