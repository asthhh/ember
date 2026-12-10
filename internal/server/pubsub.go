package server

import (
	"sort"
	"sync"

	"github.com/yourname/ember/internal/glob"
)

// pubsub is fire-and-forget messaging: PUBLISH delivers a message to every
// client subscribed right now, and nothing is stored. A client that was
// offline simply misses it.
//
// It has its own lock because it never touches the keyspace: a slow
// subscriber must not stall SET and GET for everybody else.
type pubsub struct {
	mu       sync.RWMutex
	channels map[string]map[*client]struct{}
	patterns map[string]map[*client]struct{}
}

func (p *pubsub) init() {
	p.channels = map[string]map[*client]struct{}{}
	p.patterns = map[string]map[*client]struct{}{}
}

func (p *pubsub) counts() (channels, patterns int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.channels), len(p.patterns)
}

// add and remove keep two indexes in sync: server-wide (who listens to this
// channel?) and per client (what does this client listen to?).
func (p *pubsub) add(index map[string]map[*client]struct{}, mine map[string]struct{}, c *client, name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := mine[name]; ok {
		return
	}
	mine[name] = struct{}{}
	if index[name] == nil {
		index[name] = map[*client]struct{}{}
	}
	index[name][c] = struct{}{}
}

func (p *pubsub) remove(index map[string]map[*client]struct{}, mine map[string]struct{}, c *client, name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(mine, name)
	if subs := index[name]; subs != nil {
		delete(subs, c)
		if len(subs) == 0 {
			delete(index, name)
		}
	}
}

func (p *pubsub) unsubscribeAll(c *client) {
	for ch := range c.channels {
		p.remove(p.channels, c.channels, c, ch)
	}
	for pat := range c.patterns {
		p.remove(p.patterns, c.patterns, c, pat)
	}
}

func cmdSubscribe(s *Server, c *client, args []string) {
	for _, ch := range args[1:] {
		s.ps.add(s.ps.channels, c.channels, c, ch)
		c.w.Array(3)
		c.w.Bulk("subscribe")
		c.w.Bulk(ch)
		c.w.Int(int64(c.subCount()))
	}
}

func cmdPSubscribe(s *Server, c *client, args []string) {
	for _, pat := range args[1:] {
		s.ps.add(s.ps.patterns, c.patterns, c, pat)
		c.w.Array(3)
		c.w.Bulk("psubscribe")
		c.w.Bulk(pat)
		c.w.Int(int64(c.subCount()))
	}
}

func cmdUnsubscribe(s *Server, c *client, args []string) {
	unsubscribe(s, c, args, s.ps.channels, c.channels, "unsubscribe")
}

func cmdPUnsubscribe(s *Server, c *client, args []string) {
	unsubscribe(s, c, args, s.ps.patterns, c.patterns, "punsubscribe")
}

// unsubscribe without arguments leaves everything of that kind.
func unsubscribe(s *Server, c *client, args []string, index map[string]map[*client]struct{}, mine map[string]struct{}, kind string) {
	names := args[1:]
	if len(names) == 0 {
		for n := range mine {
			names = append(names, n)
		}
		sort.Strings(names)
	}
	if len(names) == 0 {
		c.w.Array(3)
		c.w.Bulk(kind)
		c.w.Null()
		c.w.Int(int64(c.subCount()))
		return
	}
	for _, n := range names {
		s.ps.remove(index, mine, c, n)
		c.w.Array(3)
		c.w.Bulk(kind)
		c.w.Bulk(n)
		c.w.Int(int64(c.subCount()))
	}
}

// cmdPublish delivers a message and replies with how many clients got it.
func cmdPublish(s *Server, c *client, args []string) {
	channel, msg := args[1], args[2]
	type delivery struct {
		to      *client
		pattern string // empty for a direct channel subscription
	}
	var out []delivery
	s.ps.mu.RLock()
	for sub := range s.ps.channels[channel] {
		out = append(out, delivery{to: sub})
	}
	for pat, subs := range s.ps.patterns {
		if glob.Match(pat, channel) {
			for sub := range subs {
				out = append(out, delivery{to: sub, pattern: pat})
			}
		}
	}
	s.ps.mu.RUnlock()

	// Write outside the pubsub lock. This cannot deadlock on wmu: we hold
	// the publisher's wmu, but a subscriber is never the publisher, because
	// a client in subscribe mode is not allowed to run PUBLISH.
	for _, d := range out {
		d.to.wmu.Lock()
		if d.pattern == "" {
			d.to.w.BulkArray("message", channel, msg)
		} else {
			d.to.w.BulkArray("pmessage", d.pattern, channel, msg)
		}
		d.to.w.Flush()
		d.to.wmu.Unlock()
	}
	c.w.Int(int64(len(out)))
}
