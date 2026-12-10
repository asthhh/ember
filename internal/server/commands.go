package server

import (
	"fmt"
	"math"
	"net"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/yourname/ember/internal/glob"
	"github.com/yourname/ember/internal/store"
)

type cmdFlags uint8

const (
	flagNoLock cmdFlags = 1 << iota // does not touch the keyspace: runs without s.mu
	flagPubSub                      // allowed while the client is subscribed
)

type command struct {
	name string
	// arity follows the Redis convention: a positive number is the exact
	// argument count including the command name, a negative one is a minimum.
	// GET is 2 (GET key), DEL is -2 (DEL key [key ...]).
	arity int
	flags cmdFlags
	fn    func(s *Server, c *client, args []string)
}

// commands is the command table. It is filled in init() because some
// handlers (COMMAND COUNT) refer to the table itself.
var commands map[string]*command

func init() {
	commands = map[string]*command{}
	add := func(name string, arity int, flags cmdFlags, fn func(*Server, *client, []string)) {
		commands[name] = &command{name: name, arity: arity, flags: flags, fn: fn}
	}

	// connection and server
	add("ping", -1, flagNoLock|flagPubSub, cmdPing)
	add("echo", 2, flagNoLock, cmdEcho)
	add("quit", -1, flagNoLock|flagPubSub, cmdQuit)
	add("select", 2, flagNoLock, cmdSelect)
	add("command", -1, flagNoLock, cmdCommand)
	add("client", -2, 0, cmdClient)
	add("config", -2, 0, cmdConfig)
	add("info", -1, 0, cmdInfo)
	add("dbsize", 1, 0, cmdDBSize)
	add("flushdb", -1, 0, cmdFlush)
	add("flushall", -1, 0, cmdFlush)
	add("bgrewriteaof", 1, 0, cmdRewriteAOF)

	// keys
	add("del", -2, 0, cmdDel)
	add("unlink", -2, 0, cmdDel)
	add("exists", -2, 0, cmdExists)
	add("type", 2, 0, cmdType)
	add("keys", 2, 0, cmdKeys)
	add("rename", 3, 0, cmdRename)
	add("expire", 3, 0, cmdExpire)
	add("pexpire", 3, 0, cmdExpire)
	add("expireat", 3, 0, cmdExpire)
	add("pexpireat", 3, 0, cmdExpire)
	add("ttl", 2, 0, cmdTTL)
	add("pttl", 2, 0, cmdTTL)
	add("persist", 2, 0, cmdPersist)

	// strings
	add("get", 2, 0, cmdGet)
	add("set", -3, 0, cmdSet)
	add("setnx", 3, 0, cmdSetNX)
	add("getdel", 2, 0, cmdGetDel)
	add("mget", -2, 0, cmdMGet)
	add("mset", -3, 0, cmdMSet)
	add("incr", 2, 0, cmdIncr)
	add("decr", 2, 0, cmdIncr)
	add("incrby", 3, 0, cmdIncr)
	add("decrby", 3, 0, cmdIncr)
	add("append", 3, 0, cmdAppend)
	add("strlen", 2, 0, cmdStrlen)

	// lists, hashes, sets: see types.go
	add("lpush", -3, 0, cmdPush)
	add("rpush", -3, 0, cmdPush)
	add("lpop", -2, 0, cmdPop)
	add("rpop", -2, 0, cmdPop)
	add("llen", 2, 0, cmdLLen)
	add("lrange", 4, 0, cmdLRange)
	add("lindex", 3, 0, cmdLIndex)

	add("hset", -4, 0, cmdHSet)
	add("hget", 3, 0, cmdHGet)
	add("hdel", -3, 0, cmdHDel)
	add("hgetall", 2, 0, cmdHGetAll)
	add("hexists", 3, 0, cmdHExists)
	add("hlen", 2, 0, cmdHLen)
	add("hkeys", 2, 0, cmdHKeys)
	add("hvals", 2, 0, cmdHVals)
	add("hincrby", 4, 0, cmdHIncrBy)

	add("sadd", -3, 0, cmdSAdd)
	add("srem", -3, 0, cmdSRem)
	add("smembers", 2, 0, cmdSMembers)
	add("sismember", 3, 0, cmdSIsMember)
	add("scard", 2, 0, cmdSCard)
	add("spop", -2, 0, cmdSPop)

	// pub/sub: see pubsub.go
	add("publish", 3, flagNoLock, cmdPublish)
	add("subscribe", -2, flagNoLock|flagPubSub, cmdSubscribe)
	add("unsubscribe", -1, flagNoLock|flagPubSub, cmdUnsubscribe)
	add("psubscribe", -2, flagNoLock|flagPubSub, cmdPSubscribe)
	add("punsubscribe", -1, flagNoLock|flagPubSub, cmdPUnsubscribe)
}

const (
	errWrongType = "WRONGTYPE Operation against a key holding the wrong kind of value"
	errNotInt    = "ERR value is not an integer or out of range"
	errSyntax    = "ERR syntax error"
	errOverflow  = "ERR increment or decrement would overflow"
)

func parseInt(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// lookup returns the value of key if it has the expected type. A missing key
// gives (nil, true). A key of another type gives (nil, false) after replying
// WRONGTYPE, so the handler just returns.
func (s *Server) lookup(c *client, key string, kind store.Kind) (*store.Value, bool) {
	v := s.db.Get(key)
	if v != nil && v.Kind != kind {
		c.w.Error(errWrongType)
		return nil, false
	}
	return v, true
}

// ---- connection and server ------------------------------------------------

func cmdPing(s *Server, c *client, args []string) {
	if len(args) > 2 {
		c.w.Error("ERR wrong number of arguments for 'ping' command")
		return
	}
	if c.subCount() > 0 { // in subscribe mode replies must be arrays
		msg := ""
		if len(args) == 2 {
			msg = args[1]
		}
		c.w.BulkArray("pong", msg)
		return
	}
	if len(args) == 2 {
		c.w.Bulk(args[1])
		return
	}
	c.w.Simple("PONG")
}

func cmdEcho(s *Server, c *client, args []string) { c.w.Bulk(args[1]) }

func cmdQuit(s *Server, c *client, args []string) {
	c.w.Simple("OK")
	c.closeAfterReply = true
}

func cmdSelect(s *Server, c *client, args []string) {
	if args[1] != "0" {
		c.w.Error("ERR DB index is out of range (ember has a single database)")
		return
	}
	c.w.Simple("OK")
}

// cmdCommand answers the introspection that redis-cli runs on connect.
// An empty reply simply means "no hints", and the client carries on.
func cmdCommand(s *Server, c *client, args []string) {
	if len(args) > 1 && strings.EqualFold(args[1], "count") {
		c.w.Int(int64(len(commands)))
		return
	}
	c.w.Array(0)
}

func cmdClient(s *Server, c *client, args []string) {
	switch strings.ToLower(args[1]) {
	case "setname":
		if len(args) != 3 {
			c.w.Error(errSyntax)
			return
		}
		c.name = args[2]
		c.w.Simple("OK")
	case "getname":
		if c.name == "" {
			c.w.Null()
		} else {
			c.w.Bulk(c.name)
		}
	case "id":
		c.w.Int(c.id)
	case "setinfo":
		c.w.Simple("OK")
	case "list":
		var b strings.Builder
		s.clientsMu.Lock()
		ids := make([]int64, 0, len(s.clients))
		for id := range s.clients {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			cl := s.clients[id]
			fmt.Fprintf(&b, "id=%d addr=%s name=%s sub=%d psub=%d\n",
				cl.id, cl.conn.RemoteAddr(), cl.name, len(cl.channels), len(cl.patterns))
		}
		s.clientsMu.Unlock()
		c.w.Bulk(b.String())
	default:
		c.w.Error(fmt.Sprintf("ERR unknown subcommand '%s'", args[1]))
	}
}

// cmdConfig answers CONFIG GET with read-only values. redis-benchmark asks
// for "save" and "appendonly" before it starts.
func cmdConfig(s *Server, c *client, args []string) {
	switch strings.ToLower(args[1]) {
	case "get":
		if len(args) != 3 {
			c.w.Error("ERR wrong number of arguments for 'config|get' command")
			return
		}
		appendonly := "no"
		if s.aof != nil {
			appendonly = "yes"
		}
		params := map[string]string{
			"appendonly":  appendonly,
			"appendfsync": s.cfg.AppendFsync.String(),
			"save":        "",
			"databases":   "1",
		}
		names := make([]string, 0, len(params))
		for k := range params {
			if glob.Match(strings.ToLower(args[2]), k) {
				names = append(names, k)
			}
		}
		sort.Strings(names)
		c.w.Array(2 * len(names))
		for _, k := range names {
			c.w.Bulk(k)
			c.w.Bulk(params[k])
		}
	case "resetstat":
		c.w.Simple("OK")
	default:
		c.w.Error("ERR CONFIG " + strings.ToUpper(args[1]) + " is not supported by ember")
	}
}

func cmdInfo(s *Server, c *client, args []string) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	port := 0
	if s.ln != nil {
		if a, ok := s.ln.Addr().(*net.TCPAddr); ok {
			port = a.Port
		}
	}
	s.clientsMu.Lock()
	connected := len(s.clients)
	s.clientsMu.Unlock()
	channels, patterns := s.ps.counts()
	aofEnabled, aofSize := 0, int64(0)
	if s.aof != nil {
		aofEnabled, aofSize = 1, s.aof.Size()
	}

	want := "all" // INFO [section]: one section, or all of them
	if len(args) > 1 {
		want = strings.ToLower(args[1])
	}
	var b strings.Builder
	section := func(name string, kv ...any) {
		if want != "all" && want != "default" && want != "everything" && want != strings.ToLower(name) {
			return
		}
		fmt.Fprintf(&b, "# %s\r\n", name)
		for i := 0; i < len(kv); i += 2 {
			fmt.Fprintf(&b, "%v:%v\r\n", kv[i], kv[i+1])
		}
		b.WriteString("\r\n")
	}
	section("Server",
		"redis_version", "7.2.0", // some clients check this to pick features
		"ember_version", Version,
		"redis_mode", "standalone",
		"os", runtime.GOOS+" "+runtime.GOARCH,
		"go_version", runtime.Version(),
		"process_id", os.Getpid(),
		"tcp_port", port,
		"uptime_in_seconds", int64(time.Since(s.started).Seconds()))
	section("Clients", "connected_clients", connected)
	section("Memory", "used_memory", ms.HeapAlloc, "used_memory_sys", ms.Sys)
	section("Persistence", "aof_enabled", aofEnabled, "aof_current_size", aofSize,
		"aof_fsync", s.cfg.AppendFsync.String())
	section("Stats",
		"total_connections_received", s.totalConns.Load(),
		"total_commands_processed", s.totalCmds.Load(),
		"expired_keys", s.db.ExpiredKeys,
		"pubsub_channels", channels,
		"pubsub_patterns", patterns)
	section("Keyspace", "db0", fmt.Sprintf("keys=%d,expires=%d", s.db.Len(), s.db.ExpiresLen()))
	c.w.Bulk(strings.TrimSuffix(b.String(), "\r\n"))
}

func cmdDBSize(s *Server, c *client, args []string) { c.w.Int(int64(s.db.Len())) }

func cmdFlush(s *Server, c *client, args []string) {
	s.db.Flush()
	s.propagate("FLUSHALL")
	c.w.Simple("OK")
}

// ---- keys ------------------------------------------------------------------

func cmdDel(s *Server, c *client, args []string) {
	n := 0
	for _, k := range args[1:] {
		if s.db.Delete(k) {
			n++
		}
	}
	if n > 0 {
		s.propagate(append([]string{"DEL"}, args[1:]...)...)
	}
	c.w.Int(int64(n))
}

func cmdExists(s *Server, c *client, args []string) {
	n := 0
	for _, k := range args[1:] {
		if s.db.Get(k) != nil {
			n++
		}
	}
	c.w.Int(int64(n))
}

func cmdType(s *Server, c *client, args []string) {
	if v := s.db.Get(args[1]); v != nil {
		c.w.Simple(v.Kind.String())
	} else {
		c.w.Simple("none")
	}
}

func cmdKeys(s *Server, c *client, args []string) {
	c.w.BulkArray(s.db.Keys(args[1])...)
}

func cmdRename(s *Server, c *client, args []string) {
	if !s.db.Rename(args[1], args[2]) {
		c.w.Error("ERR no such key")
		return
	}
	s.propagate("RENAME", args[1], args[2])
	c.w.Simple("OK")
}

// cmdExpire implements EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT.
//
// Whatever the variant, the AOF gets PEXPIREAT with an absolute deadline.
// "EXPIRE k 10" replayed tomorrow would keep the key 10 more seconds;
// "PEXPIREAT k <timestamp>" replayed tomorrow correctly finds it expired.
func cmdExpire(s *Server, c *client, args []string) {
	name := strings.ToLower(args[0])
	n, ok := parseInt(args[2])
	if !ok {
		c.w.Error(errNotInt)
		return
	}
	unit := int64(1)
	if name == "expire" || name == "expireat" {
		unit = 1000
	}
	if n > math.MaxInt64/unit || n < math.MinInt64/unit {
		c.w.Error("ERR invalid expire time in '" + name + "' command")
		return
	}
	at := n * unit
	if name == "expire" || name == "pexpire" {
		now := s.db.Now()
		if at > math.MaxInt64-now {
			c.w.Error("ERR invalid expire time in '" + name + "' command")
			return
		}
		at += now
	}
	key := args[1]
	if s.db.Get(key) == nil {
		c.w.Int(0)
		return
	}
	if at <= s.db.Now() {
		s.db.Delete(key) // a deadline in the past deletes the key right away
		s.propagate("DEL", key)
		c.w.Int(1)
		return
	}
	s.db.SetExpire(key, at)
	s.propagate("PEXPIREAT", key, itoa(at))
	c.w.Int(1)
}

func cmdTTL(s *Server, c *client, args []string) {
	key := args[1]
	if s.db.Get(key) == nil {
		c.w.Int(-2)
		return
	}
	at := s.db.ExpireAt(key)
	if at == 0 {
		c.w.Int(-1)
		return
	}
	ms := max(at-s.db.Now(), 0)
	if strings.EqualFold(args[0], "ttl") {
		c.w.Int((ms + 500) / 1000)
	} else {
		c.w.Int(ms)
	}
}

func cmdPersist(s *Server, c *client, args []string) {
	if !s.db.Persist(args[1]) {
		c.w.Int(0)
		return
	}
	s.propagate("PERSIST", args[1])
	c.w.Int(1)
}

// ---- strings ---------------------------------------------------------------

func cmdGet(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.String)
	switch {
	case !ok:
	case v == nil:
		c.w.Null()
	default:
		c.w.Bulk(v.Str)
	}
}

// cmdSet: SET key value [NX | XX] [GET] [EX s | PX ms | EXAT ts | PXAT ms-ts | KEEPTTL]
func cmdSet(s *Server, c *client, args []string) {
	key, val := args[1], args[2]
	var nx, xx, get, keepTTL, hasExpire bool
	var expireAt int64
	for i := 3; i < len(args); i++ {
		opt := strings.ToUpper(args[i])
		switch {
		case opt == "NX" && !xx:
			nx = true
		case opt == "XX" && !nx:
			xx = true
		case opt == "GET":
			get = true
		case opt == "KEEPTTL" && !hasExpire:
			keepTTL = true
		case (opt == "EX" || opt == "PX" || opt == "EXAT" || opt == "PXAT") &&
			!keepTTL && !hasExpire && i+1 < len(args):
			i++
			n, ok := parseInt(args[i])
			if !ok {
				c.w.Error(errNotInt)
				return
			}
			now := s.db.Now()
			bad := n <= 0
			switch opt {
			case "EX":
				bad = bad || n > (math.MaxInt64-now)/1000
				expireAt = now + n*1000
			case "PX":
				bad = bad || n > math.MaxInt64-now
				expireAt = now + n
			case "EXAT":
				bad = bad || n > math.MaxInt64/1000
				expireAt = n * 1000
			case "PXAT":
				expireAt = n
			}
			if bad {
				c.w.Error("ERR invalid expire time in 'set' command")
				return
			}
			hasExpire = true
		default:
			c.w.Error(errSyntax)
			return
		}
	}

	old := s.db.Get(key)
	if get && old != nil && old.Kind != store.String {
		c.w.Error(errWrongType)
		return
	}
	reply := func() {
		switch {
		case !get:
			c.w.Simple("OK")
		case old == nil:
			c.w.Null()
		default:
			c.w.Bulk(old.Str)
		}
	}
	if (nx && old != nil) || (xx && old == nil) {
		if get {
			reply()
		} else {
			c.w.Null()
		}
		return
	}

	oldAt := s.db.ExpireAt(key)
	s.db.Set(key, store.NewString(val))
	switch {
	case hasExpire:
		s.db.SetExpire(key, expireAt)
		s.propagate("SET", key, val, "PXAT", itoa(expireAt))
	case keepTTL && oldAt != 0:
		s.db.SetExpire(key, oldAt)
		s.propagate("SET", key, val, "KEEPTTL")
	default:
		s.propagate("SET", key, val)
	}
	reply()
}

func cmdSetNX(s *Server, c *client, args []string) {
	if s.db.Get(args[1]) != nil {
		c.w.Int(0)
		return
	}
	s.db.Set(args[1], store.NewString(args[2]))
	s.propagate("SET", args[1], args[2])
	c.w.Int(1)
}

func cmdGetDel(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.String)
	switch {
	case !ok:
	case v == nil:
		c.w.Null()
	default:
		s.db.Delete(args[1])
		s.propagate("DEL", args[1])
		c.w.Bulk(v.Str)
	}
}

func cmdMGet(s *Server, c *client, args []string) {
	c.w.Array(len(args) - 1)
	for _, k := range args[1:] {
		if v := s.db.Get(k); v != nil && v.Kind == store.String {
			c.w.Bulk(v.Str)
		} else {
			c.w.Null() // MGET never fails: missing keys and other types are nil
		}
	}
}

func cmdMSet(s *Server, c *client, args []string) {
	if (len(args)-1)%2 != 0 {
		c.w.Error("ERR wrong number of arguments for 'mset' command")
		return
	}
	for i := 1; i < len(args); i += 2 {
		s.db.Set(args[i], store.NewString(args[i+1]))
	}
	s.propagate(args...)
	c.w.Simple("OK")
}

// cmdIncr implements INCR, DECR, INCRBY and DECRBY.
// Redis strings that look like integers can be used as counters.
func cmdIncr(s *Server, c *client, args []string) {
	delta := int64(1)
	name := strings.ToLower(args[0])
	if name == "incrby" || name == "decrby" {
		n, ok := parseInt(args[2])
		if !ok {
			c.w.Error(errNotInt)
			return
		}
		delta = n
	}
	if name == "decr" || name == "decrby" {
		if delta == math.MinInt64 {
			c.w.Error("ERR decrement would overflow")
			return
		}
		delta = -delta
	}
	key := args[1]
	v, ok := s.lookup(c, key, store.String)
	if !ok {
		return
	}
	var cur int64
	if v != nil {
		if cur, ok = parseInt(v.Str); !ok {
			c.w.Error(errNotInt)
			return
		}
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		c.w.Error(errOverflow)
		return
	}
	cur += delta
	if v == nil {
		s.db.Set(key, store.NewString(itoa(cur)))
	} else {
		v.Str = itoa(cur) // in place: keeps the TTL, like Redis
	}
	s.propagate(args...)
	c.w.Int(cur)
}

func cmdAppend(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.String)
	if !ok {
		return
	}
	if v == nil {
		v = store.NewString("")
		s.db.Set(args[1], v)
	}
	v.Str += args[2]
	s.propagate(args...)
	c.w.Int(int64(len(v.Str)))
}

func cmdStrlen(s *Server, c *client, args []string) {
	v, ok := s.lookup(c, args[1], store.String)
	switch {
	case !ok:
	case v == nil:
		c.w.Int(0)
	default:
		c.w.Int(int64(len(v.Str)))
	}
}
