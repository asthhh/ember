package server

import (
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/yourname/ember/internal/aof"
	"github.com/yourname/ember/internal/resp"
)

// ---- helpers ---------------------------------------------------------------

func startServer(t *testing.T, aofPath string, policy aof.Policy) *Server {
	t.Helper()
	s, err := New(Config{Addr: "127.0.0.1:0", AOFPath: aofPath, AppendFsync: policy})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s
}

type conn struct {
	t *testing.T
	c net.Conn
	r *resp.Reader
}

func dial(t *testing.T, s *Server) *conn {
	t.Helper()
	c, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &conn{t: t, c: c, r: resp.NewReader(c)}
}

func (c *conn) send(args ...string) {
	c.t.Helper()
	if _, err := c.c.Write(resp.AppendCommand(nil, args)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *conn) read() resp.Value {
	c.t.Helper()
	c.c.SetReadDeadline(time.Now().Add(2 * time.Second))
	v, err := c.r.ReadValue()
	if err != nil {
		c.t.Fatal(err)
	}
	return v
}

// do sends a command and returns the reply formatted like redis-cli does.
func (c *conn) do(args ...string) string {
	c.t.Helper()
	c.send(args...)
	return c.read().String()
}

// is checks a series of command/reply pairs.
func (c *conn) is(want string, args ...string) {
	c.t.Helper()
	if got := c.do(args...); got != want {
		c.t.Fatalf("%s: got %s, want %s", strings.Join(args, " "), got, want)
	}
}

func sortedArray(v resp.Value) string {
	var items []string
	for _, e := range v.Array {
		items = append(items, e.Str)
	}
	sort.Strings(items)
	return strings.Join(items, ",")
}

// ---- tests -----------------------------------------------------------------

func TestConnectionCommands(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("PONG", "PING")
	c.is(`"hi"`, "PING", "hi")
	c.is(`"echo me"`, "ECHO", "echo me")
	c.is("OK", "SELECT", "0")
	c.is("(error) ERR unknown command 'NOPE', with args beginning with: 'x' ", "NOPE", "x")
	c.is("(error) ERR wrong number of arguments for 'get' command", "GET")
	c.is(`["appendonly", "no"]`, "CONFIG", "GET", "appendonly")
}

func TestStrings(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("(nil)", "GET", "k")
	c.is("OK", "SET", "k", "v")
	c.is(`"v"`, "GET", "k")
	c.is("(nil)", "SET", "k", "other", "NX")
	c.is("(nil)", "SET", "missing", "v", "XX")
	c.is(`"v"`, "SET", "k", "v2", "GET")
	c.is(`"v2"`, "GET", "k")
	c.is("(error) ERR syntax error", "SET", "k", "v", "NX", "XX")
	c.is("(error) ERR invalid expire time in 'set' command", "SET", "k", "v", "EX", "0")

	c.is("(integer) 1", "INCR", "n")
	c.is("(integer) 11", "INCRBY", "n", "10")
	c.is("(integer) 6", "DECRBY", "n", "5")
	c.is("(error) ERR value is not an integer or out of range", "INCR", "k")
	c.is("OK", "SET", "big", "9223372036854775807")
	c.is("(error) ERR increment or decrement would overflow", "INCR", "big")

	c.is("(integer) 5", "APPEND", "s", "hello")
	c.is("(integer) 11", "APPEND", "s", " world")
	c.is("(integer) 11", "STRLEN", "s")
	c.is("OK", "MSET", "a", "1", "b", "2")
	c.is(`["1", "2", (nil)]`, "MGET", "a", "b", "nope")
	c.is(`"1"`, "GETDEL", "a")
	c.is("(integer) 0", "EXISTS", "a")
}

func TestKeysAndTTL(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("OK", "SET", "user:1", "a")
	c.is("OK", "SET", "user:2", "b")
	c.is("OK", "SET", "post:1", "c")
	c.send("KEYS", "user:*")
	if got := sortedArray(c.read()); got != "user:1,user:2" {
		t.Fatalf("KEYS: %s", got)
	}
	c.is("(integer) 2", "EXISTS", "user:1", "user:1")
	c.is("(integer) 2", "DEL", "user:1", "user:2", "nope")
	c.is("string", "TYPE", "post:1")
	c.is("none", "TYPE", "nope")

	c.is("(integer) -1", "TTL", "post:1")
	c.is("(integer) -2", "TTL", "nope")
	c.is("(integer) 1", "EXPIRE", "post:1", "100")
	c.is("(integer) 100", "TTL", "post:1")
	c.is("(integer) 1", "PERSIST", "post:1")
	c.is("(integer) -1", "TTL", "post:1")

	c.is("OK", "SET", "short", "v", "PX", "50")
	time.Sleep(80 * time.Millisecond)
	c.is("(nil)", "GET", "short")

	c.is("OK", "RENAME", "post:1", "post:2")
	c.is(`"c"`, "GET", "post:2")
	c.is("(error) ERR no such key", "RENAME", "nope", "x")
	c.is("(integer) 1", "DBSIZE")
}

func TestWrongType(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("(integer) 1", "LPUSH", "list", "a")
	want := "(error) WRONGTYPE Operation against a key holding the wrong kind of value"
	c.is(want, "GET", "list")
	c.is(want, "HSET", "list", "f", "v")
	c.is(want, "SADD", "list", "m")
	c.is(want, "INCR", "list")
}

func TestLists(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("(integer) 3", "LPUSH", "l", "a", "b", "c")
	c.is("(integer) 5", "RPUSH", "l", "d", "e")
	c.is(`["c", "b", "a", "d", "e"]`, "LRANGE", "l", "0", "-1")
	c.is(`["d", "e"]`, "LRANGE", "l", "-2", "100")
	c.is("[]", "LRANGE", "l", "10", "20")
	c.is(`"a"`, "LINDEX", "l", "2")
	c.is(`"e"`, "LINDEX", "l", "-1")
	c.is(`"c"`, "LPOP", "l")
	c.is(`["e", "d"]`, "RPOP", "l", "2")
	c.is("(integer) 2", "LLEN", "l")
	c.is(`["b", "a"]`, "LPOP", "l", "10")
	c.is("(integer) 0", "EXISTS", "l") // empty lists disappear
	c.is("(nil)", "LPOP", "l")
}

func TestHashes(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("(integer) 2", "HSET", "h", "name", "Alice", "age", "30")
	c.is("(integer) 0", "HSET", "h", "age", "31")
	c.is(`"31"`, "HGET", "h", "age")
	c.is("(nil)", "HGET", "h", "nope")
	c.is("(integer) 1", "HEXISTS", "h", "name")
	c.is("(integer) 2", "HLEN", "h")
	c.is("(integer) 41", "HINCRBY", "h", "age", "10")
	c.send("HKEYS", "h")
	if got := sortedArray(c.read()); got != "age,name" {
		t.Fatalf("HKEYS: %s", got)
	}
	c.send("HGETALL", "h")
	if got := len(c.read().Array); got != 4 {
		t.Fatalf("HGETALL returned %d items", got)
	}
	c.is("(integer) 2", "HDEL", "h", "name", "age", "nope")
	c.is("(integer) 0", "EXISTS", "h")
}

func TestSets(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.is("(integer) 3", "SADD", "s", "a", "b", "c")
	c.is("(integer) 0", "SADD", "s", "a")
	c.is("(integer) 1", "SISMEMBER", "s", "b")
	c.is("(integer) 3", "SCARD", "s")
	c.send("SMEMBERS", "s")
	if got := sortedArray(c.read()); got != "a,b,c" {
		t.Fatalf("SMEMBERS: %s", got)
	}
	c.is("(integer) 1", "SREM", "s", "a")
	c.send("SPOP", "s", "5")
	if got := sortedArray(c.read()); got != "b,c" {
		t.Fatalf("SPOP: %s", got)
	}
	c.is("(integer) 0", "EXISTS", "s")
}

func TestPipelining(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	var batch []byte
	for i := 0; i < 1000; i++ {
		batch = resp.AppendCommand(batch, []string{"INCR", "n"})
	}
	if _, err := c.c.Write(batch); err != nil { // 1000 commands, one write
		t.Fatal(err)
	}
	for i := 1; i <= 1000; i++ {
		if v := c.read(); v.Int != int64(i) {
			t.Fatalf("reply %d: got %s", i, v)
		}
	}
}

func TestInlineCommands(t *testing.T) {
	s := startServer(t, "", 0)
	c := dial(t, s)
	c.c.Write([]byte("SET greeting hello\r\nGET greeting\r\n"))
	if v := c.read(); v.Str != "OK" {
		t.Fatalf("got %s", v)
	}
	if v := c.read(); v.Str != "hello" {
		t.Fatalf("got %s", v)
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	c := dial(t, startServer(t, "", 0))
	c.c.Write([]byte("*1\r\n$abc\r\n"))
	if v := c.read(); !strings.Contains(v.Str, "Protocol error") {
		t.Fatalf("got %s", v)
	}
	c.c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.r.ReadValue(); err == nil {
		t.Fatal("connection should be closed")
	}
}

func TestPubSub(t *testing.T) {
	s := startServer(t, "", 0)
	sub := dial(t, s)
	pub := dial(t, s)

	sub.is(`["subscribe", "news", (integer) 1]`, "SUBSCRIBE", "news")
	sub.is(`["psubscribe", "chat.*", (integer) 2]`, "PSUBSCRIBE", "chat.*")
	sub.is("(error) ERR Can't execute 'get': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context", "GET", "x")

	pub.is("(integer) 1", "PUBLISH", "news", "hello")
	if got := sub.read().String(); got != `["message", "news", "hello"]` {
		t.Fatalf("got %s", got)
	}
	pub.is("(integer) 1", "PUBLISH", "chat.go", "hi")
	if got := sub.read().String(); got != `["pmessage", "chat.*", "chat.go", "hi"]` {
		t.Fatalf("got %s", got)
	}
	pub.is("(integer) 0", "PUBLISH", "nobody", "x")

	sub.is(`["unsubscribe", "news", (integer) 1]`, "UNSUBSCRIBE")
	sub.is(`["punsubscribe", "chat.*", (integer) 0]`, "PUNSUBSCRIBE")
	sub.is("PONG", "PING") // back to normal mode
}

func TestAOFRestoresData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	s := startServer(t, path, aof.Always)
	c := dial(t, s)
	c.is("OK", "SET", "name", "ember")
	c.is("OK", "SET", "session", "x", "EX", "1000")
	c.is("(integer) 3", "RPUSH", "queue", "a", "b", "c")
	c.is(`"a"`, "LPOP", "queue")
	c.is("(integer) 2", "HSET", "h", "f1", "v1", "f2", "v2")
	c.is("(integer) 3", "SADD", "s", "x", "y", "z")
	c.send("SPOP", "s")
	popped := c.read().Str
	for i := 0; i < 10; i++ {
		c.do("INCR", "counter")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	c2 := dial(t, startServer(t, path, aof.Always))
	c2.is(`"ember"`, "GET", "name")
	c2.is(`["b", "c"]`, "LRANGE", "queue", "0", "-1")
	c2.is(`"v2"`, "HGET", "h", "f2")
	c2.is("(integer) 2", "SCARD", "s")
	c2.is("(integer) 0", "SISMEMBER", "s", popped) // SPOP was logged as SREM
	c2.is(`"10"`, "GET", "counter")
	c2.send("TTL", "session")
	if v := c2.read(); v.Int < 990 || v.Int > 1000 {
		t.Fatalf("TTL after restart: %s", v)
	}
}

func TestAOFStoresAbsoluteDeadlines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	s := startServer(t, path, aof.Always)
	c := dial(t, s)
	c.is("OK", "SET", "k", "v", "EX", "100")
	c.is("(integer) 1", "EXPIRE", "k", "200")
	s.Close()
	data, _ := os.ReadFile(path)
	if strings.Contains(string(data), "EX") && !strings.Contains(string(data), "PXAT") {
		t.Fatalf("relative TTL leaked into the AOF:\n%q", data)
	}
	if !strings.Contains(string(data), "PEXPIREAT") {
		t.Fatalf("EXPIRE must be logged as PEXPIREAT:\n%q", data)
	}
}

func TestAOFRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	s := startServer(t, path, aof.EverySec)
	c := dial(t, s)
	for i := 0; i < 500; i++ {
		c.do("INCR", "n")
	}
	for i := 0; i < 200; i++ {
		c.do("RPUSH", "list", "item")
	}
	c.is("OK", "SET", "ttl", "v", "PX", "100000")
	c.is("Append only file rewritten", "BGREWRITEAOF")
	c.is("OK", "SET", "after", "rewrite") // must land in the new file
	s.Close()

	data, _ := os.ReadFile(path)
	if n := strings.Count(string(data), "INCR"); n != 0 {
		t.Fatalf("rewritten AOF still has %d INCRs", n)
	}
	if n := strings.Count(string(data), "RPUSH"); n != 4 { // 200 items / 64 per command
		t.Fatalf("want 4 batched RPUSH commands, got %d", n)
	}

	c2 := dial(t, startServer(t, path, aof.EverySec))
	c2.is(`"500"`, "GET", "n")
	c2.is("(integer) 200", "LLEN", "list")
	c2.is(`"rewrite"`, "GET", "after")
	c2.send("PTTL", "ttl")
	if v := c2.read(); v.Int <= 0 {
		t.Fatalf("TTL lost in rewrite: %s", v)
	}
}

func TestAOFTruncatedTailIsRecovered(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	s := startServer(t, path, aof.Always)
	dial(t, s).is("OK", "SET", "safe", "yes")
	s.Close()

	// Simulate a crash in the middle of writing the next command.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString("*3\r\n$3\r\nSET\r\n$4\r\nlost\r\n$3\r\nab")
	f.Close()

	c := dial(t, startServer(t, path, aof.Always))
	c.is(`"yes"`, "GET", "safe")
	c.is("(integer) 0", "EXISTS", "lost")
}

func TestAOFCorruptionIsReported(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	os.WriteFile(path, []byte("*1\r\n$4\r\nPING\r\ngarbage\r\n*1\r\n$4\r\nPING\r\n"), 0o644)
	if _, err := New(Config{Addr: "127.0.0.1:0", AOFPath: path}); err == nil {
		t.Fatal("a corrupted AOF must stop the server from starting")
	}
}

func TestConcurrentClients(t *testing.T) {
	s := startServer(t, filepath.Join(t.TempDir(), "c.aof"), aof.EverySec)
	sub := dial(t, s)
	sub.is(`["subscribe", "events", (integer) 1]`, "SUBSCRIBE", "events")

	const clients, perClient = 20, 200
	done := make(chan error, clients)
	for i := 0; i < clients; i++ {
		go func() {
			nc, err := net.Dial("tcp", s.Addr().String())
			if err != nil {
				done <- err
				return
			}
			defer nc.Close()
			r := resp.NewReader(nc)
			for j := 0; j < perClient; j++ {
				for _, cmd := range [][]string{{"INCR", "hits"}, {"RPUSH", "log", "x"}, {"PUBLISH", "events", "e"}} {
					nc.Write(resp.AppendCommand(nil, cmd))
					if _, err := r.ReadValue(); err != nil {
						done <- err
						return
					}
				}
			}
			done <- nil
		}()
	}
	for i := 0; i < clients; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < clients*perClient; i++ { // every message reached the subscriber
		sub.read()
	}
	c := dial(t, s)
	c.is("(integer) 4000", "LLEN", "log")
	c.is(`"4000"`, "GET", "hits")
}
