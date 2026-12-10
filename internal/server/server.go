// Package server accepts TCP connections, parses commands and runs them
// against the keyspace.
package server

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yourname/ember/internal/aof"
	"github.com/yourname/ember/internal/resp"
	"github.com/yourname/ember/internal/store"
)

const Version = "0.1.0"

type Config struct {
	Addr        string     // e.g. ":6380"
	AOFPath     string     // empty disables persistence
	AppendFsync aof.Policy // when to fsync the AOF
	Logger      *slog.Logger
}

type Server struct {
	cfg Config
	log *slog.Logger

	// mu is our "single thread". Every command that touches the keyspace
	// runs while holding it, so commands execute one at a time, exactly as
	// in Redis. Goroutines still give us concurrent network I/O: parsing
	// and writing replies happen outside the lock.
	mu      sync.Mutex
	db      *store.DB
	aof     *aof.AOF
	loading bool // replaying the AOF: don't log commands back into it

	ps pubsub

	ln        net.Listener
	clientsMu sync.Mutex
	clients   map[int64]*client
	closed    bool
	nextID    atomic.Int64
	wg        sync.WaitGroup
	quit      chan struct{}
	closeOnce sync.Once
	closeErr  error

	started    time.Time
	totalCmds  atomic.Int64
	totalConns atomic.Int64
}

// New creates a server and, if persistence is on, replays the AOF.
func New(cfg Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{
		cfg:     cfg,
		log:     cfg.Logger,
		db:      store.New(),
		clients: map[int64]*client{},
		quit:    make(chan struct{}),
		started: time.Now(),
	}
	s.ps.init()
	if cfg.AOFPath != "" {
		if err := s.loadAOF(); err != nil {
			return nil, err
		}
		a, err := aof.Open(cfg.AOFPath, cfg.AppendFsync)
		if err != nil {
			return nil, err
		}
		s.aof = a
	}
	s.wg.Add(1)
	go s.cron()
	return s, nil
}

func (s *Server) loadAOF() error {
	start := time.Now()
	fake := newClient(0, nil, io.Discard, nil) // replies go nowhere
	s.loading = true
	res, err := aof.Load(s.cfg.AOFPath, func(args []string) { s.dispatch(fake, args) })
	s.loading = false
	if err != nil {
		return fmt.Errorf("loading AOF: %w", err)
	}
	if res.Truncated {
		s.log.Warn("AOF ended with an incomplete command (crash during a write?), cut it off",
			"dropped_bytes", res.DroppedBytes)
	}
	s.log.Info("AOF loaded", "commands", res.Commands, "keys", s.db.Len(),
		"took", time.Since(start).Round(time.Millisecond))
	return nil
}

// Listen opens the listening socket. Use Addr to learn the port when
// Config.Addr ends with ":0".
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *Server) Addr() net.Addr { return s.ln.Addr() }

func (s *Server) ListenAndServe() error {
	if err := s.Listen(); err != nil {
		return err
	}
	return s.Serve()
}

// Serve accepts connections until Close is called. Every connection gets its
// own goroutine; that is the Go way to do what Redis does with epoll.
func (s *Server) Serve() error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil
			default:
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return err
		}
		c := s.track(conn)
		if c == nil {
			conn.Close()
			return nil
		}
		go s.handle(c)
	}
}

// Close stops accepting connections, disconnects clients, and flushes the
// AOF to disk. It is safe to call more than once; every call waits until
// shutdown is complete.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		close(s.quit)
		if s.ln != nil {
			s.ln.Close()
		}
		s.clientsMu.Lock()
		s.closed = true
		for _, c := range s.clients {
			c.conn.Close()
		}
		s.clientsMu.Unlock()
		s.wg.Wait()
		if s.aof != nil {
			s.closeErr = s.aof.Close()
		}
	})
	return s.closeErr
}

func (s *Server) track(conn net.Conn) *client {
	s.clientsMu.Lock()
	defer s.clientsMu.Unlock()
	if s.closed {
		return nil
	}
	c := newClient(s.nextID.Add(1), conn, conn, conn)
	s.clients[c.id] = c
	s.wg.Add(1)
	s.totalConns.Add(1)
	return c
}

func (s *Server) untrack(c *client) {
	s.clientsMu.Lock()
	delete(s.clients, c.id)
	s.clientsMu.Unlock()
}

// handle runs the read-execute-reply loop of one connection.
func (s *Server) handle(c *client) {
	defer s.wg.Done()
	defer func() {
		s.ps.unsubscribeAll(c)
		s.untrack(c)
		c.conn.Close()
	}()
	for {
		args, err := c.r.ReadCommand()
		if err != nil {
			var pe *resp.ProtocolError
			if errors.As(err, &pe) {
				c.wmu.Lock()
				c.w.Error("ERR " + pe.Error())
				c.w.Flush()
				c.wmu.Unlock()
			}
			return
		}
		c.wmu.Lock()
		s.dispatch(c, args)
		// Pipelining: if the client already sent more commands, keep the
		// replies in the buffer and send them all in one write later.
		var werr error
		if c.r.Buffered() == 0 {
			werr = c.w.Flush()
		}
		c.wmu.Unlock()
		if werr != nil || c.closeAfterReply {
			return
		}
	}
}

// dispatch looks the command up, validates it and runs it.
func (s *Server) dispatch(c *client, args []string) {
	name := strings.ToLower(args[0])
	cmd, ok := commands[name]
	if !ok {
		c.w.Error(fmt.Sprintf("ERR unknown command '%s', with args beginning with: %s",
			args[0], quoteArgs(args[1:])))
		return
	}
	if (cmd.arity > 0 && len(args) != cmd.arity) || (cmd.arity < 0 && len(args) < -cmd.arity) {
		c.w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", cmd.name))
		return
	}
	if c.subCount() > 0 && cmd.flags&flagPubSub == 0 {
		c.w.Error(fmt.Sprintf("ERR Can't execute '%s': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context", cmd.name))
		return
	}
	if !s.loading {
		s.totalCmds.Add(1)
	}
	if cmd.flags&flagNoLock != 0 {
		cmd.fn(s, c, args)
		return
	}
	s.mu.Lock()
	cmd.fn(s, c, args)
	s.mu.Unlock()
}

// propagate appends a write command to the AOF. Handlers call it after a
// successful change, sometimes with a rewritten command: SET ... EX 10 is
// logged with an absolute deadline, SPOP is logged as SREM of what it popped.
// It must be called with s.mu held, so that file order = execution order.
func (s *Server) propagate(args ...string) {
	if s.aof == nil || s.loading {
		return
	}
	if err := s.aof.Append(args); err != nil {
		s.log.Error("AOF write failed", "err", err)
	}
}

// cron runs background jobs, like serverCron in Redis.
func (s *Server) cron() {
	defer s.wg.Done()
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-s.quit:
			return
		case <-t.C:
			s.mu.Lock()
			s.db.ActiveExpireCycle(25 * time.Millisecond)
			s.mu.Unlock()
		}
	}
}

func quoteArgs(args []string) string {
	var b strings.Builder
	for _, a := range args {
		if b.Len() > 128 {
			break
		}
		fmt.Fprintf(&b, "'%s' ", a)
	}
	return b.String()
}

// client is the state of one connection.
type client struct {
	id   int64
	conn net.Conn
	r    *resp.Reader

	// wmu guards w. Normally only the client's own goroutine writes, but
	// PUBLISH from another connection writes messages to subscribers.
	wmu sync.Mutex
	w   *resp.Writer

	name     string
	channels map[string]struct{} // SUBSCRIBE
	patterns map[string]struct{} // PSUBSCRIBE

	closeAfterReply bool // set by QUIT
}

func newClient(id int64, conn net.Conn, w io.Writer, r io.Reader) *client {
	c := &client{
		id:       id,
		conn:     conn,
		w:        resp.NewWriter(w),
		channels: map[string]struct{}{},
		patterns: map[string]struct{}{},
	}
	if r != nil {
		c.r = resp.NewReader(r)
	}
	return c
}

func (c *client) subCount() int { return len(c.channels) + len(c.patterns) }
