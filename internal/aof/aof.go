// Package aof implements the append-only file: every command that changes
// data is appended to a log, and on startup the log is replayed to rebuild
// the dataset.
//
// The file is plain RESP, exactly the bytes a client would send, so you can
// inspect it with `cat` or replay it with `redis-cli --pipe < appendonly.aof`.
package aof

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/yourname/ember/internal/resp"
)

// Policy says when data is forced to disk with fsync. Writing to a file only
// puts bytes into the OS page cache; until fsync, a power loss can lose them.
type Policy int

const (
	// EverySec fsyncs once per second: you can lose up to ~1s of writes,
	// and throughput stays high. This is the Redis default.
	EverySec Policy = iota
	// Always fsyncs before replying to every write: nothing acknowledged is
	// ever lost, but every write waits for the disk.
	Always
	// No never fsyncs and lets the OS decide (usually within ~30s).
	No
)

func ParsePolicy(s string) (Policy, error) {
	switch strings.ToLower(s) {
	case "everysec":
		return EverySec, nil
	case "always":
		return Always, nil
	case "no":
		return No, nil
	}
	return 0, fmt.Errorf("unknown appendfsync policy %q (want always, everysec or no)", s)
}

func (p Policy) String() string {
	return [...]string{"everysec", "always", "no"}[p]
}

type AOF struct {
	mu     sync.Mutex
	path   string
	policy Policy
	f      *os.File
	w      *bufio.Writer
	buf    []byte

	quit chan struct{}
	done chan struct{}
}

// Open opens (or creates) the file for appending. Call Load first.
func Open(path string, policy Policy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	a := &AOF{
		path:   path,
		policy: policy,
		f:      f,
		w:      bufio.NewWriterSize(f, 64<<10),
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go a.syncLoop()
	return a, nil
}

// Append logs one command. The server calls it while holding its global
// lock, so the order in the file is exactly the order of execution.
func (a *AOF) Append(args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.buf = resp.AppendCommand(a.buf[:0], args)
	if _, err := a.w.Write(a.buf); err != nil {
		return err
	}
	if a.policy == Always {
		if err := a.w.Flush(); err != nil {
			return err
		}
		return a.f.Sync()
	}
	return nil
}

// syncLoop flushes the buffer every second, and also fsyncs with EverySec.
func (a *AOF) syncLoop() {
	defer close(a.done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.quit:
			return
		case <-t.C:
			a.mu.Lock()
			err := a.w.Flush()
			if err == nil && a.policy == EverySec {
				err = a.f.Sync()
			}
			a.mu.Unlock()
			_ = err // nothing better to do here; the next Append reports it
		}
	}
}

// Size returns the current size of the log in bytes.
func (a *AOF) Size() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	st, err := a.f.Stat()
	if err != nil {
		return 0
	}
	return st.Size() + int64(a.w.Buffered())
}

// Close flushes and fsyncs everything and closes the file.
func (a *AOF) Close() error {
	close(a.quit)
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.w.Flush()
	if serr := a.f.Sync(); err == nil {
		err = serr
	}
	if cerr := a.f.Close(); err == nil {
		err = cerr
	}
	return err
}

type LoadResult struct {
	Commands     int
	Truncated    bool  // the file ended in the middle of a command
	DroppedBytes int64 // how many bytes of that incomplete command were cut off
}

// Load replays the file at path, calling apply for every command. A missing
// file is fine: it means an empty database.
//
// If the server crashed in the middle of a write, the file ends with half a
// command. That is expected, so Load cuts the file back to the last complete
// command instead of refusing to start (Redis's aof-load-truncated option).
// Garbage in the middle of the file is a real corruption and is reported.
func Load(path string, apply func(args []string)) (LoadResult, error) {
	var res LoadResult
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return res, nil
	}
	if err != nil {
		return res, err
	}
	defer f.Close()

	r := resp.NewReader(f)
	r.Strict = true
	var good int64 // offset right after the last complete command
	for {
		args, err := r.ReadCommand()
		switch {
		case err == nil:
			apply(args)
			res.Commands++
			good = r.Offset()
			continue
		case err == io.EOF:
			return res, nil
		case errors.Is(err, io.ErrUnexpectedEOF):
			st, serr := f.Stat()
			if serr != nil {
				return res, serr
			}
			res.Truncated = true
			res.DroppedBytes = st.Size() - good
			return res, os.Truncate(path, good)
		default:
			return res, fmt.Errorf("%s is corrupted near byte %d: %w", path, good, err)
		}
	}
}

// Rewrite replaces the log with the shortest one that produces the current
// dataset. After a million INCRs on one key the log holds a million
// commands; after a rewrite it holds a single SET.
//
// dump must emit commands that rebuild the dataset. The new file is written
// next to the old one and atomically renamed over it, so a crash during the
// rewrite leaves the old, still valid, file in place.
//
// Real Redis does this in a forked child process while it keeps serving
// clients. Here the caller holds the server lock for the whole rewrite,
// which is simpler but pauses the server for large datasets.
func (a *AOF) Rewrite(dump func(emit func(args []string) error) error) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	tmp := a.path + ".rewrite"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 64<<10)
	var buf []byte
	err = dump(func(args []string) error {
		buf = resp.AppendCommand(buf[:0], args)
		_, err := w.Write(buf)
		return err
	})
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, a.path)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}

	nf, err := os.OpenFile(a.path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	old := a.f
	// Anything still buffered for the old file is already part of the
	// snapshot we just wrote, so it is safe to drop it.
	a.w.Reset(nf)
	a.f = nf
	old.Close()
	syncDir(filepath.Dir(a.path)) // make the rename itself durable
	return nil
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
