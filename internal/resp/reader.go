// Package resp implements RESP2, the Redis Serialization Protocol: the wire
// format spoken by redis-cli and every Redis client library.
//
//	+OK\r\n                           simple string
//	-ERR something\r\n                error
//	:42\r\n                           integer
//	$5\r\nhello\r\n                   bulk string ($-1\r\n means nil)
//	*2\r\n$3\r\nGET\r\n$1\r\nk\r\n    array (clients send every command like this)
//
// The format is text-based but length-prefixed: a bulk string announces its
// size up front, so the reader never has to scan the payload for delimiters
// and values may contain any bytes, including \r\n.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
)

const (
	MaxBulkLen  = 512 << 20 // 512 MB, the same limit Redis uses
	MaxArrayLen = 1 << 20
	bufSize     = 64 << 10 // also the longest inline command we accept
)

// ProtocolError means the peer sent bytes that are not valid RESP. The server
// replies with it and closes the connection, as Redis does.
type ProtocolError struct{ msg string }

func (e *ProtocolError) Error() string { return "Protocol error: " + e.msg }

func protoErr(format string, a ...any) error {
	return &ProtocolError{msg: fmt.Sprintf(format, a...)}
}

// Reader parses RESP from a stream.
type Reader struct {
	br  *bufio.Reader
	off int64

	// Strict rejects inline commands. The AOF loader sets it: a file that
	// does not start with '*' is corrupted, not something typed in telnet.
	Strict bool
}

func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, bufSize)}
}

// Offset returns how many bytes have been consumed so far. The AOF loader
// uses it to find where the last complete command ends.
func (r *Reader) Offset() int64 { return r.off }

// Buffered reports how many bytes were already read from the socket but not
// parsed yet. If it is > 0 the client is pipelining: more commands are waiting,
// so the server can postpone flushing replies and send them in one write.
func (r *Reader) Buffered() int { return r.br.Buffered() }

// ReadCommand reads one command. It accepts both forms Redis accepts:
//   - a RESP array of bulk strings, which is what client libraries send;
//   - an inline command such as "SET a 1\r\n", which is what you type in
//     telnet or netcat.
func (r *Reader) ReadCommand() ([]string, error) {
	for {
		b, err := r.br.Peek(1)
		if err != nil {
			return nil, err
		}
		var args []string
		switch {
		case b[0] == '*':
			args, err = r.readMultiBulk()
		case r.Strict:
			return nil, protoErr("expected '*', got '%c'", b[0])
		default:
			args, err = r.readInline()
		}
		if err != nil || len(args) > 0 {
			return args, err
		}
		// An empty line or "*0": nothing to execute, keep reading.
	}
}

func (r *Reader) readInline() ([]string, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	fields := bytes.Fields(line)
	args := make([]string, len(fields))
	for i, f := range fields {
		args[i] = string(f)
	}
	return args, nil
}

func (r *Reader) readMultiBulk() ([]string, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, eofIsUnexpected(err)
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n > MaxArrayLen {
		return nil, protoErr("invalid multibulk length")
	}
	if n <= 0 {
		return nil, nil
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		s, err := r.readBulk()
		if err != nil {
			return nil, err
		}
		args = append(args, s)
	}
	return args, nil
}

func (r *Reader) readBulk() (string, error) {
	line, err := r.readLine()
	if err != nil {
		return "", eofIsUnexpected(err)
	}
	if len(line) == 0 || line[0] != '$' {
		return "", protoErr("expected '$', got '%s'", preview(line))
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 0 || n > MaxBulkLen {
		return "", protoErr("invalid bulk length")
	}
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r.br, buf); err != nil {
		return "", eofIsUnexpected(err)
	}
	r.off += int64(n + 2)
	if buf[n] != '\r' || buf[n+1] != '\n' {
		return "", protoErr("expected CRLF after bulk string")
	}
	return string(buf[:n]), nil
}

// readLine returns the next line without its line ending. The returned slice
// points into the read buffer and is only valid until the next read.
func (r *Reader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, protoErr("too big inline request")
		}
		if err == io.EOF && len(line) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	r.off += int64(len(line))
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

// Value is any RESP value. Servers do not need it (they only read commands),
// but clients and tests do.
type Value struct {
	Type  byte // '+', '-', ':', '$' or '*'
	Str   string
	Int   int64
	Null  bool
	Array []Value
}

// ReadValue reads one reply of any type.
func (r *Reader) ReadValue() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, protoErr("empty line")
	}
	v := Value{Type: line[0]}
	body := string(line[1:])
	switch v.Type {
	case '+', '-':
		v.Str = body
	case ':':
		if v.Int, err = strconv.ParseInt(body, 10, 64); err != nil {
			return v, protoErr("invalid integer %q", body)
		}
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return v, protoErr("invalid bulk length")
		}
		if n < 0 {
			v.Null = true
			return v, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r.br, buf); err != nil {
			return v, eofIsUnexpected(err)
		}
		r.off += int64(n + 2)
		v.Str = string(buf[:n])
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return v, protoErr("invalid array length")
		}
		if n < 0 {
			v.Null = true
			return v, nil
		}
		v.Array = make([]Value, n)
		for i := range v.Array {
			if v.Array[i], err = r.ReadValue(); err != nil {
				return v, eofIsUnexpected(err)
			}
		}
	default:
		return v, protoErr("unknown type byte %q", v.Type)
	}
	return v, nil
}

// String formats a value roughly the way redis-cli prints it.
func (v Value) String() string {
	switch {
	case v.Null:
		return "(nil)"
	case v.Type == '+':
		return v.Str
	case v.Type == '-':
		return "(error) " + v.Str
	case v.Type == ':':
		return "(integer) " + strconv.FormatInt(v.Int, 10)
	case v.Type == '$':
		return strconv.Quote(v.Str)
	case v.Type == '*':
		var b bytes.Buffer
		b.WriteByte('[')
		for i, e := range v.Array {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(e.String())
		}
		b.WriteByte(']')
		return b.String()
	}
	return "?"
}

func eofIsUnexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

func preview(b []byte) string {
	if len(b) > 20 {
		return string(b[:20]) + "..."
	}
	return string(b)
}
