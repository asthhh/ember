package resp

import (
	"bufio"
	"io"
	"strconv"
	"strings"
)

// Writer encodes replies. It buffers everything until Flush, so a batch of
// pipelined replies goes out in a single write() system call.
//
// Write errors are sticky inside bufio.Writer, so the methods do not return
// them: the first failure is reported by Flush.
type Writer struct {
	bw *bufio.Writer
}

func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriterSize(w, bufSize)}
}

// Simple writes +OK style status replies. s must not contain \r or \n.
func (w *Writer) Simple(s string) { w.line('+', s) }

// Error writes an error reply. By convention it starts with an uppercase
// code: "ERR ...", "WRONGTYPE ...".
func (w *Writer) Error(s string) {
	// Error text can echo user input; a raw newline would break the protocol.
	s = strings.NewReplacer("\r", " ", "\n", " ").Replace(s)
	w.line('-', s)
}

func (w *Writer) Int(n int64) {
	w.bw.WriteByte(':')
	w.bw.WriteString(strconv.FormatInt(n, 10))
	w.bw.WriteString("\r\n")
}

func (w *Writer) Bulk(s string) {
	w.header('$', len(s))
	w.bw.WriteString(s)
	w.bw.WriteString("\r\n")
}

// Null writes the nil bulk string, which clients show as (nil).
func (w *Writer) Null() { w.bw.WriteString("$-1\r\n") }

// NullArray writes the nil array.
func (w *Writer) NullArray() { w.bw.WriteString("*-1\r\n") }

// Array writes an array header. The caller then writes exactly n values.
func (w *Writer) Array(n int) { w.header('*', n) }

// BulkArray writes an array of bulk strings.
func (w *Writer) BulkArray(items ...string) {
	w.Array(len(items))
	for _, s := range items {
		w.Bulk(s)
	}
}

func (w *Writer) Flush() error { return w.bw.Flush() }

func (w *Writer) line(prefix byte, s string) {
	w.bw.WriteByte(prefix)
	w.bw.WriteString(s)
	w.bw.WriteString("\r\n")
}

func (w *Writer) header(prefix byte, n int) {
	w.bw.WriteByte(prefix)
	w.bw.WriteString(strconv.Itoa(n))
	w.bw.WriteString("\r\n")
}

// AppendCommand encodes a command as a RESP array of bulk strings and
// appends it to dst. Clients use it to send commands; the AOF uses it to
// store them, so the file on disk is exactly what a client would send.
func AppendCommand(dst []byte, args []string) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(len(args)), 10)
	dst = append(dst, '\r', '\n')
	for _, a := range args {
		dst = append(dst, '$')
		dst = strconv.AppendInt(dst, int64(len(a)), 10)
		dst = append(dst, '\r', '\n')
		dst = append(dst, a...)
		dst = append(dst, '\r', '\n')
	}
	return dst
}
