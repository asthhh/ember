package resp

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestReadCommandMultiBulk(t *testing.T) {
	r := NewReader(strings.NewReader("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$12\r\nhello\r\nworld\r\n"))
	got, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	// A bulk string may contain \r\n: the length prefix says where it ends.
	want := []string{"SET", "key", "hello\r\nworld"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestReadCommandInline(t *testing.T) {
	r := NewReader(strings.NewReader("\r\nSET  a   1\r\nPING\n"))
	for _, want := range [][]string{{"SET", "a", "1"}, {"PING"}} {
		got, err := r.ReadCommand()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	if _, err := r.ReadCommand(); err != io.EOF {
		t.Fatalf("want io.EOF at the end, got %v", err)
	}
}

func TestReadCommandPipelined(t *testing.T) {
	var buf []byte
	for i := 0; i < 100; i++ {
		buf = AppendCommand(buf, []string{"INCR", "counter"})
	}
	r := NewReader(bytes.NewReader(buf))
	for i := 0; i < 100; i++ {
		if _, err := r.ReadCommand(); err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
	}
	if r.Offset() != int64(len(buf)) {
		t.Fatalf("offset %d, want %d", r.Offset(), len(buf))
	}
}

func TestReadCommandErrors(t *testing.T) {
	cases := map[string]string{
		"bad array length": "*x\r\n",
		"bad bulk length":  "*1\r\n$-5\r\n",
		"missing dollar":   "*1\r\n+OK\r\n",
		"missing CRLF":     "*1\r\n$2\r\nabXY",
	}
	for name, in := range cases {
		_, err := NewReader(strings.NewReader(in)).ReadCommand()
		var pe *ProtocolError
		if !errors.As(err, &pe) {
			t.Errorf("%s: want ProtocolError, got %v", name, err)
		}
	}
}

func TestTruncatedInputIsUnexpectedEOF(t *testing.T) {
	full := string(AppendCommand(nil, []string{"SET", "key", "value"}))
	for i := 1; i < len(full); i++ {
		_, err := NewReader(strings.NewReader(full[:i])).ReadCommand()
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("cut at %d: want ErrUnexpectedEOF, got %v", i, err)
		}
	}
}

func TestStrictRejectsInline(t *testing.T) {
	r := NewReader(strings.NewReader("SET a 1\r\n"))
	r.Strict = true
	var pe *ProtocolError
	if _, err := r.ReadCommand(); !errors.As(err, &pe) {
		t.Fatalf("want ProtocolError, got %v", err)
	}
}

func TestWriterAndReadValueRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.Simple("OK")
	w.Error("ERR bad\r\nthing")
	w.Int(-42)
	w.Bulk("")
	w.Null()
	w.Array(2)
	w.Bulk("a")
	w.Int(1)
	w.NullArray()
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}

	r := NewReader(&buf)
	want := []string{`OK`, `(error) ERR bad  thing`, `(integer) -42`, `""`, `(nil)`, `["a", (integer) 1]`, `(nil)`}
	for _, w := range want {
		v, err := r.ReadValue()
		if err != nil {
			t.Fatal(err)
		}
		if v.String() != w {
			t.Fatalf("got %s, want %s", v, w)
		}
	}
}
