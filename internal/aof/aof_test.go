package aof

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestAppendAndLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, err := Open(path, Always)
	if err != nil {
		t.Fatal(err)
	}
	cmds := [][]string{{"SET", "k", "v"}, {"RPUSH", "l", "a", "b"}, {"SET", "bin", "a\r\nb"}}
	for _, c := range cmds {
		if err := a.Append(c); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	var got [][]string
	res, err := Load(path, func(args []string) { got = append(got, args) })
	if err != nil || res.Truncated || res.Commands != 3 {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if !reflect.DeepEqual(got, cmds) {
		t.Fatalf("got %q", got)
	}
}

func TestLoadMissingFileIsEmpty(t *testing.T) {
	res, err := Load(filepath.Join(t.TempDir(), "nope.aof"), func([]string) { t.Fatal("no commands expected") })
	if err != nil || res.Commands != 0 {
		t.Fatalf("res=%+v err=%v", res, err)
	}
}

func TestLoadTruncatesTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	good := "*1\r\n$4\r\nPING\r\n"
	os.WriteFile(path, []byte(good+"*2\r\n$3\r\nGET"), 0o644)
	res, err := Load(path, func([]string) {})
	if err != nil || !res.Truncated || res.Commands != 1 {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	data, _ := os.ReadFile(path)
	if string(data) != good {
		t.Fatalf("file not truncated to the last good command: %q", data)
	}
}

func TestRewriteReplacesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, _ := Open(path, EverySec)
	for i := 0; i < 100; i++ {
		a.Append([]string{"INCR", "n"})
	}
	err := a.Rewrite(func(emit func([]string) error) error { return emit([]string{"SET", "n", "100"}) })
	if err != nil {
		t.Fatal(err)
	}
	a.Append([]string{"INCR", "n"})
	a.Close()
	var got [][]string
	Load(path, func(args []string) { got = append(got, args) })
	want := [][]string{{"SET", "n", "100"}, {"INCR", "n"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q", got)
	}
}

func TestParsePolicy(t *testing.T) {
	for _, s := range []string{"always", "EverySec", "no"} {
		if _, err := ParsePolicy(s); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ParsePolicy("sometimes"); err == nil {
		t.Fatal("want error")
	}
}
