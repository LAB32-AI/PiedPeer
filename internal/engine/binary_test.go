package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The engine program is looked at each time before it is started: the
// one the config file names and the one found on the PATH alike. (Finding
// of a later review: a path named in the config file was used because a
// file was there, and nothing looked again when the engine was started.)
func TestEngineIsCheckedBeforeItIsStarted(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "llama-server")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	old := trusted
	defer func() { trusted = old }()
	var asked []string
	var fail error
	real := "" // where the check says the file really is; "" = where it was asked
	trusted = func(p string, account int) (string, error) {
		if account != os.Getuid() {
			t.Errorf("checked for user %d", account)
		}
		asked = append(asked, p)
		if fail != nil {
			return "", fail
		}
		if real != "" {
			return real, nil
		}
		return p, nil
	}
	// Named in the config file.
	l := &Llama{Binary: bin}
	if got, err := l.binary(); err != nil || got != bin || len(asked) != 1 || asked[0] != bin {
		t.Fatalf("named: %q %v, asked %q", got, err, asked)
	}
	// Found on the PATH.
	t.Setenv("PATH", dir)
	asked = nil
	if got, err := (&Llama{}).binary(); err != nil || got != bin || len(asked) != 1 || asked[0] != bin {
		t.Fatalf("found: %q %v, asked %q", got, err, asked)
	}
	// What is started is the file the check arrived at, not the name that
	// was given (a link could be pointed elsewhere after the check).
	real = "/the/real/llama-server"
	if got, err := l.binary(); err != nil || got != real {
		t.Fatalf("through a link: %q %v", got, err)
	}
	real = ""
	// Not trusted: not returned, either way, and the reason is passed on.
	fail = errors.New("the members of group 50 can write to /x (mode 775)")
	for _, l := range []*Llama{{Binary: bin}, {}} {
		got, err := l.binary()
		if err == nil || got != "" || !strings.Contains(err.Error(), "the engine "+bin+" is not started: the members of group 50 can write to /x (mode 775)") {
			t.Errorf("not trusted (%q): %q %v", l.Binary, got, err)
		}
	}
	// Finding of a later review: a restart did not look again. Every
	// start, the first and each restart, goes through launch, and launch
	// looks right before it runs anything: an engine that passed once and
	// does not pass now is not started again.
	fail, asked = nil, nil
	started, err := l.binary()
	if err != nil {
		t.Fatal(err)
	}
	fail, asked = errors.New("every user of this computer can write to /x (mode 777)"), nil
	rl := &Llama{Binary: bin, ModelPath: filepath.Join(dir, "m.gguf")}
	if err := rl.launch(started); err == nil || !strings.Contains(err.Error(), "is not started: every user of this computer can write to /x") || len(asked) != 1 || asked[0] != started {
		t.Errorf("launch after the engine stopped passing: %v, asked %q", err, asked)
	}
	if rl.cmd != nil {
		t.Error("a process was started")
	}
	// Start gives the same refusal and starts nothing.
	if err := (&Llama{Binary: bin, ModelPath: filepath.Join(dir, "m.gguf")}).Start(t.Context()); err == nil || !strings.Contains(err.Error(), "is not started") {
		t.Errorf("Start: %v", err)
	}
}

// An engine named in the config file that is gone (an upgrade of
// llama.cpp moves it): the node says so and how to go on, and does not
// take another engine from the PATH in its place.
func TestNamedEngineThatIsGoneIsSaidPlainly(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "llama-server")
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "llama-server"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", other)
	got, err := (&Llama{Binary: bin}).binary()
	if err == nil || got != "" {
		t.Fatalf("a named engine that is gone gave %q", got)
	}
	for _, want := range []string{"engine.llama_server_path = " + bin, "is not there", "upgrade of llama.cpp", "service install"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the message lacks %q: %v", want, err)
		}
	}
	if _, err := (&Llama{Binary: dir}).binary(); err == nil {
		t.Error("a folder was taken as the engine")
	}
}
