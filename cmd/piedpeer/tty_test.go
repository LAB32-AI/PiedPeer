//go:build darwin || linux

package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/LAB32-AI/PiedPeer/internal/group"
)

// ttyTestEcho returns what the terminal showed since the last call: what
// arrives at the terminal program's side within a moment.
func ttyTestEcho(t *testing.T, master *os.File) string {
	t.Helper()
	fd := int(master.Fd())
	var out []byte
	buf := make([]byte, 4096)
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
		fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
		if n, _ := unix.Poll(fds, 50); n > 0 {
			m, err := unix.Read(fd, buf)
			if err != nil || m == 0 {
				break
			}
			out = append(out, buf[:m]...)
		}
	}
	return string(out)
}

// "group join" at a terminal (S24, R2-LOCAL-3): the token is not shown
// while it is typed or pasted, and a token longer than a terminal line
// (1,023 characters on macOS, where a longer paste hung the command)
// arrives whole. Afterwards the terminal is as it was.
func TestTokenAtATerminalIsHiddenAndNotCutAtALine(t *testing.T) {
	master, tty := ttyTestPair(t)
	fd := int(tty.Fd())
	before, err := unix.IoctlGetTermios(fd, ttyGet)
	if err != nil {
		t.Fatal(err)
	}
	if before.Lflag&unix.ECHO == 0 || before.Lflag&unix.ICANON == 0 {
		t.Fatalf("the new terminal does not show input line by line: flags %#x", before.Lflag)
	}
	// Control: this terminal shows what is typed, and the test sees it.
	if _, err := master.Write([]byte("shown\n")); err != nil {
		t.Fatal(err)
	}
	if echo := ttyTestEcho(t, master); !strings.Contains(echo, "shown") {
		t.Fatalf("control: the terminal showed %q for typed text", echo)
	}
	line := make([]byte, 16)
	if n, _ := tty.Read(line); string(line[:n]) != "shown\n" {
		t.Fatalf("control: read %q", line[:n])
	}

	token := "inv1." + strings.Repeat("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_", group.MaxTokenLen/64-1)
	if len(token) <= 3*terminalLine {
		t.Fatalf("the token of this test has %d characters", len(token))
	}
	restore, ok := hideInput(tty)
	if !ok {
		t.Fatal("the terminal's mode could not be changed")
	}
	wrote := make(chan error, 1)
	go func() { // the paste, with a correction and Enter, as a terminal sends them
		_, err := master.Write([]byte(token + "X\x7f\r"))
		wrote <- err
	}()
	got, err := typedToken(tty)
	restore()
	if err != nil {
		t.Fatal(err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	if got != token {
		t.Errorf("%d characters arrived of a token of %d", len(got), len(token))
	}
	if echo := ttyTestEcho(t, master); strings.Contains(echo, "inv1") || strings.Contains(echo, "0123") || len(echo) > 8 {
		t.Errorf("the terminal showed %d characters while the token was pasted", len(echo))
	}
	after, err := unix.IoctlGetTermios(fd, ttyGet)
	if err != nil {
		t.Fatal(err)
	}
	if *after != *before {
		t.Errorf("the terminal's mode was not put back: flags %#x, before %#x", after.Lflag, before.Lflag)
	}
	// What is not a terminal is left alone.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if _, ok := hideInput(r); ok {
		t.Error("a pipe was taken for a terminal")
	}
}

// What is left of a paste after the token's line does not stay in the
// terminal for the shell: putting the mode back drops it.
func TestRestOfAPasteIsDropped(t *testing.T) {
	master, tty := ttyTestPair(t)
	restore, ok := hideInput(tty)
	if !ok {
		t.Fatal("the terminal's mode could not be changed")
	}
	if _, err := master.Write([]byte("inv1.abc\rrm -rf something\r")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // all of it is in the terminal
	got, err := typedToken(tty)
	restore()
	if err != nil || got != "inv1.abc" {
		t.Fatalf("read %d characters, %v", len(got), err)
	}
	fds := []unix.PollFd{{Fd: int32(tty.Fd()), Events: unix.POLLIN}}
	if n, _ := unix.Poll(fds, 200); n > 0 {
		rest := make([]byte, 64)
		m, _ := unix.Read(int(tty.Fd()), rest)
		t.Errorf("%d characters of the paste were left in the terminal", m)
	}
}

func TestTypedToken(t *testing.T) {
	long := "inv1." + strings.Repeat("a", group.MaxTokenLen-5)
	for _, c := range []struct {
		name, in, want string
		fail           bool
	}{
		{"Enter", "inv1.abc\rnext", "inv1.abc", false},
		{"new line", "inv1.abc\nnext", "inv1.abc", false},
		{"Ctrl-D", "inv1.abc\x04", "inv1.abc", false},
		{"end of input", "inv1.abc", "inv1.abc", false},
		{"spaces", "  inv1.abc \r", "inv1.abc", false},
		{"backspace", "inv1.abd\x7fc\r", "inv1.abc", false},
		{"backspace at the start", "\x7f\binv1.abc\r", "inv1.abc", false},
		{"Ctrl-U", "wrong\x15inv1.abc\r", "inv1.abc", false},
		{"longest token", long + "\r", long, false},
		{"empty", "\r", "", true},
		{"nothing", "", "", true},
		{"too long", long + "a\r", "", true},
		{"much too long", strings.Repeat("a", 1<<20) + "\r", "", true},
	} {
		got, err := typedToken(strings.NewReader(c.in))
		if (err != nil) != c.fail || got != c.want {
			t.Errorf("%s: got %d bytes, error %v; want %d bytes, error %v", c.name, len(got), err, len(c.want), c.fail)
		}
		if err != nil && strings.Contains(err.Error(), "inv1.") {
			t.Errorf("%s: the error holds the token", c.name)
		}
	}
	if _, err := typedToken(fixLocalFailingReader{}); err == nil {
		t.Error("a read error gave a token")
	}
	// A line that is too long is read to its end, and no more.
	r := bytes.NewReader([]byte(strings.Repeat("a", 1<<20) + "\rrest"))
	_, _ = typedToken(r)
	if r.Len() > 4096 {
		t.Errorf("%d bytes of a line that is too long were left unread", r.Len())
	}
}
