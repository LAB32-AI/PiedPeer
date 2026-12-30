package main

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/group"
)

type fixLocalFailingReader struct{}

func (fixLocalFailingReader) Read([]byte) (int, error) { return 0, errors.New("broken") }

func TestJoinToken(t *testing.T) {
	long := "inv1." + strings.Repeat("a", group.MaxTokenLen-5)
	for _, c := range []struct {
		name  string
		args  []string
		stdin string
		want  string
		fail  bool
	}{
		{"argument", []string{"inv1.abc"}, "inv1.other\n", "inv1.abc", false},
		{"standard input", nil, "inv1.abc\n", "inv1.abc", false},
		{"dash", []string{"-"}, "inv1.abc\n", "inv1.abc", false},
		{"no end of line", nil, "inv1.abc", "inv1.abc", false},
		{"spaces and CRLF", nil, "  inv1.abc \r\n", "inv1.abc", false},
		{"first line only", nil, "inv1.abc\ninv1.second\n", "inv1.abc", false},
		{"longest token", nil, long + "\n", long, false},
		{"empty", nil, "", "", true},
		{"blank line", nil, "  \n", "", true},
		{"too long", nil, long + "a\n", "", true},
		{"much too long", nil, strings.Repeat("a", 1<<20), "", true},
		{"two arguments", []string{"inv1.abc", "inv1.def"}, "", "", true},
	} {
		got, err := joinToken(c.args, strings.NewReader(c.stdin), nil)
		if (err != nil) != c.fail || got != c.want {
			t.Errorf("%s: got %d bytes, error %v; want %d bytes, error %v", c.name, len(got), err, len(c.want), c.fail)
		}
		if err != nil && strings.Contains(err.Error(), "inv1.") {
			t.Errorf("%s: the error holds the token", c.name)
		}
	}
	if _, err := joinToken(nil, fixLocalFailingReader{}, nil); err == nil {
		t.Error("a read error gave a token")
	}
	// No more is read than a token can be long.
	r := strings.NewReader(strings.Repeat("a", 1<<20))
	_, _ = joinToken(nil, r, nil)
	if read := 1<<20 - r.Len(); read > group.MaxTokenLen+64 {
		t.Errorf("%d bytes were read from standard input", read)
	}
	// The user is asked only when the token is read, and the token is
	// never written back.
	var prompt bytes.Buffer
	if _, err := joinToken([]string{"inv1.abc"}, io.MultiReader(), &prompt); err != nil || prompt.Len() != 0 {
		t.Errorf("with an argument: prompt %q, error %v", prompt.String(), err)
	}
	if _, err := joinToken(nil, strings.NewReader("inv1.secret\n"), &prompt); err != nil {
		t.Fatal(err)
	}
	if prompt.Len() == 0 || strings.Contains(prompt.String(), "secret") {
		t.Errorf("prompt %q", prompt.String())
	}
}

// A token read at a terminal that cannot be an invite: the user is told
// that it was probably cut and how to pass it whole, without the token
// or a part of it. The prompt says the same before the paste.
func TestPastedTokenThatWasCut(t *testing.T) {
	long := "inv1." + strings.Repeat("Q", 1500)
	for _, c := range []struct {
		name  string
		token string
		want  string
	}{
		{"a full line of a macOS terminal", long[:terminalLine], "looks cut off"},
		{"more than a line (Linux)", long[:1400], "looks cut off"},
		{"cut some other way", long[:300], "the paste was cut off"},
		{"not a token at all", "hello", "the paste was cut off"},
	} {
		err := pastedToken(c.token)
		if err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "pbpaste | piedpeer group join") {
			t.Errorf("%s: %v", c.name, err)
		}
		if err != nil && (strings.Contains(err.Error(), "inv1.") || strings.Contains(err.Error(), "QQQ")) {
			t.Errorf("%s: the message holds a part of the token", c.name)
		}
	}
	var prompt bytes.Buffer
	if _, err := joinToken(nil, strings.NewReader("inv1.abc\n"), &prompt); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"1023", "pbpaste | piedpeer group join", "group join < FILE", "Ctrl-C"} {
		if !strings.Contains(prompt.String(), want) {
			t.Errorf("the prompt does not say %q: %q", want, prompt.String())
		}
	}
}
