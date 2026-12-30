// Package scripts holds the tests of the shell scripts in this folder.
package scripts

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The stand-in for the program: it writes down how it was called. Nothing
// of the real program runs in these tests, no network is used, and HOME
// is a temporary folder.
const fakeProgram = `#!/bin/sh
printf '%s\n' "$*" >> "$HOME/calls.log"
if [ "$1" = setup ]; then IFS= read -r line; printf 'stdin: %s\n' "$line" >> "$HOME/calls.log"; fi
exit 0
`

type installEnv struct {
	t     *testing.T
	shell string
	home  string
	dist  string
	tty   string
	uname string
	path  string
	base  string
}

func newInstallEnv(t *testing.T, shell string) *installEnv {
	t.Helper()
	root := t.TempDir()
	e := &installEnv{t: t, shell: shell, home: filepath.Join(root, "home dir"), dist: filepath.Join(root, "dist dir"),
		tty: filepath.Join(root, "tty"), path: "/usr/bin:/bin"}
	for _, d := range []string{e.home, e.dist, filepath.Join(root, "tmp")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	var sums strings.Builder
	for _, name := range []string{"piedpeer", "piedpeer-linux-amd64", "piedpeer-linux-arm64"} {
		content := []byte(fakeProgram + "# " + name + "\n")
		if err := os.WriteFile(filepath.Join(e.dist, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(content)
		sums.WriteString(hex.EncodeToString(sum[:]) + "  " + name + "\n")
	}
	e.write(filepath.Join(e.dist, "SHA256SUMS"), sums.String())
	e.write(e.tty, "typed at the terminal\n")
	return e
}

func (e *installEnv) write(path, content string) {
	e.t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		e.t.Fatal(err)
	}
}

// run runs the script and returns what it printed and whether it succeeded.
func (e *installEnv) run(script string, args ...string) (string, bool) {
	e.t.Helper()
	if script == "" {
		var err error
		if script, err = filepath.Abs("install.sh"); err != nil {
			e.t.Fatal(err)
		}
	}
	cmd := exec.Command(e.shell, append([]string{script}, args...)...)
	cmd.Dir = filepath.Dir(e.home)
	cmd.Env = []string{"HOME=" + e.home, "PATH=" + e.path, "TMPDIR=" + filepath.Join(filepath.Dir(e.home), "tmp"), "PIEDPEER_TTY=" + e.tty}
	if e.uname != "" {
		cmd.Env = append(cmd.Env, "PIEDPEER_TEST_UNAME="+e.uname)
	}
	if e.base != "" {
		cmd.Env = append(cmd.Env, "PIEDPEER_BASE_URL="+e.base)
	}
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	return out.String(), err == nil
}

// files lists every file under the home folder.
func (e *installEnv) files() string {
	var out []string
	_ = filepath.Walk(e.home, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			rel, _ := filepath.Rel(e.home, p)
			out = append(out, rel)
		}
		return nil
	})
	sort.Strings(out)
	return strings.Join(out, " ")
}

func (e *installEnv) calls() string {
	b, _ := os.ReadFile(filepath.Join(e.home, "calls.log"))
	return string(b)
}

func (e *installEnv) tmpLeft() int {
	entries, _ := os.ReadDir(filepath.Join(filepath.Dir(e.home), "tmp"))
	return len(entries)
}

func shells() []string {
	out := []string{"/bin/sh"}
	for _, s := range []string{"/bin/dash", "/bin/bash"} {
		if _, err := os.Stat(s); err == nil {
			out = append(out, s)
		}
	}
	return out
}

func wantAll(t *testing.T, text string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(text, w) {
			t.Errorf("missing %q in:\n%s", w, text)
		}
	}
}

func TestInstallScriptSyntax(t *testing.T) {
	for _, sh := range shells() {
		if out, err := exec.Command(sh, "-n", "install.sh").CombinedOutput(); err != nil {
			t.Errorf("%s -n: %v %s", sh, err, out)
		}
	}
	// shellcheck is run when it is installed; it is not on every computer.
	if p, err := exec.LookPath("shellcheck"); err == nil {
		if out, err := exec.Command(p, "install.sh").CombinedOutput(); err != nil {
			t.Errorf("shellcheck: %s", out)
		}
	} else {
		t.Log("shellcheck is not installed: not run")
	}
	b, err := os.ReadFile("install.sh")
	if err != nil {
		t.Fatal(err)
	}
	// Nothing security-related is switched off, nothing runs as root, and
	// no address is built in.
	for _, line := range strings.Split(string(b), "\n") {
		code := strings.TrimSpace(line)
		if strings.HasPrefix(code, "#") {
			continue
		}
		for _, bad := range []string{"sudo ", "xattr", "spctl", "quarantine", "http://", "csrutil", "www.", ".com", ".org", ".io"} {
			if strings.Contains(code, bad) {
				t.Errorf("install.sh holds %q: %s", bad, line)
			}
		}
		if rest, ok := strings.CutPrefix(code[strings.Index(code+"https://", "https://"):], "https://"); ok &&
			!strings.HasPrefix(rest, "...") && !strings.HasPrefix(rest, "*") && !strings.HasPrefix(rest, "\"") {
			t.Errorf("install.sh names an address: %s", line)
		}
	}
}

// A good checksum installs: the right file, runnable, in ~/.local/bin and
// nowhere else; the PATH line is shown and no profile file is written;
// setup runs with the terminal as its input.
func TestInstallScriptInstalls(t *testing.T) {
	for _, sh := range shells() {
		e := newInstallEnv(t, sh)
		e.uname = "Darwin arm64"
		out, ok := e.run("", "--from", e.dist)
		if !ok {
			t.Fatalf("%s: %s", sh, out)
		}
		bin := filepath.Join(e.home, ".local", "bin", "piedpeer")
		got, err := os.ReadFile(bin)
		if err != nil || !strings.HasSuffix(string(got), "# piedpeer\n") {
			t.Fatalf("%s: installed file: %v", sh, err)
		}
		if st, _ := os.Stat(bin); st.Mode().Perm() != 0o755 {
			t.Errorf("%s: mode %o", sh, st.Mode().Perm())
		}
		if files := e.files(); files != ".local/bin/piedpeer calls.log" {
			t.Errorf("%s: files in the home folder: %s", sh, files)
		}
		if calls := e.calls(); calls != "version\nsetup\nstdin: typed at the terminal\n" {
			t.Errorf("%s: the program was called: %q", sh, calls)
		}
		wantAll(t, out, "Checked: piedpeer matches its SHA-256.", "Installed "+bin+".", "is not on your PATH",
			"  export PATH=\""+filepath.Join(e.home, ".local", "bin")+":$PATH\"", "This installer does not change that file.")
		if e.tmpLeft() != 0 {
			t.Errorf("%s: temporary files were left", sh)
		}

		// Again, over the old file, with the folder on the PATH and no setup.
		e.path = filepath.Join(e.home, ".local", "bin") + ":/usr/bin:/bin"
		out, ok = e.run("", "--from="+e.dist, "--no-setup")
		if !ok || strings.Contains(out, "is not on your PATH") {
			t.Errorf("%s: second install: %s", sh, out)
		}
		if calls := e.calls(); !strings.HasSuffix(calls, "stdin: typed at the terminal\nversion\n") {
			t.Errorf("%s: --no-setup still ran setup: %q", sh, calls)
		}
	}
}

func TestInstallScriptPicksTheFileOfTheSystem(t *testing.T) {
	for uname, file := range map[string]string{"Linux x86_64": "piedpeer-linux-amd64", "Linux aarch64": "piedpeer-linux-arm64", "Linux arm64": "piedpeer-linux-arm64", "Darwin x86_64": "piedpeer"} {
		e := newInstallEnv(t, "/bin/sh")
		e.uname = uname
		prefix := filepath.Join(filepath.Dir(e.home), "my prefix")
		out, ok := e.run("", "--from", e.dist, "--prefix", prefix, "--no-setup")
		got, _ := os.ReadFile(filepath.Join(prefix, "bin", "piedpeer"))
		if !ok || !strings.HasSuffix(string(got), "# "+file+"\n") {
			t.Errorf("%s: %s", uname, out)
		}
		// With --prefix nothing but the stand-in's own note is in the home folder.
		if files := e.files(); files != "calls.log" {
			t.Errorf("%s: files in the home folder: %s", uname, files)
		}
	}
	for _, uname := range []string{"Linux riscv64", "FreeBSD amd64"} {
		e := newInstallEnv(t, "/bin/sh")
		e.uname = uname
		out, ok := e.run("", "--from", e.dist)
		if ok || !strings.Contains(out, "there is no build of piedpeer for") || e.files() != "" {
			t.Errorf("%s: %s", uname, out)
		}
	}
}

// Whatever cannot be checked is not installed.
func TestInstallScriptRefuses(t *testing.T) {
	for _, sh := range shells() {
		for name, c := range map[string]struct {
			spoil func(e *installEnv)
			args  []string
			want  string
		}{
			"wrong checksum": {func(e *installEnv) { e.write(filepath.Join(e.dist, "piedpeer"), fakeProgram+"# changed\n") }, nil,
				"does not match its SHA-256 in SHA256SUMS"},
			"no line for the file": {func(e *installEnv) {
				e.write(filepath.Join(e.dist, "SHA256SUMS"), strings.Repeat("0", 64)+"  piedpeer-linux-amd64\n")
			}, nil, "SHA256SUMS has no line for piedpeer."},
			"no checksum file": {func(e *installEnv) { os.Remove(filepath.Join(e.dist, "SHA256SUMS")) }, nil,
				"has no SHA256SUMS. Without it the file cannot be checked, so nothing is installed."},
			"no file for this system": {func(e *installEnv) { os.Remove(filepath.Join(e.dist, "piedpeer")) }, nil,
				"has no file \"piedpeer\", the build for this system (Darwin, arm64). A folder made by scripts/build-release.sh holds piedpeer (macOS), piedpeer-linux-amd64 and piedpeer-linux-arm64."},
			"not a folder":   {func(e *installEnv) { e.dist = filepath.Join(e.dist, "nowhere") }, nil, "is not a folder"},
			"unknown option": {func(e *installEnv) {}, []string{"--force"}, "unknown option: --force"},
			"purge alone":    {func(e *installEnv) {}, []string{"--purge"}, "--purge goes with --uninstall"},
		} {
			e := newInstallEnv(t, sh)
			e.uname = "Darwin arm64"
			c.spoil(e)
			out, ok := e.run("", append([]string{"--from", e.dist}, c.args...)...)
			if ok || !strings.Contains(out, c.want) {
				t.Errorf("%s, %s: ok=%v\n%s", sh, name, ok, out)
			}
			if files := e.files(); files != "" {
				t.Errorf("%s, %s: something was installed or run: %s", sh, name, files)
			}
			if e.tmpLeft() != 0 {
				t.Errorf("%s, %s: temporary files were left", sh, name)
			}
		}
	}
}

// With no folder and no address the script says that the project is not
// published and how to go on. An address that is not https is refused
// before anything is fetched.
func TestInstallScriptWithoutASource(t *testing.T) {
	e := newInstallEnv(t, "/bin/sh")
	out, ok := e.run("")
	if ok || e.files() != "" {
		t.Fatalf("installed from nowhere: %s", out)
	}
	wantAll(t, out, "has no published download address yet", "sh install.sh --from dist", "PIEDPEER_BASE_URL=https://... sh install.sh", "Nothing was installed.")
	e.base = "http://127.0.0.1:9/files"
	out, ok = e.run("")
	if ok || !strings.Contains(out, "PIEDPEER_BASE_URL must start with https://") || e.files() != "" {
		t.Errorf("an http address: %s", out)
	}
	// A copy of the script next to the built files needs no --from.
	e.base = ""
	e.uname = "Linux x86_64"
	b, err := os.ReadFile("install.sh")
	if err != nil {
		t.Fatal(err)
	}
	copyOf := filepath.Join(e.dist, "install.sh")
	e.write(copyOf, string(b))
	out, ok = e.run(copyOf, "--no-setup")
	if !ok || e.files() != ".local/bin/piedpeer calls.log" {
		t.Errorf("from the script's own folder: %s", out)
	}
}

// --uninstall removes the program and has it remove its services; the
// data directory stays unless --purge is given and DELETE is typed.
func TestInstallScriptUninstall(t *testing.T) {
	for _, sh := range shells() {
		e := newInstallEnv(t, sh)
		e.uname = "Darwin arm64"
		if out, ok := e.run("", "--from", e.dist, "--no-setup"); !ok {
			t.Fatal(out)
		}
		data := filepath.Join(e.home, ".piedpeer")
		if err := os.MkdirAll(filepath.Join(data, "models"), 0o700); err != nil {
			t.Fatal(err)
		}
		e.write(filepath.Join(data, "identity.key"), "k")
		out, ok := e.run("", "--uninstall")
		if !ok || e.files() != ".piedpeer/identity.key calls.log" {
			t.Fatalf("%s: uninstall: %s\n%s", sh, e.files(), out)
		}
		wantAll(t, out, "Removed "+filepath.Join(e.home, ".local", "bin", "piedpeer"), "The data directory "+data+" is kept", "--uninstall --purge")
		if calls := e.calls(); calls != "version\nservice remove\nservice remove --relay\n" {
			t.Errorf("%s: calls %q", sh, calls)
		}
		// Twice is harmless.
		if out, ok := e.run("", "--uninstall"); !ok || !strings.Contains(out, "nothing to remove") {
			t.Errorf("%s: second uninstall: %s", sh, out)
		}
		// --purge asks; anything but DELETE keeps the directory.
		for _, typed := range []string{"yes\n", "delete\n", "\n", ""} {
			e.write(e.tty, typed)
			out, ok := e.run("", "--uninstall", "--purge")
			if _, err := os.Stat(filepath.Join(data, "identity.key")); !ok || err != nil || !strings.Contains(out, "Not deleted.") {
				t.Fatalf("%s: typed %q: %s", sh, typed, out)
			}
			wantAll(t, out, "Type DELETE and press Enter to go on")
		}
		e.write(e.tty, "DELETE\n")
		out, ok = e.run("", "--uninstall", "--purge")
		if _, err := os.Stat(data); !ok || err == nil || !strings.Contains(out, "Deleted "+data) {
			t.Fatalf("%s: purge: %s", sh, out)
		}
		// A folder that is not a data directory is never deleted.
		if err := os.MkdirAll(data, 0o700); err != nil {
			t.Fatal(err)
		}
		e.write(filepath.Join(data, "holiday.jpg"), "x")
		out, ok = e.run("", "--uninstall", "--purge")
		if _, err := os.Stat(filepath.Join(data, "holiday.jpg")); ok || err != nil || !strings.Contains(out, "does not look like a data directory") {
			t.Errorf("%s: a foreign folder: ok=%v %s", sh, ok, out)
		}
	}
}
