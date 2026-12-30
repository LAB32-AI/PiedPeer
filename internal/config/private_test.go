package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrivateDir(t *testing.T) {
	// A directory that exists with the usual mode is closed to others.
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := PrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(dir); st.Mode().Perm() != 0o700 {
		t.Errorf("mode %o, want 700", st.Mode().Perm())
	}
	// A missing one is made, with its parents.
	deep := filepath.Join(dir, "a", "b")
	if err := PrivateDir(deep); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(deep); err != nil || st.Mode().Perm() != 0o700 {
		t.Errorf("new directory: %v, %v", st, err)
	}
	// A stricter mode is kept.
	if err := os.Chmod(deep, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := PrivateDir(deep); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(deep); st.Mode().Perm() != 0o500 {
		t.Errorf("mode %o, want 500 kept", st.Mode().Perm())
	}
	_ = os.Chmod(deep, 0o700)
	// Not a directory.
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := PrivateDir(file); err == nil {
		t.Error("a file was taken as a data directory")
	}
}

func TestKeyFileOpen(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.toml")
	if _, open := KeyFileOpen(dir); open {
		t.Error("no file, but a warning")
	}
	write := func(text string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		text string
		mode os.FileMode
		want bool
	}{
		{"[api]\napi_key = \"secret\"\n", 0o644, true},
		{"[api]\napi_key = \"secret\"\n", 0o640, true},
		{"[api]\napi_key = \"secret\"\n", 0o600, false},
		{"[engine]\napi_key = \"secret\"\n", 0o644, true},
		{"[api]\nlisten = \"127.0.0.1:8742\"\n", 0o644, false},
		{"[api]\napi_key = \"\"\n", 0o644, false},
	} {
		write(c.text, c.mode)
		got, open := KeyFileOpen(dir)
		if open != c.want || got != p {
			t.Errorf("%q with mode %o: %v (%s), want %v", c.text, c.mode, open, got, c.want)
		}
	}
}

// fix2LocalDir makes a directory of mode 0755 that holds the named files.
func fix2LocalDir(t *testing.T, names ...string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "d")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if err := os.WriteFile(filepath.Join(dir, n), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// The mode is changed only for a directory that is the node's: empty but
// for a config file, or with the node's key or database in it. Any other
// open directory is refused and keeps its mode.
func TestPrivateDirChangesOnlyTheNodesOwnDirectory(t *testing.T) {
	mode := func(dir string) os.FileMode {
		st, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}
		return st.Mode().Perm()
	}
	for _, names := range [][]string{
		{"config.toml"},
		{"identity.key", "notes.txt"},
		{"node.db", "node.db-wal", "models.txt"},
		{"identity.key", "relay-groups.state", "relay.log"},
	} {
		dir := fix2LocalDir(t, names...)
		if err := PrivateDir(dir); err != nil {
			t.Errorf("%v: %v", names, err)
		}
		if m := mode(dir); m != 0o700 {
			t.Errorf("%v: mode %o, want 700", names, m)
		}
	}
	for _, names := range [][]string{
		{"index.html"},
		{"config.toml", "Cargo.toml"},
		{"admin.token"}, // a name of the node, but not one that only a node has
	} {
		dir := fix2LocalDir(t, names...)
		err := PrivateDir(dir)
		if err == nil || !strings.Contains(err.Error(), dir) || !strings.Contains(err.Error(), "chmod 700") || !strings.Contains(err.Error(), "--data-dir") {
			t.Errorf("%v: error %v, want one that names the directory and both ways out", names, err)
		}
		if m := mode(dir); m != 0o755 {
			t.Errorf("%v: mode %o after the refusal, want 755 kept", names, m)
		}
		// Closed by its owner, it is taken.
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := PrivateDir(dir); err != nil {
			t.Errorf("%v with mode 700: %v", names, err)
		}
	}
	// Through a symbolic link the same rule holds for the directory it
	// leads to.
	own, other := fix2LocalDir(t, "identity.key", "x"), fix2LocalDir(t, "x")
	links := t.TempDir()
	if err := os.Symlink(own, filepath.Join(links, "own")); err != nil {
		t.Skip("no symbolic links here")
	}
	if err := os.Symlink(other, filepath.Join(links, "other")); err != nil {
		t.Fatal(err)
	}
	if err := PrivateDir(filepath.Join(links, "own")); err != nil || mode(own) != 0o700 {
		t.Errorf("a link to a node's directory: %v, mode %o", err, mode(own))
	}
	if err := PrivateDir(filepath.Join(links, "other")); err == nil || mode(other) != 0o755 {
		t.Errorf("a link to another directory: %v, mode %o", err, mode(other))
	}
}

// Names prove nothing in a directory that others can write to, and a
// symbolic link with the name of the node's key is not the node's key.
func TestPrivateDirDoesNotTrustPlantedFiles(t *testing.T) {
	check := func(what, dir string, want os.FileMode) {
		t.Helper()
		err := PrivateDir(dir)
		st, serr := os.Stat(dir)
		if serr != nil {
			t.Fatal(serr)
		}
		if err == nil || !strings.Contains(err.Error(), "chmod 700 "+dir) || st.Mode().Perm() != want {
			t.Errorf("%s: error %v, mode %o; want a refusal that says how to go on, and mode %o kept", what, err, st.Mode().Perm(), want)
		}
	}
	elsewhere := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(elsewhere, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	plant := func(dir, name string) bool {
		t.Helper()
		return os.Symlink(elsewhere, filepath.Join(dir, name)) == nil
	}
	// A world-writable directory with a planted link named identity.key.
	dir := fix2LocalDir(t)
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	links := plant(dir, "identity.key")
	if links {
		check("world-writable with a link named identity.key", dir, 0o777)
	}
	// Group-writable and not empty, even with the node's own files.
	for _, names := range [][]string{{"identity.key", "node.db"}, {"config.toml"}, {"x"}} {
		dir = fix2LocalDir(t, names...)
		if err := os.Chmod(dir, 0o775); err != nil {
			t.Fatal(err)
		}
		check("group-writable with "+strings.Join(names, ", "), dir, 0o775)
	}
	// Not writable by others, but a name of the node is a link or a folder.
	if links {
		for _, name := range []string{"identity.key", "node.db", "config.toml"} {
			dir = fix2LocalDir(t)
			plant(dir, name)
			check("a link named "+name, dir, 0o755)
			dir = fix2LocalDir(t, "identity.key")
			if name != "identity.key" {
				plant(dir, name)
				check("the node's key and a link named "+name, dir, 0o755)
			}
		}
	}
	dir = fix2LocalDir(t)
	if err := os.Mkdir(filepath.Join(dir, "node.db"), 0o755); err != nil {
		t.Fatal(err)
	}
	check("a folder named node.db", dir, 0o755)
	// Empty directories are taken, writable by others or not.
	for _, m := range []os.FileMode{0o755, 0o775, 0o777} {
		dir = fix2LocalDir(t)
		if err := os.Chmod(dir, m); err != nil {
			t.Fatal(err)
		}
		if err := PrivateDir(dir); err != nil {
			t.Errorf("empty with mode %o: %v", m, err)
		}
		if st, _ := os.Stat(dir); st.Mode().Perm() != 0o700 {
			t.Errorf("empty with mode %o: now %o, want 700", m, st.Mode().Perm())
		}
	}
}

// One log line says that a mode was changed, with the path and the modes;
// nothing is logged when nothing is changed.
func TestPrivateDirLogsAChangedMode(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	dir := fix2LocalDir(t, "identity.key", "node.db", "config.toml", "models")
	if err := PrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(dir); st.Mode().Perm() != 0o700 {
		t.Errorf("mode %o, want 700", st.Mode().Perm())
	}
	line := buf.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, dir) || !strings.Contains(line, "mode_was=755") || !strings.Contains(line, "mode_now=700") {
		t.Errorf("log: %q", line)
	}
	buf.Reset()
	if err := PrivateDir(dir); err != nil || buf.Len() != 0 {
		t.Errorf("second call: %v, log %q", err, buf.String())
	}
	if err := PrivateDir(fix2LocalDir(t, "x")); err == nil || buf.Len() != 0 {
		t.Errorf("refusal: %v, log %q", err, buf.String())
	}
}

// Every row of the table at PrivateDir that can be made by one user. Not
// tested: a directory or a node file that belongs to another user.
func TestPrivateDirTable(t *testing.T) {
	if !unixModes {
		t.Skip("no Unix modes here: nothing is checked")
	}
	type file struct {
		name string
		mode os.FileMode // 0: a symbolic link; os.ModeDir: a folder
	}
	reg := func(names ...string) (out []file) {
		for _, n := range names {
			out = append(out, file{n, 0o600})
		}
		return out
	}
	for _, c := range []struct {
		row   string
		mode  os.FileMode
		files []file
		want  os.FileMode // the mode afterwards; an unchanged open mode means a refusal
		hint  string      // what a refusal must say
	}{
		{"closed, empty", 0o700, nil, 0o700, ""},
		{"closed, other things", 0o700, reg("x", "y"), 0o700, ""},
		{"closed, a link named identity.key", 0o700, []file{{"identity.key", 0}}, 0o700, ""},
		{"stricter than closed", 0o500, reg("x"), 0o500, ""},
		{"world-writable, not empty", 0o777, reg("identity.key", "node.db"), 0o777, "chmod 700"},
		{"world-writable with the sticky bit's usual mode, not empty", 0o733, reg("x"), 0o733, "chmod 700"},
		{"group-writable, config only", 0o775, reg("config.toml"), 0o775, "chmod 700"},
		{"other-writable only, not empty", 0o702, reg("identity.key"), 0o702, "chmod 700"},
		{"world-writable, empty", 0o777, nil, 0o700, ""},
		{"group-writable, empty", 0o770, nil, 0o700, ""},
		{"readable, empty", 0o755, nil, 0o700, ""},
		{"group-readable only, empty", 0o740, nil, 0o700, ""},
		{"readable, config alone", 0o755, reg("config.toml"), 0o700, ""},
		{"readable, key and other things", 0o755, reg("identity.key", "x", "y"), 0o700, ""},
		{"readable, database and config", 0o750, reg("node.db", "config.toml", "models"), 0o700, ""},
		{"readable, other things only", 0o755, reg("x"), 0o755, "chmod 700"},
		{"readable, config and other things", 0o755, reg("config.toml", "x"), 0o755, "chmod 700"},
		{"readable, key is a link", 0o755, []file{{"identity.key", 0}}, 0o755, "chmod 700"},
		{"readable, database is a link beside a real key", 0o755, []file{{"identity.key", 0o600}, {"node.db", 0}}, 0o755, "chmod 700"},
		{"readable, config is a link", 0o755, []file{{"config.toml", 0}}, 0o755, "chmod 700"},
		{"readable, key is a folder", 0o755, []file{{"identity.key", os.ModeDir}}, 0o755, "chmod 700"},
		{"readable, key writable by others", 0o755, []file{{"identity.key", 0o666}}, 0o755, "chmod 600"},
		{"readable, database writable by the group", 0o755, []file{{"identity.key", 0o600}, {"node.db", 0o660}}, 0o755, "chmod 600"},
		{"readable, config writable by others", 0o755, []file{{"identity.key", 0o600}, {"config.toml", 0o646}}, 0o755, "chmod 600"},
		{"readable, key readable by others", 0o755, []file{{"identity.key", 0o644}}, 0o700, ""},
	} {
		t.Run(c.row, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "d")
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, f := range c.files {
				p := filepath.Join(dir, f.name)
				var err error
				switch f.mode {
				case 0:
					if err = os.Symlink(filepath.Join(t.TempDir(), "elsewhere"), p); err != nil {
						t.Skip("no symbolic links here")
					}
				case os.ModeDir:
					err = os.Mkdir(p, 0o755)
				default:
					if err = os.WriteFile(p, []byte("x"), 0o600); err == nil {
						err = os.Chmod(p, f.mode)
					}
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Chmod(dir, c.mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
			err := PrivateDir(dir)
			st, serr := os.Stat(dir)
			if serr != nil {
				t.Fatal(serr)
			}
			if st.Mode().Perm() != c.want {
				t.Errorf("mode %o afterwards, want %o (error: %v)", st.Mode().Perm(), c.want, err)
			}
			refused := c.want&0o077 != 0
			switch {
			case !refused && err != nil:
				t.Errorf("refused: %v", err)
			case refused && (err == nil || !strings.Contains(err.Error(), dir) || !strings.Contains(err.Error(), c.hint)):
				t.Errorf("error %v, want a refusal that names the directory and says %q", err, c.hint)
			}
		})
	}
}

// The row "others can write, empty": a file that another user puts there
// between the look at the directory and its closing is found by the
// second look; the directory gets its mode back and is refused.
func TestPrivateDirFindsAFilePutThereMeanwhile(t *testing.T) {
	if !unixModes {
		t.Skip("no Unix modes here: nothing is checked")
	}
	dir := fix2LocalDir(t)
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	afterClose = func() {
		if st, _ := os.Stat(dir); st.Mode().Perm() != 0o700 {
			t.Errorf("mode %o at the second look, want 700: the directory is not closed first", st.Mode().Perm())
		}
		if err := os.WriteFile(filepath.Join(dir, "identity.key"), []byte("planted"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { afterClose = func() {} })
	err := PrivateDir(dir)
	st, _ := os.Stat(dir)
	if err == nil || !strings.Contains(err.Error(), "not empty") || st.Mode().Perm() != 0o777 {
		t.Errorf("error %v, mode %o; want a refusal and the mode 777 put back", err, st.Mode().Perm())
	}
}

// The directory is changed through the handle that was looked at: named
// through a link, it is the link's directory that is closed, and the link
// stays a link.
func TestPrivateDirThroughALink(t *testing.T) {
	dir := fix2LocalDir(t)
	link := filepath.Join(t.TempDir(), "data")
	if err := os.Symlink(dir, link); err != nil {
		t.Skip("no symbolic links here")
	}
	if err := PrivateDir(link); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.Stat(dir); st.Mode().Perm() != 0o700 {
		t.Errorf("mode %o, want 700", st.Mode().Perm())
	}
	if st, err := os.Lstat(link); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Errorf("the link: %v %v", st, err)
	}
}

// A config file that other users can change is not read.
func TestLoadRefusesAConfigOthersCanWrite(t *testing.T) {
	if !unixModes {
		t.Skip("no Unix modes here: nothing is checked")
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(p, []byte("[engine]\nkind = \"fake\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		mode os.FileMode
		ok   bool
	}{{0o600, true}, {0o644, true}, {0o640, true}, {0o664, false}, {0o646, false}, {0o666, false}} {
		if err := os.Chmod(p, c.mode); err != nil {
			t.Fatal(err)
		}
		cfg, err := Load(dir)
		switch {
		case c.ok && (err != nil || cfg.Engine.Kind != "fake"):
			t.Errorf("mode %o: %v, engine %q", c.mode, err, cfg.Engine.Kind)
		case !c.ok && (err == nil || !strings.Contains(err.Error(), "chmod 600 "+p)):
			t.Errorf("mode %o: error %v, want a refusal that says how to go on", c.mode, err)
		case !c.ok && cfg.Engine.Kind == "fake":
			t.Errorf("mode %o: the file was read all the same", c.mode)
		}
	}
	// A link to a file is followed: the file it leads to is judged.
	real := filepath.Join(t.TempDir(), "real.toml")
	if err := os.WriteFile(real, []byte("[engine]\nkind = \"fake\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	os.Remove(p)
	if err := os.Symlink(real, p); err != nil {
		t.Skip("no symbolic links here")
	}
	if cfg, err := Load(dir); err != nil || cfg.Engine.Kind != "fake" {
		t.Errorf("a link to a private config: %v", err)
	}
	if err := os.Chmod(real, 0o666); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(dir); err == nil {
		t.Error("a link to a config that others can write was read")
	}
}
