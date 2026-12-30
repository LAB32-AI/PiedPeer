package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type tf = fileFacts

func tDir(uid, gid int, perm os.FileMode) tf  { return tf{uid: uid, gid: gid, mode: os.ModeDir | perm} }
func tFile(uid, gid int, perm os.FileMode) tf { return tf{uid: uid, gid: gid, mode: perm} }
func tLink(to string) tf                      { return tf{uid: 501, gid: 20, mode: os.ModeSymlink | 0o755, link: to} }

func tStat(fs map[string]tf) func(string) (fileFacts, error) {
	return func(p string) (fileFacts, error) {
		if f, ok := fs[p]; ok {
			return f, nil
		}
		return fileFacts{}, os.ErrNotExist
	}
}

func tCopy(fs map[string]tf, change map[string]tf) map[string]tf {
	out := map[string]tf{}
	for k, v := range fs {
		out[k] = v
	}
	for k, v := range change {
		out[k] = v
	}
	return out
}

// The layouts of ordinary installs pass, so that a node started by hand
// keeps working: Homebrew on Apple Silicon as it is on the computer this
// was written on (the user's folders, bin and Cellar writable by the
// group "admin", a relative link into the Cellar), Homebrew on Intel, a
// system package, and a program in the user's own folder.
func TestTrustedPathTakesOrdinaryInstalls(t *testing.T) {
	const me, admin, staff = 501, 80, 20
	brew := map[string]tf{
		"/":                                    tDir(0, 0, 0o755),
		"/opt":                                 tDir(0, 0, 0o755),
		"/opt/homebrew":                        tDir(me, admin, 0o755),
		"/opt/homebrew/bin":                    tDir(me, admin, 0o775),
		"/opt/homebrew/bin/llama-server":       tLink("../Cellar/llama.cpp/1.0.0/bin/llama-server"),
		"/opt/homebrew/Cellar":                 tDir(me, admin, 0o775),
		"/opt/homebrew/Cellar/llama.cpp":       tDir(me, admin, 0o755),
		"/opt/homebrew/Cellar/llama.cpp/1.0.0": tDir(me, admin, 0o755),
		"/opt/homebrew/Cellar/llama.cpp/1.0.0/bin":              tDir(me, admin, 0o755),
		"/opt/homebrew/Cellar/llama.cpp/1.0.0/bin/llama-server": tFile(me, admin, 0o555),
	}
	system := map[string]tf{
		"/": tDir(0, 0, 0o755), "/usr": tDir(0, 0, 0o755), "/usr/bin": tDir(0, 0, 0o755), "/usr/bin/llama-server": tFile(0, 0, 0o755),
		"/bin":       {uid: 0, mode: os.ModeSymlink | 0o777, link: "usr/bin"}, // a merged /usr, as on today's Linux systems
		"/usr/local": tDir(0, 0, 0o755), "/usr/local/bin": tDir(0, 0, 0o755), "/usr/local/bin/llama-server": tLink("/usr/local/Cellar/llama.cpp/1/bin/llama-server"),
		"/usr/local/Cellar": tDir(me, admin, 0o775), "/usr/local/Cellar/llama.cpp": tDir(me, admin, 0o755), "/usr/local/Cellar/llama.cpp/1": tDir(me, admin, 0o755),
		"/usr/local/Cellar/llama.cpp/1/bin": tDir(me, admin, 0o755), "/usr/local/Cellar/llama.cpp/1/bin/llama-server": tFile(me, admin, 0o555),
		"/home": tDir(0, 0, 0o755), "/home/me": tDir(1000, 1000, 0o750), "/home/me/bin": tDir(1000, 1000, 0o775), "/home/me/bin/llama-server": tFile(1000, 1000, 0o775),
		"/home/me/own": tDir(1000, 1000, 0o755), "/home/me/own/llama-server": tFile(1000, 1000, 0o755),
		"/tmp": tf{uid: 0, gid: 0, mode: os.ModeDir | os.ModeSticky | 0o777}, "/tmp/build": tDir(1000, 1000, 0o700), "/tmp/build/llama-server": tFile(1000, 1000, 0o700),
	}
	for _, c := range []struct {
		name    string
		fs      map[string]tf
		path    string
		account int
		goos    string
		real    string
	}{
		{"Homebrew on Apple Silicon, through the link", brew, "/opt/homebrew/bin/llama-server", me, "darwin", "/opt/homebrew/Cellar/llama.cpp/1.0.0/bin/llama-server"},
		{"Homebrew on Apple Silicon, the real file", brew, "/opt/homebrew/Cellar/llama.cpp/1.0.0/bin/llama-server", me, "darwin", "/opt/homebrew/Cellar/llama.cpp/1.0.0/bin/llama-server"},
		{"Homebrew on Intel, an absolute link", system, "/usr/local/bin/llama-server", me, "darwin", "/usr/local/Cellar/llama.cpp/1/bin/llama-server"},
		{"a system package", system, "/usr/bin/llama-server", 1000, "linux", "/usr/bin/llama-server"},
		{"a system package through /bin", system, "/bin/llama-server", 1000, "linux", "/usr/bin/llama-server"},
		{"a system package, the node runs as root", system, "/usr/bin/llama-server", 0, "linux", "/usr/bin/llama-server"},
		{"the user's own folder, closed to the group", system, "/home/me/own/llama-server", 1000, "linux", "/home/me/own/llama-server"},
		{"a build in the user's folder under /tmp", system, "/tmp/build/llama-server", 1000, "linux", "/tmp/build/llama-server"},
	} {
		// What comes back is the file itself, every link followed: the
		// path that is started.
		if real, err := trustedPath(c.path, c.account, c.goos, tStat(c.fs)); err != nil || real != c.real {
			t.Errorf("%s: %q %v", c.name, real, err)
		}
	}
	_ = staff
	// The same Homebrew folders on Linux, where group 80 means nothing:
	// refused, and the message says which folder and which group.
	_, err := trustedPath("/opt/homebrew/bin/llama-server", me, "linux", tStat(brew))
	if err == nil || !strings.Contains(err.Error(), "the members of group 80 can write to /opt/homebrew/bin (mode 775)") {
		t.Errorf("group 80 on Linux: %v", err)
	}
	// A folder writable by any other group is refused, also the user's
	// own group (many Linux systems make folders so): who is in a group
	// is not looked up. (Finding of a later review: reading the members
	// from /etc/group missed those the system keeps elsewhere.)
	_, err = trustedPath("/home/me/bin/llama-server", 1000, "linux", tStat(system))
	if err == nil || !strings.Contains(err.Error(), "the members of group 1000 can write to /home/me/bin (mode 775)") || !strings.Contains(err.Error(), "chmod g-w") {
		t.Errorf("a folder writable by the user's own group: %v", err)
	}
}

// What lets somebody else replace the program is refused, with the folder
// or file and who can write to it. The cases a later review named are
// here: a folder that holds a link on the way, and a folder a link leads
// through.
func TestTrustedPathRefusesWhatOthersCanChange(t *testing.T) {
	const me = 501
	base := map[string]tf{
		"/": tDir(0, 0, 0o755), "/opt": tDir(0, 0, 0o755),
		"/opt/a": tDir(me, 20, 0o755), "/opt/a/bin": tDir(me, 20, 0o755), "/opt/a/bin/llama-server": tLink("../mid/llama-server"),
		"/opt/a/mid": tDir(me, 20, 0o755), "/opt/a/mid/llama-server": tLink("/opt/b/real/llama-server"),
		"/opt/b": tDir(me, 20, 0o755), "/opt/b/real": tDir(me, 20, 0o755), "/opt/b/real/llama-server": tFile(me, 20, 0o755),
	}
	const path = "/opt/a/bin/llama-server"
	if real, err := trustedPath(path, me, "darwin", tStat(base)); err != nil || real != "/opt/b/real/llama-server" {
		t.Fatalf("the layout itself: %v", err)
	}
	for name, c := range map[string]struct {
		change map[string]tf
		want   string
	}{
		"the folder of the first link, writable by a group":   {map[string]tf{"/opt/a/bin": tDir(me, 20, 0o775)}, "the members of group 20 can write to /opt/a/bin (mode 775)"},
		"the folder of the second link, writable by everyone": {map[string]tf{"/opt/a/mid": tDir(me, 20, 0o757)}, "every user of this computer can write to /opt/a/mid (mode 757)"},
		"the folder of the second link, of another user":      {map[string]tf{"/opt/a/mid": tDir(777, 20, 0o755)}, "/opt/a/mid belongs to another user of this computer (user 777)"},
		"a folder the last link leads through":                {map[string]tf{"/opt/b": tDir(me, 20, 0o777)}, "every user of this computer can write to /opt/b (mode 777)"},
		"the real file's folder":                              {map[string]tf{"/opt/b/real": tDir(me, 50, 0o770)}, "the members of group 50 can write to /opt/b/real (mode 770)"},
		"the real file, writable by everyone":                 {map[string]tf{"/opt/b/real/llama-server": tFile(me, 20, 0o757)}, "every user of this computer can write to /opt/b/real/llama-server"},
		"the real file, of another user":                      {map[string]tf{"/opt/b/real/llama-server": tFile(502, 20, 0o755)}, "/opt/b/real/llama-server belongs to another user"},
		"a folder above everything":                           {map[string]tf{"/opt": tDir(0, 20, 0o775)}, "the members of group 20 can write to /opt (mode 775)"},
		"the top folder":                                      {map[string]tf{"/": tDir(0, 0, 0o777)}, "every user of this computer can write to / (mode 777)"},
		"the real file is gone":                               {map[string]tf{"/opt/b/real/llama-server": {}}, "is not"},
		"the link points at a folder":                         {map[string]tf{"/opt/a/mid/llama-server": tLink("/opt/b/real")}, "is a folder, not a program"},
		"links in a circle":                                   {map[string]tf{"/opt/a/mid/llama-server": tLink("../bin/llama-server")}, "too many links"},
		"a link out through ..":                               {map[string]tf{"/opt/a/mid/llama-server": tLink("../../../tmp/x"), "/tmp": tDir(0, 0, 0o777), "/tmp/x": tFile(me, 20, 0o755)}, "every user of this computer can write to /tmp (mode 777)"},
		"a sticky folder, but the entry is another user's":    {map[string]tf{"/opt/a/mid/llama-server": tLink("/tmp/x"), "/tmp": {uid: 0, mode: os.ModeDir | os.ModeSticky | 0o777}, "/tmp/x": tFile(502, 20, 0o755)}, "/tmp/x belongs to another user"},
		// Finding of a later review: in a folder all may add to, anybody
		// can make a link; one that is not the user's or root's is not followed.
		"a link of another user in a sticky folder": {map[string]tf{"/opt/a/mid/llama-server": tLink("/tmp/ls"), "/tmp": {uid: 0, mode: os.ModeDir | os.ModeSticky | 0o777},
			"/tmp/ls": {uid: 502, gid: 20, mode: os.ModeSymlink | 0o755, link: "/opt/b/real/llama-server"}}, "the link /tmp/ls belongs to another user of this computer (user 502)"},
		"the first link is another user's": {map[string]tf{"/opt/a/bin/llama-server": {uid: 502, gid: 20, mode: os.ModeSymlink | 0o755, link: "../mid/llama-server"}}, "the link /opt/a/bin/llama-server belongs to another user"},
		"a device, not a file":             {map[string]tf{"/opt/b/real/llama-server": {uid: me, mode: os.ModeDevice | 0o755}}, "is not a program file"},
		"a file where a folder should be":  {map[string]tf{"/opt/b/real": tFile(me, 20, 0o755)}, "/opt/b/real is not a folder"},
	} {
		fs := tCopy(base, c.change)
		if f, ok := c.change["/opt/b/real/llama-server"]; ok && f == (tf{}) {
			delete(fs, "/opt/b/real/llama-server")
		}
		real, err := trustedPath(path, me, "darwin", tStat(fs))
		if err == nil || real != "" || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := trustedPath("bin/llama-server", me, "darwin", tStat(base)); err == nil {
		t.Error("a path that is not full was taken")
	}
	// The admin group counts on macOS only, and "others" never.
	adm := tCopy(base, map[string]tf{"/opt/a/bin": tDir(me, 80, 0o775)})
	if _, err := trustedPath(path, me, "darwin", tStat(adm)); err != nil {
		t.Errorf("admin group on macOS: %v", err)
	}
	if _, err := trustedPath(path, me, "linux", tStat(adm)); err == nil {
		t.Error("group 80 was taken on Linux")
	}
	adm["/opt/a/bin"] = tDir(me, 80, 0o777)
	if _, err := trustedPath(path, me, "darwin", tStat(adm)); err == nil {
		t.Error("a folder everyone can write to was taken for its group")
	}
}

// The real look at files, on this computer: a system program passes, a
// link is followed by hand, and a missing file does not pass.
func TestTrustedPathOnThisComputer(t *testing.T) {
	if !unixModes {
		t.Skip("no Unix modes here")
	}
	if real, err := TrustedPath("/bin/sh", os.Getuid()); err != nil || real != "/bin/sh" {
		t.Errorf("/bin/sh: %v", err)
	}
	dir := t.TempDir()
	f := filepath.Join(dir, "prog")
	if err := os.WriteFile(f, []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink("prog", link); err != nil {
		t.Fatal(err)
	}
	facts, err := lstatFacts(link)
	if err != nil || facts.link != "prog" || facts.mode&os.ModeSymlink == 0 {
		t.Errorf("link: %+v %v", facts, err)
	}
	facts, err = lstatFacts(f)
	if err != nil || facts.uid != os.Getuid() || facts.mode.Perm() != 0o755 || facts.link != "" {
		t.Errorf("file: %+v %v", facts, err)
	}
	if _, err := TrustedPath(filepath.Join(dir, "none"), os.Getuid()); err == nil {
		t.Error("a missing file passed")
	}
	// The engine of this computer, if there is one: what an ordinary
	// install gets here is written down, not required.
	if p := "/opt/homebrew/bin/llama-server"; fileExists(p) {
		real, err := TrustedPath(p, os.Getuid())
		t.Logf("%s on this computer: real file %q, %v", p, real, err)
	}
	// A link of this user's to a file of this user's gives the file.
	if real, err := TrustedPath(link, os.Getuid()); err == nil && filepath.Base(real) != "prog" {
		t.Errorf("through a link: %q", real)
	}
	// A file everyone can write to, in a real folder.
	if err := os.Chmod(f, 0o777); err != nil {
		t.Fatal(err)
	}
	if _, err := TrustedPath(link, os.Getuid()); err == nil || !strings.Contains(err.Error(), "every user of this computer can write to") {
		t.Errorf("a world-writable program through a link: %v", err)
	}
}

func fileExists(p string) bool { _, err := os.Stat(p); return err == nil }
