package config

import (
	"os"
	"path/filepath"
	"testing"
)

// R2-LOCAL-4. The fix of S22 sets whatever --data-dir names to mode 0700,
// through a symbolic link too, and says nothing. A directory that is not
// the node's own (the user's home, a shared project folder, "." ) is closed
// to the other users and services that used it; run as root (a relay
// started with sudo and --data-dir /var/lib, /srv, /tmp ...) it closes a
// system directory to everyone else.
func TestSecurityReview2_LOCAL_PrivateDirClosesADirectoryThatIsNotTheNodes(t *testing.T) {
	shared := filepath.Join(t.TempDir(), "shared")
	if err := os.Mkdir(shared, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(shared, 0o755); err != nil {
		t.Fatal(err)
	}
	// Somebody else's things, and nothing of a node.
	if err := os.WriteFile(filepath.Join(shared, "index.html"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "data")
	if err := os.Symlink(shared, link); err != nil {
		t.Skip("no symbolic links here")
	}
	err := PrivateDir(link)
	st, _ := os.Stat(shared)
	if st.Mode().Perm() != 0o755 && err == nil {
		t.Errorf("a directory with other files and no node files, named through a link, went from 755 to %o without an error or a message", st.Mode().Perm())
	}
}
