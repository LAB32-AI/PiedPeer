package store

// Proofs for the security review of 2026-12-28, area LOCAL.

import (
	"os"
	"path/filepath"
	"testing"
)

// LOCAL-3 (store part). The database and its write-ahead files are created
// with SQLite's default mode (0644 under the usual umask). Nothing but the
// mode of the data directory keeps other users of the computer from reading
// the messages, member lists and addresses in them.
func TestSecurityReview_LOCAL_DatabaseFilesAreCreatedReadableByOthers(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.PutKV("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, name := range []string{"node.db", "node.db-wal", "node.db-shm"} {
		fi, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		found++
		if fi.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s is created with mode %o", name, fi.Mode().Perm())
		}
	}
	if found == 0 {
		t.Fatal("no database file found")
	}
	// The copy made before the move to several groups is readable by others
	// until the chmod that follows it (internal/node/groups.go:90-93).
	bak := filepath.Join(dir, "copy.db")
	if err := s.Backup(bak); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(bak); err == nil && fi.Mode().Perm()&0o077 != 0 {
		t.Errorf("Backup writes its copy with mode %o", fi.Mode().Perm())
	}
}
