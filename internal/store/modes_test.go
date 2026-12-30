package store

import (
	"os"
	"path/filepath"
	"testing"
)

// A database written by an earlier build, or copied, with a mode that lets
// other users read it is closed to them when it is opened; so are its
// write-ahead files, also the ones SQLite makes later.
func TestOpenClosesExistingDatabaseFiles(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.PutKV("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	names := []string{"node.db", "node.db-wal", "node.db-shm"}
	// With the store open, as after a crash: the write-ahead files exist.
	for _, name := range names {
		if err := os.Chmod(filepath.Join(dir, name), 0o644); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := s2.GetKV("k"); err != nil || string(v) != "v" {
		t.Fatalf("value %q, %v", v, err)
	}
	if err := s2.PutKV("k2", []byte("v")); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		fi, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %o, want 600", name, fi.Mode().Perm())
		}
	}
	s2.Close()
	s.Close()
}

func TestBackupModes(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.PutKV("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	// An empty file with a wide mode is there already.
	wide := filepath.Join(dir, "wide.db")
	if err := os.WriteFile(wide, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(wide, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Backup(wide); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(wide); err != nil || fi.Mode().Perm() != 0o600 || fi.Size() == 0 {
		t.Errorf("copy into an existing file: %v, %v", fi, err)
	}
	// A copy exists: SQLite refuses to write over it, and it is not removed.
	if err := s.Backup(wide); err == nil {
		t.Error("a second copy into the same file was made")
	}
	if fi, err := os.Stat(wide); err != nil || fi.Size() == 0 {
		t.Errorf("the first copy is gone after a refused second one: %v", err)
	}
	// A copy that fails leaves no empty file that looks like a copy.
	bad := filepath.Join(dir, "bad.db")
	s2, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s2.Close()
	if err := s2.Backup(bad); err == nil {
		t.Fatal("a closed store made a copy")
	}
	if _, err := os.Stat(bad); err == nil {
		t.Error("a failed copy left its file")
	}
}

func TestDeletePeers(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// An ID is text from outside: it is a parameter, never part of the statement.
	odd := `x'); DROP TABLE peers; --`
	for _, id := range []string{"a", "b", "c", odd} {
		if err := s.PutPeerAddrs(id, []string{"/ip4/192.0.2.1/tcp/1"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeletePeers(nil); err != nil {
		t.Fatal(err)
	}
	if err := s.DeletePeers([]string{"a", odd, "not stored"}); err != nil {
		t.Fatal(err)
	}
	ids, err := s.PeerIDs()
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || !(ids[0] == "b" && ids[1] == "c" || ids[0] == "c" && ids[1] == "b") {
		t.Errorf("left: %q, want b and c", ids)
	}
	// More IDs than SQLite takes parameters.
	many := make([]string, 70000)
	for i := range many {
		many[i] = "p" + string(rune('a'+i%26)) + string(rune('0'+i%10))
	}
	many = append(many, "b")
	if err := s.DeletePeers(many); err != nil {
		t.Fatal(err)
	}
	if a, _ := s.PeerAddrs("b"); len(a) != 0 {
		t.Error("b is still stored")
	}
	if a, _ := s.PeerAddrs("c"); len(a) != 1 {
		t.Error("c is gone")
	}
}
