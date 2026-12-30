package store

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// R2-LOCAL-2. The fix of S23 deletes the rows of former members from the
// table "peers". SQLite leaves the bytes of a deleted row in the file
// (secure_delete is off) and in the write-ahead file: whoever reads the
// database files later still finds the IDs and IP addresses of members of a
// group the user left, while the user is told they were deleted.
func TestSecurityReview2_LOCAL_DeletedAddressesStayInTheDatabaseFiles(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	const id = "12D3KooWFormerMemberFormerMemberFormerMemberFormerMem"
	const addr = "/ip4/203.0.113.77/tcp/4001"
	if err := s.PutPeerAddrs(id, []string{addr}); err != nil {
		t.Fatal(err)
	}
	// Other work between the two, as on a running node.
	for i := 0; i < 50; i++ {
		if err := s.PutPeerAddrs("12D3KooWOther"+string(rune('a'+i%26))+string(rune('a'+i/26)), []string{"/ip4/192.0.2.1/tcp/1"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DeletePeers([]string{id}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.PeerAddrs(id); len(got) != 0 {
		t.Fatalf("the row is still there: %v", got)
	}
	found := func(when string) {
		for _, name := range []string{"node.db", "node.db-wal"} {
			b, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				continue
			}
			if bytes.Contains(b, []byte(addr)) {
				t.Errorf("%s: %s still holds the address of the deleted member (and its ID: %v)", when, name, bytes.Contains(b, []byte(id)))
			}
		}
	}
	found("while the node runs")
	s.Close()
	found("after the node stopped")
}

// fix2LocalInFiles reports which of the database files hold the text.
func fix2LocalInFiles(dir string, text string) (in []string) {
	for _, name := range []string{"node.db", "node.db-wal"} {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err == nil && bytes.Contains(b, []byte(text)) {
			in = append(in, name)
		}
	}
	return in
}

// The setting is given in the address of the database: it must have
// reached the connection that writes.
func TestSecureDeleteIsOn(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var on int
	if err := s.db.QueryRow(`PRAGMA secure_delete`).Scan(&on); err != nil || on != 1 {
		t.Errorf("PRAGMA secure_delete = %d (%v), want 1", on, err)
	}
}

// R2-LOCAL-2 for messages: the text of a conversation the user deleted,
// and of a group's messages when the group is left, is not in the
// database files afterwards, while the node runs and after it stopped.
func TestDeletedMessagesAreNotInTheDatabaseFiles(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "the text of a message that the user deletes later"
	const left = "the text of a message in a group that the user leaves"
	const roster = "the-name-of-a-member-of-the-group-that-the-user-leaves"
	put := func(i int, group, conv, text string) {
		t.Helper()
		id := []byte{byte(i), byte(len(conv)), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, byte(len(group))}
		if ok, err := s.PutNote(Note{ID: id, Group: group, Conv: conv, Sender: "member", SentMs: int64(1000 + i),
			Text: text, Raw: []byte("raw:" + text)}, 1000); err != nil || !ok {
			t.Fatalf("note %d: %v %v", i, ok, err)
		}
	}
	for i := 0; i < 40; i++ {
		put(i, "g", "12D3KooWFriend", secret)
		put(i, "gone", RoomConv, left)
		put(i, "g", RoomConv, "a message that stays")
	}
	if err := s.PutGroup("gone", []byte(roster)); err != nil {
		t.Fatal(err)
	}
	if len(fix2LocalInFiles(dir, secret)) == 0 || len(fix2LocalInFiles(dir, left)) == 0 || len(fix2LocalInFiles(dir, roster)) == 0 {
		t.Fatal("the texts are not in the files before the delete: the test looks in the wrong place")
	}
	if err := s.ClearNotes("g", "12D3KooWFriend", 5000); err != nil {
		t.Fatal(err)
	}
	if in := fix2LocalInFiles(dir, secret); len(in) > 0 {
		t.Errorf("after the conversation was deleted its text is still in %v", in)
	}
	if n, err := s.PruneNotesNotIn([]string{"g"}); err != nil || n != 40 {
		t.Fatalf("notes of the left group: %d %v", n, err)
	}
	if in := fix2LocalInFiles(dir, left); len(in) > 0 {
		t.Errorf("after the group was left the text of its messages is still in %v", in)
	}
	if err := s.DeleteGroup("gone"); err != nil {
		t.Fatal(err)
	}
	if in := fix2LocalInFiles(dir, roster); len(in) > 0 {
		t.Errorf("after the group was left its member list is still in %v", in)
	}
	if len(fix2LocalInFiles(dir, "a message that stays")) == 0 {
		t.Error("the messages that were not deleted are gone from the files")
	}
	s.Close()
	for _, text := range []string{secret, left, roster} {
		if in := fix2LocalInFiles(dir, text); len(in) > 0 {
			t.Errorf("after the node stopped %v still hold %.30q...", in, text)
		}
	}
}
