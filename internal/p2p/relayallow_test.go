package p2p

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
)

func allowTestID(t *testing.T) peer.ID {
	t.Helper()
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return id.ID
}

// An entry of a relay's list is an owner's peer ID or a group's ID in the
// form the node shows, and nothing else.
func TestRelayEntryIsCheckedStrictly(t *testing.T) {
	owner := allowTestID(t)
	gid, err := group.NewID(owner)
	if err != nil {
		t.Fatal(err)
	}
	if isOwner, err := CheckRelayEntry(owner.String()); err != nil || !isOwner {
		t.Fatalf("an owner's peer ID: owner=%v err=%v", isOwner, err)
	}
	if isOwner, err := CheckRelayEntry(gid); err != nil || isOwner {
		t.Fatalf("a group's ID: owner=%v err=%v", isOwner, err)
	}
	// The same key in the other spelling of a peer ID: a group's ID is
	// never made with it, so the entry would match no group.
	other := peer.ToCid(owner).String()
	if _, err := peer.Decode(other); err != nil {
		t.Fatalf("the other spelling is not a peer ID: %v", err)
	}
	for _, bad := range []string{"", " ", "open", "*", "all", "not-a-group", other, other + gid[strings.Index(gid, "."):],
		owner.String() + " ", " " + owner.String(), owner.String() + "\n" + owner.String(), owner.String() + ".", owner.String() + ".zz",
		gid + "0", gid[:len(gid)-1], strings.ToUpper(gid), owner.String() + "/../x", "/ip4/203.0.113.7/tcp/4801/p2p/" + owner.String(),
		strings.Repeat("1", 4096)} {
		if _, err := CheckRelayEntry(bad); err == nil {
			t.Errorf("%q was taken as an entry of a relay's list", bad)
		} else if len(err.Error()) > 400 {
			t.Errorf("the refusal of an entry of %d bytes is %d bytes long", len(bad), len(err.Error()))
		}
	}
}

// The list file: written for its owner only, read back as written, and
// refused whole when something in it is not an ID or it is too long.
func TestRelayAllowFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, RelayAllowFile)
	if got, err := ReadRelayAllow(path); err != nil || len(got) != 0 {
		t.Fatalf("no file: %v %v, want an empty list", got, err)
	}
	a, b := allowTestID(t).String(), allowTestID(t).String()
	gid, _ := group.NewID(allowTestID(t))
	// A file that was there with a wider mode is narrowed.
	if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteRelayAllow(path, []string{a, gid}); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("the list file has mode %v (%v), want 600", st.Mode().Perm(), err)
	}
	if _, err := os.Stat(path + ".tmp"); err == nil {
		t.Fatal("the temporary file was left behind")
	}
	got, err := ReadRelayAllow(path)
	if err != nil || len(got) != 2 || got[0] != a || got[1] != gid {
		t.Fatalf("read back %v %v", got, err)
	}
	// By hand: comments, empty lines, spaces at the ends, one entry twice.
	hand := "# my relay\n\n  " + a + "  \n" + b + "\r\n" + a + "\n"
	if err := os.WriteFile(path, []byte(hand), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadRelayAllow(path); err != nil || len(got) != 2 || got[0] != a || got[1] != b {
		t.Fatalf("a file edited by hand: %v %v", got, err)
	}
	if err := os.WriteFile(path, []byte(a+"\nmode = \"open\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadRelayAllow(path); err == nil || got != nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("a line that is not an ID: %v %v, want a refusal that names line 2", got, err)
	}
	if err := WriteRelayAllow(path, []string{a, "everybody"}); err == nil {
		t.Fatal("wrote a list with an entry that is not an ID")
	}

	// The bound: MaxRelayAllowed entries, the config file's and the list
	// file's together.
	var many []string
	for i := 0; i < MaxRelayAllowed+1; i++ {
		// Group IDs of one owner: made without a key for each.
		g, err := group.NewID(mustDecode(t, a))
		if err != nil {
			t.Fatal(err)
		}
		many = append(many, g)
	}
	if err := WriteRelayAllow(path, many[:MaxRelayAllowed]); err != nil {
		t.Fatalf("%d entries: %v", MaxRelayAllowed, err)
	}
	if got, err := ReadRelayAllow(path); err != nil || len(got) != MaxRelayAllowed {
		t.Fatalf("%d entries read back as %d: %v", MaxRelayAllowed, len(got), err)
	}
	if err := WriteRelayAllow(path, many); err == nil {
		t.Fatalf("wrote %d entries", len(many))
	}
	if err := os.WriteFile(path, []byte(strings.Join(many, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadRelayAllow(path); err == nil {
		t.Fatalf("read a file with %d entries", len(many))
	}
	if err := os.WriteFile(path, []byte(strings.Repeat("#"+strings.Repeat("x", 1023)+"\n", 65)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadRelayAllow(path); err == nil {
		t.Fatal("read a list file of more than 64 KiB")
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	id, _ := identity.LoadOrCreate(t.TempDir())
	if err := WriteRelayAllow(path, many[:MaxRelayAllowed]); err != nil {
		t.Fatal(err)
	}
	if _, err := NewRelay(id, RelayOptions{Groups: []string{b}, AllowPath: path}, log); err == nil || !strings.Contains(err.Error(), fmt.Sprint(MaxRelayAllowed)) {
		t.Fatalf("a relay started with %d entries in its file and one more in its config: %v", MaxRelayAllowed, err)
	}
	if _, err := NewRelay(id, RelayOptions{Groups: []string{"everybody"}}, log); err == nil {
		t.Fatal("a relay started with an entry that is not an ID")
	}
}

func mustDecode(t *testing.T, s string) peer.ID {
	t.Helper()
	p, err := peer.Decode(s)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
