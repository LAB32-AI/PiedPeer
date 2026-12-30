package node

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// restart closes nothing: it opens a new node on the data directory of one
// that was closed, as if the program was started again.
func restart(t *testing.T, old *testNode) *testNode {
	t.Helper()
	return newNode(t, old.Cfg.NodeName, 0, func(c *config.Config, _ *Options) {
		c.DataDir, c.P2P.Listen = old.Cfg.DataDir, old.Cfg.P2P.Listen
	})
}

// fixedPort gives a node an address that stays the same when it restarts,
// as a real node's configured port does.
func fixedPort(t *testing.T) nodeOpt {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := "/ip4/127.0.0.1/tcp/" + strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	ln.Close()
	return func(c *config.Config, _ *Options) { c.P2P.Listen = []string{addr} }
}

func connected(n *testNode, want int) func() bool {
	return func() bool { return len(n.Host.ConnectedMembers()) >= want }
}

func texts(t *testing.T, n *testNode, with string) []string {
	t.Helper()
	th, err := n.NoteThread(with, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, v := range th {
		out = append(out, v.Text)
	}
	return out
}

func conv(t *testing.T, n *testNode, with string) NoteConvView {
	t.Helper()
	ov, err := n.NotesOverview()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range ov.Convs {
		if c.With == with {
			return c
		}
	}
	t.Fatalf("no conversation %q in the overview", with)
	return NoteConvView{}
}

func signedNote(t *testing.T, signer *identity.Identity, nt *pb.Note) *pb.SignedNote {
	t.Helper()
	if nt.Id == nil {
		nt.Id = make([]byte, p2p.NoteIDLen)
		_, _ = rand.Read(nt.Id)
	}
	if nt.SentUnixMs == 0 {
		nt.SentUnixMs = time.Now().UnixMilli()
	}
	body, err := proto.Marshal(nt)
	if err != nil {
		t.Fatal(err)
	}
	sig, err := signer.Sign(noteSigDomain, body)
	if err != nil {
		t.Fatal(err)
	}
	return &pb.SignedNote{Note: body, Signature: sig}
}

func TestNotesReachTheRoomAndOneMember(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	join(t, a, c)
	for _, n := range []*testNode{a, b, c} {
		waitFor(t, n.Cfg.NodeName+" connected to both others", connected(n, 2))
	}
	if _, err := a.SendNote("", "hello  everyone\r\nsecond line"); err != nil {
		t.Fatal(err)
	}
	for _, n := range []*testNode{b, c} {
		waitFor(t, n.Cfg.NodeName+" has the room message", func() bool { return len(texts(t, n, "room")) == 1 })
		if got := texts(t, n, "room")[0]; got != "hello  everyone\nsecond line" {
			t.Fatalf("text arrived as %q", got)
		}
		if conv(t, n, "room").Unread != 1 {
			t.Fatalf("%s: the room message is not counted as unread", n.Cfg.NodeName)
		}
	}
	waitFor(t, "alice knows both members hold it", func() bool {
		th, _ := a.NoteThread("room", 0, 0)
		return len(th) == 1 && th[0].Delivered == 2 && th[0].Mine
	})

	// A message for one member reaches that member and nobody else.
	if _, err := b.SendNote(a.ID.ID.String(), "only for alice"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "alice has bob's message", func() bool { return len(texts(t, a, b.ID.ID.String())) == 1 })
	waitFor(t, "bob sees it as delivered", func() bool { return conv(t, b, a.ID.ID.String()).Waiting == 0 })
	time.Sleep(300 * time.Millisecond)
	for _, with := range []string{a.ID.ID.String(), b.ID.ID.String(), "room"} {
		for _, got := range texts(t, c, with) {
			if strings.Contains(got, "only for alice") {
				t.Fatal("a message for one member reached another member")
			}
		}
	}
	if a.Status().UnreadNotes != 1 {
		t.Fatalf("alice's unread count is %d, want 1", a.Status().UnreadNotes)
	}
	if err := a.MarkNotesRead(b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	if a.Status().UnreadNotes != 0 {
		t.Fatal("reading did not clear the unread count")
	}

	// Sending rules.
	if _, err := a.SendNote("", "  \n "); err == nil {
		t.Fatal("an empty message was accepted")
	}
	if _, err := a.SendNote("", strings.Repeat("x", NoteMaxText+1)); err == nil {
		t.Fatal("a message over the size limit was accepted")
	}
	if _, err := a.SendNote(a.ID.ID.String(), "to myself"); err == nil {
		t.Fatal("a message to oneself was accepted")
	}
	stranger := newNode(t, "stranger", 0)
	if _, err := a.SendNote(stranger.ID.ID.String(), "hi"); err == nil {
		t.Fatal("a message to a peer outside the group was accepted")
	}
}

// A member that was offline gets the room from any member that is online,
// and a message for it alone only from its author.
func TestNotesCatchUpAfterBeingOffline(t *testing.T) {
	a := newNode(t, "alice", 0, fixedPort(t))
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0, fixedPort(t))
	join(t, a, b)
	join(t, a, c)
	for _, n := range []*testNode{a, b, c} {
		waitFor(t, n.Cfg.NodeName+" connected to both others", connected(n, 2))
	}
	aID, cID := a.ID.ID.String(), c.ID.ID.String()
	c.Close()
	waitFor(t, "carol is gone", func() bool { return len(a.Host.ConnectedMembers()) == 1 && len(b.Host.ConnectedMembers()) == 1 })

	if _, err := a.SendNote("", "room one"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendNote(cID, "for carol only"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob has alice's room message", func() bool { return len(texts(t, b, "room")) == 1 })
	if _, err := b.SendNote("", "room two"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "alice has bob's room message", func() bool { return len(texts(t, a, "room")) == 2 })
	if w := conv(t, a, cID).Waiting; w != 1 {
		t.Fatalf("alice shows %d waiting messages for carol, want 1", w)
	}
	// Alice goes offline too. Only bob is left, and bob never held the
	// message that was for carol alone.
	a.Close()
	if got := append(texts(t, b, cID), texts(t, b, aID)...); len(got) != 0 {
		t.Fatalf("bob holds messages that were not for him: %d", len(got))
	}

	c2 := restart(t, c)
	waitFor(t, "carol got the whole room from bob", func() bool { return len(texts(t, c2, "room")) == 2 })
	if got := strings.Join(texts(t, c2, "room"), "|"); got != "room one|room two" {
		t.Fatalf("room arrived as %q", got)
	}
	if got := texts(t, c2, aID); len(got) != 0 {
		t.Fatal("a message for carol alone arrived while its author was offline")
	}

	a2 := restart(t, a)
	waitFor(t, "carol got alice's message once alice was back", func() bool { return len(texts(t, c2, aID)) == 1 })
	waitFor(t, "alice sees it as delivered", func() bool { return conv(t, a2, cID).Waiting == 0 })
	if got := texts(t, c2, "room"); len(got) != 2 {
		t.Fatalf("the room has %d messages after everyone synced again, want 2", len(got))
	}
}

func TestNotesFromPeersAreChecked(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	x := newNode(t, "outsider", 0)
	join(t, a, b)
	join(t, a, c)
	waitFor(t, "alice connected to both", connected(a, 2))
	group := a.groupID()
	aID, bID, cID := a.ID.ID.String(), b.ID.ID.String(), c.ID.ID.String()
	svc := (*services)(a.Node)
	now := time.Now()

	bad := map[string]*pb.SignedNote{
		"signed by bob in alice's name": signedNote(t, b.ID, &pb.Note{GroupId: group, From: aID, Text: "x"}),
		"signed by carol in bob's name": signedNote(t, c.ID, &pb.Note{GroupId: group, From: bID, Text: "x"}),
		"written by carol, sent by bob": signedNote(t, c.ID, &pb.Note{GroupId: group, From: cID, Text: "x"}),
		"for carol, sent to alice":      signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, To: cID, Text: "x"}),
		"another group":                 signedNote(t, b.ID, &pb.Note{GroupId: bID, From: bID, Text: "x"}),
		"empty text":                    signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: ""}),
		"text too long":                 signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: strings.Repeat("y", NoteMaxText+1)}),
		"control characters":            signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "a\x1b[2Jb"}),
		"direction override":            signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "a\u202eb"}),
		"spaces around the text":        signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: " a "}),
		"an hour in the future":         signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "x", SentUnixMs: now.Add(time.Hour).UnixMilli()}),
		"older than the keeping time":   signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "x", SentUnixMs: now.Add(-NoteKeep - time.Hour).UnixMilli()}),
		"short id":                      signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "x", Id: []byte{1, 2, 3}}),
		"to the author":                 signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, To: bID, Text: "x"}),
		"receiver is not a peer ID":     signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, To: "room", Text: "x"}),
		"no signature":                  {Note: signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "x"}).Note},
		"not a note at all":             {Note: []byte{0xff, 0xff, 0xff}, Signature: []byte("s")},
		"nothing":                       {},
		"changed after signing":         tamper(signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "pay alice"})),
	}
	for name, sn := range bad {
		have, code := svc.Notes(b.ID.ID, []*pb.SignedNote{sn})
		if code != pb.ErrorCode_ERROR_UNSPECIFIED || len(have) != 0 {
			t.Errorf("%s: accepted (have %d, code %s)", name, len(have), code)
		}
	}
	if got := len(texts(t, a, "room")) + len(texts(t, a, bID)) + len(texts(t, a, cID)); got != 0 {
		t.Fatalf("%d bad messages were stored", got)
	}

	// A good one is taken once, however often it is sent.
	good := signedNote(t, b.ID, &pb.Note{GroupId: group, From: bID, Text: "fine"})
	for i := 0; i < 3; i++ {
		if have, _ := svc.Notes(b.ID.ID, []*pb.SignedNote{good}); len(have) != 1 {
			t.Fatal("a valid message was refused")
		}
	}
	if got := texts(t, a, "room"); len(got) != 1 {
		t.Fatalf("a repeated message is stored %d times", len(got))
	}

	// Someone outside the group gets nothing and can leave nothing.
	out := signedNote(t, x.ID, &pb.Note{GroupId: group, From: x.ID.ID.String(), Text: "spam"})
	if _, code := svc.Notes(x.ID.ID, []*pb.SignedNote{out}); code != pb.ErrorCode_NOT_MEMBER {
		t.Fatalf("an outsider's push was answered %s", code)
	}
	if _, _, code := svc.NotesMissing(group, x.ID.ID, nil, 0); code != pb.ErrorCode_NOT_MEMBER {
		t.Fatalf("an outsider's sync was answered %s", code)
	}
	if _, err := x.Host.PushNotes(ctxT(t), a.ID.ID, []*pb.SignedNote{out}); err == nil {
		t.Fatal("an outsider could open the message protocol")
	}

	// A member cannot make this node store without limit.
	limited := false
	for i := 0; i < 20 && !limited; i++ {
		batch := make([]*pb.SignedNote, p2p.MaxNotesPerPush)
		for j := range batch {
			batch[j] = good
		}
		_, code := svc.Notes(c.ID.ID, batch)
		limited = code == pb.ErrorCode_RATE_LIMITED
	}
	if !limited {
		t.Fatal("pushes were never rate limited")
	}
}

func tamper(sn *pb.SignedNote) *pb.SignedNote {
	var nt pb.Note
	_ = proto.Unmarshal(sn.Note, &nt)
	nt.Text = "pay mallory"
	sn.Note, _ = proto.Marshal(&nt)
	return sn
}

// The room is handed to members only; a message for one member is handed to
// nobody; a removed member gets nothing more.
func TestNoteSyncGivesOnlyTheRoomAndOnlyToMembers(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	join(t, a, c)
	for _, n := range []*testNode{a, b, c} {
		waitFor(t, n.Cfg.NodeName+" connected to both others", connected(n, 2))
	}
	if _, err := a.SendNote("", "for the room"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendNote(b.ID.ID.String(), "for bob alone"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob has both", func() bool { return len(texts(t, b, "room")) == 1 && len(texts(t, b, a.ID.ID.String())) == 1 })

	// Carol asks both for everything, claiming to hold nothing.
	for _, from := range []*testNode{a, b} {
		time.Sleep(noteSyncEvery + 100*time.Millisecond)
		got, _, err := c.Host.SyncNotes(ctxT(t), a.groupID(), from.ID.ID, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Fatalf("%s handed over %d messages, want the one room message", from.Cfg.NodeName, len(got))
		}
		var nt pb.Note
		if err := proto.Unmarshal(got[0].Note, &nt); err != nil || nt.To != "" || nt.Text != "for the room" {
			t.Fatal("a message for one member was handed to another")
		}
	}

	// Deleting the room on one computer is final there: a sync does not bring it back.
	if err := c.DeleteNotes("room"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	c.syncRoom(ctxT(t), a.ID.ID)
	if got := texts(t, c, "room"); len(got) != 0 {
		t.Fatalf("a deleted room came back with %d messages", len(got))
	}
	if got := texts(t, a, "room"); len(got) != 1 {
		t.Fatal("deleting on one computer removed the message on another")
	}

	// After removal, carol gets nothing more from anyone.
	if err := a.GroupRemove(c.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob learned that carol was removed", func() bool { return !b.Group.IsMember(c.ID.ID) })
	if _, err := a.SendNote("", "after carol left"); err != nil {
		t.Fatal(err)
	}
	for _, from := range []*testNode{a, b} {
		if _, _, err := c.Host.SyncNotes(ctxT(t), a.groupID(), from.ID.ID, nil, 0); err == nil {
			t.Fatalf("%s still answers a removed member", from.Cfg.NodeName)
		}
	}
	// And what carol wrote is no longer passed on to members who lack it.
	carols := signedNote(t, c.ID, &pb.Note{GroupId: a.groupID(), From: c.ID.ID.String(), Text: "carol's old message"})
	if have, _ := (*services)(a.Node).Notes(c.ID.ID, []*pb.SignedNote{carols}); len(have) != 0 {
		t.Fatal("a removed member's push was accepted")
	}
}

func TestOneMemberCannotFillTheStore(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for i := 0; i < 30; i++ {
		id := make([]byte, p2p.NoteIDLen)
		id[0] = byte(i)
		if _, err := st.PutNote(store.Note{ID: id, Group: "g", Conv: store.RoomConv, Sender: "s", SentMs: int64(1000 + i), Text: "t", Raw: []byte{1}}, 10); err != nil {
			t.Fatal(err)
		}
	}
	th, err := st.NoteThread("g", store.RoomConv, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(th) != 10 || th[0].SentMs != 1020 {
		t.Fatalf("kept %d notes starting at %d, want the newest 10", len(th), th[0].SentMs)
	}
	// An older note than everything kept is not taken while the author is at the limit.
	old := make([]byte, p2p.NoteIDLen)
	old[1] = 9
	if stored, _ := st.PutNote(store.Note{ID: old, Group: "g", Conv: store.RoomConv, Sender: "s", SentMs: 5, Text: "t", Raw: []byte{1}}, 10); stored {
		t.Fatal("an old note pushed out a newer one")
	}
}

func FuzzParseNote(f *testing.F) {
	id, err := identity.LoadOrCreate(f.TempDir())
	if err != nil {
		f.Fatal(err)
	}
	other, _ := peer.Decode("12D3KooWD3eckifWpRn9wQpMG9R9hX3sD158z7EqHWmweQAJU5SA")
	good, _ := proto.Marshal(&pb.Note{GroupId: "g", Id: make([]byte, p2p.NoteIDLen), From: id.ID.String(), To: other.String(),
		SentUnixMs: time.Now().UnixMilli(), Text: "hello"})
	sig, _ := id.Sign(noteSigDomain, good)
	f.Add(good, sig)
	f.Add([]byte{}, []byte{})
	f.Add([]byte{0x0a, 0x01, 'g'}, sig)
	f.Fuzz(func(t *testing.T, body, sig []byte) {
		nt, from, err := parseNote(&pb.SignedNote{Note: body, Signature: sig}, noteScope{group: "g"}, time.Now())
		if err != nil {
			return
		}
		// Whatever passes must be safe to store and show as it is.
		if !validNoteText(nt.Text) || len(nt.Id) != p2p.NoteIDLen || nt.GroupId != "g" || from.String() != nt.From {
			t.Fatalf("an invalid note passed: %q", body)
		}
	})
}

// A note is named by a hash of its signed bytes. Reusing the ID another
// member chose must not make that member's note look already received.
func TestNoteWithACopiedIDDoesNotReplaceAnother(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	join(t, a, c)
	waitFor(t, "alice connected to both", connected(a, 2))
	group := a.groupID()
	svc := (*services)(a.Node)
	id := make([]byte, p2p.NoteIDLen)
	_, _ = rand.Read(id)
	first := signedNote(t, c.ID, &pb.Note{GroupId: group, Id: id, From: c.ID.ID.String(), Text: "carol got in first"})
	real := signedNote(t, b.ID, &pb.Note{GroupId: group, Id: id, From: b.ID.ID.String(), Text: "what bob really said"})
	if have, _ := svc.Notes(c.ID.ID, []*pb.SignedNote{first}); len(have) != 1 {
		t.Fatal("the first note was refused")
	}
	have, _ := svc.Notes(b.ID.ID, []*pb.SignedNote{real})
	if len(have) != 1 || string(have[0]) != string(noteKey(real.Note)) {
		t.Fatal("a note with a reused ID was not acknowledged by its own key")
	}
	if got := strings.Join(texts(t, a, "room"), "|"); !strings.Contains(got, "what bob really said") || !strings.Contains(got, "carol got in first") {
		t.Fatalf("one note pushed the other out: %q", got)
	}
}

// Bytes the signature does not cover are never stored or passed on.
func TestNotePaddingIsRefused(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	group := a.groupID()
	svc := (*services)(a.Node)
	pad := append([]byte{0x7a, 0xc8, 0x01}, make([]byte, 200)...) // field 15, 200 bytes

	outer := signedNote(t, b.ID, &pb.Note{GroupId: group, From: b.ID.ID.String(), Text: "padded outside"})
	outer.ProtoReflect().SetUnknown(pad)
	inner := &pb.Note{GroupId: group, From: b.ID.ID.String(), Text: "padded inside"}
	inner.ProtoReflect().SetUnknown(pad)
	for name, sn := range map[string]*pb.SignedNote{"wrapper": outer, "note": signedNote(t, b.ID, inner)} {
		if have, _ := svc.Notes(b.ID.ID, []*pb.SignedNote{sn}); len(have) != 0 {
			t.Errorf("a note with extra bytes in the %s was accepted", name)
		}
	}
	if got := texts(t, a, "room"); len(got) != 0 {
		t.Fatalf("%d padded notes were stored", len(got))
	}
}

// A group is named by its owner's ID. When the owner closes it and creates a
// new one, nothing written in the old group may reach the new members.
func TestNotesDoNotSurviveTheirGroup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	waitFor(t, "connected", connected(a, 1))
	bID := b.ID.ID.String()
	if _, err := a.SendNote("", "old room"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob has the old room message", func() bool { return len(texts(t, b, "room")) == 1 })
	b.Close()
	waitFor(t, "bob is gone", func() bool { return len(a.Host.ConnectedMembers()) == 0 })
	// Written for bob while he is offline: it waits on alice's computer.
	if _, err := a.SendNote(bID, "old and private"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendNote("", "old room two"); err != nil {
		t.Fatal(err)
	}

	if err := a.Group.Leave(); err != nil {
		t.Fatal(err)
	}
	if err := a.GroupCreate("new friends"); err != nil {
		t.Fatal(err)
	}
	if got := len(texts(t, a, "room")) + len(texts(t, a, bID)); got != 0 {
		t.Fatalf("%d messages of the closed group are still on the owner's computer", got)
	}
	c := newNode(t, "carol", 0)
	join(t, a, c)
	waitFor(t, "carol connected", connected(c, 1))
	if _, err := a.SendNote("", "new room"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "carol has the new room message", func() bool { return len(texts(t, c, "room")) >= 1 })
	time.Sleep(noteSyncEvery + 300*time.Millisecond)
	c.syncRoom(ctxT(t), a.ID.ID)
	if got := strings.Join(texts(t, c, "room"), "|"); got != "new room" {
		t.Fatalf("the new group's room holds %q", got)
	}
}

// A note signed before the group was created is from an earlier group of
// the same owner, whatever its group ID says.
func TestNoteOlderThanItsGroupIsRefused(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	old := time.Now().Add(-time.Hour).UnixMilli()
	join(t, a, b)
	sc := a.noteScope()
	if sc.notBefore == 0 || b.noteScope().notBefore != sc.notBefore {
		t.Fatalf("members do not agree on when the group was created: %d and %d", sc.notBefore, b.noteScope().notBefore)
	}
	replayed := signedNote(t, b.ID, &pb.Note{GroupId: sc.group, From: b.ID.ID.String(), Text: "said in the old group", SentUnixMs: old})
	if _, _, err := parseNote(replayed, sc, time.Now()); err == nil {
		t.Fatal("a note older than the group passed the check")
	}
	if have, _ := (*services)(a.Node).Notes(b.ID.ID, []*pb.SignedNote{replayed}); len(have) != 0 {
		t.Fatal("a note older than the group was accepted")
	}
	// A note checked for one group instance is not stored once the group changed.
	fresh := signedNote(t, b.ID, &pb.Note{GroupId: sc.group, From: b.ID.ID.String(), Text: "in flight"})
	nt, from, err := parseNote(fresh, sc, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Group.Leave(); err != nil {
		t.Fatal(err)
	}
	if err := a.GroupCreate("again"); err != nil {
		t.Fatal(err)
	}
	if _, stored := a.keepNote(sc, fresh, nt, from, store.RoomConv); stored {
		t.Fatal("a note checked before the group changed was stored afterwards")
	}
	if got := texts(t, a, "room"); len(got) != 0 {
		t.Fatalf("the new group starts with %d messages", len(got))
	}
}

func kinds(t *testing.T, n *testNode, groupID, with string) []string {
	t.Helper()
	th, err := n.Node.NoteThread(groupID, with, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, v := range th {
		out = append(out, strings.TrimSpace(v.Kind+" "+v.About))
	}
	return out
}

// What happens in a group is written into its room: who was added or
// removed (the owner's word only), what a member shares, and a pause.
// These lines are not messages: they never count as unread.
func TestGroupLinesInTheRoom(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	for _, n := range []*testNode{a, b, c} {
		n.notes.noLines.Store(false)
	}
	g, err := a.Node.GroupCreate("family", true)
	if err != nil {
		t.Fatal(err)
	}
	joinGroup(t, a, g, c, false)
	joinGroup(t, a, g, b, false)
	importModel(t, a, "tiny", 64<<10, true)
	if _, err := a.Node.PatchGroupSettings(g.ID(), map[string]json.RawMessage{"paused": json.RawMessage("true")}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Node.PatchGroupSettings(g.ID(), map[string]json.RawMessage{"paused": json.RawMessage("false"), "share_all": json.RawMessage("false")}); err != nil {
		t.Fatal(err)
	}
	if err := a.Node.SetGroupModel(g.ID(), "tiny", true, false); err != nil {
		t.Fatal(err)
	}
	if err := a.Node.GroupRemove(g.ID(), b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	want := []string{"model_shared *", "member_added carol", "member_added bob", "model_shared tiny", "sharing_paused",
		"model_unshared *", "sharing_resumed", "model_shared tiny", "member_removed bob"}
	sort.Strings(want)
	same := func(n *testNode) func() bool {
		return func() bool {
			got := kinds(t, n, g.ID(), "room")
			sort.Strings(got) // lines written in the same millisecond have no fixed order
			return slices.Equal(got, want)
		}
	}
	waitFor(t, "alice's room to have every line", same(a))
	waitFor(t, "carol's room to have every line", same(c))
	// A line about a member names that member.
	th, _ := c.Node.NoteThread(g.ID(), "room", 0, 0)
	for _, v := range th {
		if v.Kind == "member_removed" && (v.AboutID != b.ID.ID.String() || v.From != a.ID.ID.String()) {
			t.Fatalf("the line about bob's removal: %+v", v)
		}
	}
	// Lines are not unread messages; a written message is.
	if u := c.Node.unreadNotes(g.ID()); u != 0 {
		t.Fatalf("carol has %d unread messages from lines about the group", u)
	}
	if _, err := a.Node.SendNote(g.ID(), "", "hello"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "carol to have one unread message", func() bool { return c.Node.unreadNotes(g.ID()) == 1 })

	// Only the owner's word about members counts, and a line has no text.
	svc := (*services)(a.Node)
	cID := c.ID.ID.String()
	bad := map[string]*pb.Note{
		"a member says someone was removed": {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_MEMBER_REMOVED, About: a.ID.ID.String() + " alice"},
		"a member says someone was added":   {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_MEMBER_ADDED, About: b.ID.ID.String() + " bob"},
		"a line with text":                  {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_SHARING_PAUSED, Text: "x"},
		"a pause about something":           {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_SHARING_PAUSED, About: "x"},
		"a model line without a model":      {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_MODEL_SHARED},
		"a model line with two lines":       {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_MODEL_SHARED, About: "a\nb"},
		"a subject that is too long":        {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_MODEL_SHARED, About: strings.Repeat("m", NoteMaxAbout+1)},
		"a line to one member":              {GroupId: g.ID(), From: cID, To: a.ID.ID.String(), Kind: pb.NoteKind_NOTE_SHARING_PAUSED},
		"an answer to one member":           {GroupId: g.ID(), From: cID, To: a.ID.ID.String(), Kind: pb.NoteKind_NOTE_ANSWER, Text: "x", About: "tiny"},
		"an answer without a model":         {GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_ANSWER, Text: "x"},
		"a message with a subject":          {GroupId: g.ID(), From: cID, Text: "x", About: "y"},
		"a kind that does not exist":        {GroupId: g.ID(), From: cID, Kind: 99, Text: "x"},
	}
	before := len(kinds(t, a, g.ID(), "room")) + len(kinds(t, a, g.ID(), cID))
	for name, nt := range bad {
		if have, _ := svc.Notes(c.ID.ID, []*pb.SignedNote{signedNote(t, c.ID, nt)}); len(have) != 0 {
			t.Errorf("%s: accepted", name)
		}
	}
	if got := len(kinds(t, a, g.ID(), "room")) + len(kinds(t, a, g.ID(), cID)); got != before {
		t.Fatalf("%d bad lines were stored", got-before)
	}
	// A member's own line is fine.
	if have, _ := svc.Notes(c.ID.ID, []*pb.SignedNote{signedNote(t, c.ID, &pb.Note{GroupId: g.ID(), From: cID, Kind: pb.NoteKind_NOTE_MODEL_SHARED, About: "phi"})}); len(have) != 1 {
		t.Fatal("a member's line about its own model was refused")
	}
}

// A question to a model and its answer are room messages of their own
// kind; a saved chat is shared as a row of messages that keep their order.
func TestAskAModelAndShareAChat(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	g := newGroup(t, a, "family", true)
	joinGroup(t, a, g, b, false)
	bID := b.ID.ID.String()

	if _, err := a.Node.SendNoteKind(g.ID(), "", "question", "why is the sky blue?", "tiny"); err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("because ", 600) // 4800 bytes
	v, err := a.Node.SendNoteKind(g.ID(), "", "answer", long, "tiny")
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Text) > NoteMaxText || !strings.HasSuffix(v.Text, noteCutMark) || v.Kind != "answer" || v.About != "tiny" {
		t.Fatalf("a long answer: %d bytes, kind %q about %q", len(v.Text), v.Kind, v.About)
	}
	for name, err := range map[string]error{
		"a question to one member": func() error { _, e := a.Node.SendNoteKind(g.ID(), bID, "question", "x", "tiny"); return e }(),
		"a question to no model":   func() error { _, e := a.Node.SendNoteKind(g.ID(), "", "question", "x", ""); return e }(),
		"a line by hand":           func() error { _, e := a.Node.SendNoteKind(g.ID(), "", "member_removed", "", bID); return e }(),
		"a long written message":   func() error { _, e := a.Node.SendNoteKind(g.ID(), "", "", long, ""); return e }(),
	} {
		if err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	waitFor(t, "bob to have the question and the answer", func() bool {
		return slices.Equal(kinds(t, b, g.ID(), "room"), []string{"question tiny", "answer tiny"})
	})

	// A chat: three pieces, the second longer than two messages.
	parts := []ChatPart{{"user", "first question"}, {"model", strings.Repeat("word ", 1300)}, {"user", "thanks"}}
	count, err := a.Node.ShareChat(g.ID(), bID, "Sky colours", parts)
	if err != nil || count != 5 {
		t.Fatalf("sharing a chat: %d messages, %v", count, err)
	}
	wantKinds := []string{"chat_user Sky colours", "chat_model Sky colours", "chat_model Sky colours", "chat_model Sky colours", "chat_user Sky colours"}
	waitFor(t, "bob to have the shared chat in order", func() bool { return slices.Equal(kinds(t, b, g.ID(), a.ID.ID.String()), wantKinds) })
	th, _ := b.Node.NoteThread(g.ID(), a.ID.ID.String(), 0, 0)
	joined := th[1].Text + " " + th[2].Text + " " + th[3].Text
	if th[0].Text != "first question" || th[4].Text != "thanks" || joined != strings.TrimSpace(strings.Repeat("word ", 1300)) {
		t.Fatalf("the shared chat arrived changed (%d, %d, %d bytes)", len(th[1].Text), len(th[2].Text), len(th[3].Text))
	}
	// Too long, empty, or with a piece that is neither side of a chat.
	if _, err := a.Node.ShareChat(g.ID(), "", "big", []ChatPart{{"model", strings.Repeat("x", (NoteMaxShare+1)*NoteMaxText)}}); err == nil {
		t.Fatal("a chat that needs more messages than allowed was shared")
	}
	if got := len(kinds(t, a, g.ID(), "room")); got != 2 {
		t.Fatalf("a refused chat left %d messages in the room, want the 2 from before", got)
	}
	if _, err := a.Node.ShareChat(g.ID(), "", "none", nil); err == nil {
		t.Fatal("an empty chat was shared")
	}
	if _, err := a.Node.ShareChat(g.ID(), "", "odd", []ChatPart{{"system", "x"}}); err == nil {
		t.Fatal("a piece that is neither question nor answer was shared")
	}
}

// Each computer chooses how long it keeps messages. Older ones are deleted
// there and not taken from others, who are told to stop offering them.
func TestHowLongMessagesAreKept(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	// The group must be older than the messages below.
	g := newGroup(t, a, "family", true)
	joinGroup(t, a, g, b, false)
	if a.Node.NoteKeepDays() != 30 {
		t.Fatalf("messages are kept %d days by default, want 30", a.Node.NoteKeepDays())
	}
	for _, d := range []int{0, -1, NoteKeepMaxDays + 1} {
		if a.Node.SetNoteKeepDays(d) == nil {
			t.Fatalf("keeping messages for %d days was accepted", d)
		}
	}
	day := 24 * time.Hour
	old := func(n *testNode, age time.Duration, text string) {
		t.Helper()
		sc := n.Node.noteScope(g.ID())
		sc.notBefore = 0 // as if the group had existed then
		if _, err := n.Node.writeNote(n.Groups.Get(g.ID()), sc, "", pb.NoteKind_NOTE_TEXT, text, "", time.Now().Add(-age).UnixMilli()); err != nil {
			t.Fatal(err)
		}
		n.Node.deliverNotes(n.Groups.Get(g.ID()), "")
	}
	// (Notes written before their group exists are refused whatever the
	// setting, so the receiving side is checked with the setting alone.)
	sc := a.Node.noteScope(g.ID())
	sc.notBefore = 0
	now := time.Now()
	mk := func(age time.Duration) *pb.SignedNote {
		return signedNote(t, b.ID, &pb.Note{GroupId: g.ID(), From: b.ID.ID.String(), Text: "x", SentUnixMs: now.Add(-age).UnixMilli()})
	}
	if _, _, err := parseNote(mk(20*day), sc, now); err != nil {
		t.Fatalf("a message 20 days old was refused with the default setting: %v", err)
	}
	if err := a.Node.SetNoteKeepDays(7); err != nil {
		t.Fatal(err)
	}
	sc.keep = a.Node.noteKeep()
	if _, from, err := parseNote(mk(20*day), sc, now); !errors.Is(err, errNoteOld) || from != b.ID.ID {
		t.Fatalf("a message 20 days old with 7 days kept: %v", err)
	}
	if _, _, err := parseNote(mk(6*day), sc, now); err != nil {
		t.Fatalf("a message 6 days old was refused with 7 days kept: %v", err)
	}
	// A shorter time deletes what is older, here and only here.
	old(a, 5*day, "five days old")
	old(a, 2*day, "two days old")
	if got := texts(t, a, "room"); len(got) != 2 {
		t.Fatalf("alice has %v", got)
	}
	if err := a.Node.SetNoteKeepDays(3); err != nil {
		t.Fatal(err)
	}
	if got := texts(t, a, "room"); !slices.Equal(got, []string{"two days old"}) {
		t.Fatalf("after keeping 3 days alice has %v", got)
	}
	ov, _ := a.Node.NotesOverview(g.ID())
	if ov.KeepDays != 3 {
		t.Fatalf("the overview says %d days", ov.KeepDays)
	}
	// The setting is stored: it is what a start of the node reads.
	a.Node.notes.keep.Store(99)
	a.Node.loadNoteKeep()
	if a.Node.NoteKeepDays() != 3 {
		t.Fatalf("after a restart messages are kept %d days", a.Node.NoteKeepDays())
	}
}
