package node

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// Two sides with the same notes get the same summary, in whatever order
// they list them; one note more changes exactly its bucket; another salt
// gives another summary.
func TestNoteSummary(t *testing.T) {
	ids := make([][]byte, 500)
	for i := range ids {
		ids[i] = make([]byte, p2p.NoteIDLen)
		_, _ = rand.Read(ids[i])
	}
	salt := []byte("0123456789abcdef")
	nb := noteBuckets(len(ids))
	if nb != 32 || noteBuckets(10) != 16 || noteBuckets(1<<20) != p2p.MaxNoteBuckets {
		t.Fatalf("buckets: %d for 500, %d for 10, %d for a million", nb, noteBuckets(10), noteBuckets(1<<20))
	}
	a, _ := notePrints(salt, nb, ids)
	back := make([][]byte, len(ids))
	for i := range ids {
		back[len(ids)-1-i] = ids[i]
	}
	b, _ := notePrints(salt, nb, back)
	if !bytes.Equal(a, b) || len(a) != nb*p2p.NotePrintLen {
		t.Fatal("the same notes in another order give another summary")
	}
	c, of := notePrints(salt, nb, ids[:len(ids)-1])
	differ := 0
	for i := 0; i < nb; i++ {
		if !bytes.Equal(a[i*p2p.NotePrintLen:(i+1)*p2p.NotePrintLen], c[i*p2p.NotePrintLen:(i+1)*p2p.NotePrintLen]) {
			differ++
		}
	}
	if differ != 1 || len(of) != len(ids)-1 {
		t.Fatalf("one note less changed %d buckets", differ)
	}
	if d, _ := notePrints([]byte("fedcba9876543210"), nb, ids); bytes.Equal(a, d) {
		t.Fatal("another salt gives the same summary")
	}
}

// putRoom stores room notes on a node without passing them on.
func putRoom(t *testing.T, n *testNode, gid string, notes []*pb.SignedNote) {
	t.Helper()
	sc := n.Node.noteScope(gid)
	var items []keepItem
	for _, sn := range notes {
		nt, from, err := parseNote(sn, sc, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, keepItem{sn: sn, nt: nt, from: from, conv: store.RoomConv})
	}
	if _, fresh := n.keepNotes(sc, items); len(fresh) != len(notes) {
		t.Fatal("notes were not stored")
	}
}

func roomCount(n *testNode, gid string) int {
	ids, _ := n.Store.RoomNoteIDs(gid, 0)
	return len(ids)
}

// A room sync in a large group starts with a summary: with the same notes
// on both sides nothing more is sent, and with a difference only the
// buckets that differ are listed. Notes by ID are handed out like a sync:
// only the room, only to members, at a bounded rate.
func TestRoomSyncBySummary(t *testing.T) {
	if testing.Short() {
		t.Skip("six nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 6)
	a, b, c := nodes[1], nodes[2], nodes[3]
	for _, nd := range nodes {
		nd.notes.noLines.Store(true)
	}
	cID := c.ID.ID.String()
	var common, extra []*pb.SignedNote
	for i := 0; i < 150; i++ {
		common = append(common, signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: fmt.Sprint("c", i)}))
	}
	for i := 0; i < 7; i++ {
		extra = append(extra, signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: fmt.Sprint("x", i)}))
	}
	base := roomCount(a, gid) // lines about the group, if any
	putRoom(t, a, gid, common)
	putRoom(t, a, gid, extra)
	baseB := roomCount(b, gid)
	putRoom(t, b, gid, common)

	svc := (*services)(a.Node)
	g := b.Groups.Get(gid)
	since := time.Now().Add(-time.Hour).UnixMilli()
	ids, _ := b.Store.RoomNoteIDs(gid, since)
	salt := bytes.Repeat([]byte{7}, p2p.NoteSaltLen)
	nb := noteBuckets(len(ids))
	prints, of := notePrints(salt, nb, ids)

	// The summary: a says which buckets differ. (A member is answered one
	// sync per interval, and b asked when it connected.)
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	resp := svc.NotesSync(b.ID.ID, &pb.NoteSyncRequest{GroupId: gid, SinceUnixMs: since, Salt: salt, Buckets: uint32(nb), Prints: prints})
	if resp.Error != pb.ErrorCode_ERROR_UNSPECIFIED || !resp.Compared || len(resp.Notes) != 0 {
		t.Fatalf("summary: %v compared=%v notes=%d", resp.Error, resp.Compared, len(resp.Notes))
	}
	bits := 0
	for i := 0; i < nb; i++ {
		if bitSet(resp.Differ, i) {
			bits++
		}
	}
	if want := 7 + base + baseB; bits == 0 || bits > want {
		t.Fatalf("%d buckets differ; at most %d notes do", bits, want)
	}
	// A member is answered one sync per interval, in this form too.
	if r := svc.NotesSync(b.ID.ID, &pb.NoteSyncRequest{GroupId: gid, Salt: salt, Buckets: uint32(nb), Prints: prints}); r.Error != pb.ErrorCode_RATE_LIMITED {
		t.Fatalf("a second sync at once: %v", r.Error)
	}
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	// The list for those buckets: exactly what b lacks comes back.
	var have [][]byte
	for i, id := range ids {
		if bitSet(resp.Differ, of[i]) {
			have = append(have, id)
		}
	}
	if len(have) >= len(ids) {
		t.Fatalf("the list for the buckets that differ names %d of %d notes", len(have), len(ids))
	}
	r2 := svc.NotesSync(b.ID.ID, &pb.NoteSyncRequest{GroupId: gid, SinceUnixMs: since, Salt: salt, Buckets: uint32(nb), Differ: resp.Differ, Have: have})
	if r2.Error != pb.ErrorCode_ERROR_UNSPECIFIED || len(r2.Notes) != 7+base {
		t.Fatalf("the list: %v, %d notes, want %d", r2.Error, len(r2.Notes), 7+base)
	}

	// The whole exchange, as a node runs it.
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	if !b.Node.syncBySummary(ctxT(t), g, a.ID.ID, b.Node.noteScope(gid), ids, since) {
		t.Fatal("the summary exchange was given up")
	}
	if got := roomCount(b, gid); got < baseB+157 {
		t.Fatalf("b holds %d room notes after the exchange, want at least %d", got, baseB+157)
	}
	// With the same on both sides nothing is listed and nothing sent.
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	waitFor(t, "a and b hold the same", func() bool { return roomCount(a, gid) == roomCount(b, gid) })
	ids, _ = b.Store.RoomNoteIDs(gid, since)
	prints, _ = notePrints(salt, noteBuckets(len(ids)), ids)
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	r3 := svc.NotesSync(b.ID.ID, &pb.NoteSyncRequest{GroupId: gid, SinceUnixMs: since, Salt: salt, Buckets: uint32(noteBuckets(len(ids))), Prints: prints})
	if !r3.Compared || bytes.ContainsFunc(r3.Differ, func(r rune) bool { return r != 0 }) {
		t.Fatalf("the same notes on both sides: compared=%v differ=%x", r3.Compared, r3.Differ)
	}

	// Notes by ID.
	key := noteKey(extra[0].Note)
	dm := signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, To: a.ID.ID.String(), Text: "for alice alone"})
	if have, _ := svc.Notes(c.ID.ID, []*pb.SignedNote{dm}); len(have) != 1 {
		t.Fatal("a note to one member was refused")
	}
	r4 := svc.NotesSync(b.ID.ID, &pb.NoteSyncRequest{GroupId: gid, Want: [][]byte{key, noteKey(dm.Note), bytes.Repeat([]byte{1}, p2p.NoteIDLen)}})
	if r4.Error != pb.ErrorCode_ERROR_UNSPECIFIED || len(r4.Notes) != 1 || !bytes.Equal(noteKey(r4.Notes[0].Note), key) {
		t.Fatalf("notes by ID: %v, %d notes (a note to one member must not be handed out)", r4.Error, len(r4.Notes))
	}
	if r := svc.NotesSync(b.ID.ID, &pb.NoteSyncRequest{GroupId: gid, Want: [][]byte{key}}); r.Error != pb.ErrorCode_RATE_LIMITED {
		t.Fatalf("a second request by ID at once: %v", r.Error)
	}
	x := newNode(t, "outsider", 0)
	if r := svc.NotesSync(x.ID.ID, &pb.NoteSyncRequest{GroupId: gid, Want: [][]byte{key}}); r.Error != pb.ErrorCode_NOT_MEMBER || len(r.Notes) != 0 {
		t.Fatalf("an outsider asked by ID: %v, %d notes", r.Error, len(r.Notes))
	}
}

// A member that is offered a room note it lacks asks for it, and gets it;
// what it remembers of offers is bounded per member; offers from outside
// the group are ignored.
func TestOfferedNotesAreAskedFor(t *testing.T) {
	if testing.Short() {
		t.Skip("six nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 6)
	a, b, c := nodes[1], nodes[2], nodes[3]
	cID := c.ID.ID.String()
	note := signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: "offered"})
	putRoom(t, b, gid, []*pb.SignedNote{note})
	key := noteKey(note.Note)
	if a.Store.HasNote(key) {
		t.Fatal("a holds the note before it was offered")
	}
	svc := (*services)(a.Node)
	x := newNode(t, "outsider", 0)
	svc.NotesOffered(x.ID.ID, []*pb.NoteOffer{{GroupId: gid, Ids: [][]byte{key}}})
	a.notes.mu.Lock()
	n := len(a.notes.wanted)
	a.notes.mu.Unlock()
	if n != 0 {
		t.Fatal("an offer from outside the group was noted")
	}
	svc.NotesOffered(b.ID.ID, []*pb.NoteOffer{{GroupId: gid, Ids: [][]byte{key}}})
	waitFor(t, "a asked b for the offered note and holds it", func() bool { return a.Store.HasNote(key) })
	waitFor(t, "the offer is forgotten", func() bool {
		a.notes.mu.Lock()
		defer a.notes.mu.Unlock()
		return len(a.notes.wanted) == 0 && len(a.notes.wantOf) == 0
	})

	// Asking for offered notes is not a way around what a push may
	// bring: an author's notes are taken as fast as its own limit allows,
	// whoever offers them.
	var burst []*pb.SignedNote
	var keys [][]byte
	for i := 0; i < noteBurst+150; i++ {
		sn := signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: fmt.Sprint("burst ", i)})
		burst = append(burst, sn)
		keys = append(keys, noteKey(sn.Note))
	}
	putRoom(t, b, gid, burst)
	svc.NotesOffered(b.ID.ID, []*pb.NoteOffer{{GroupId: gid, Ids: keys}})
	held := func() int {
		n := 0
		for _, k := range keys {
			if a.Store.HasNote(k) {
				n++
			}
		}
		return n
	}
	waitFor(t, "a took offered notes", func() bool { return held() > 100 })
	time.Sleep(4 * time.Second)
	if got := held(); got > noteBurst+60 {
		t.Fatalf("%d notes of one author were taken through offers within seconds; the author's limit is %d at once and %d a second", got, noteBurst, notePerSecond)
	}
	waitLong(t, "the offers are forgotten", func() bool {
		a.notes.mu.Lock()
		defer a.notes.mu.Unlock()
		return len(a.notes.wanted) == 0
	})

	// One member cannot fill the table.
	var many [][]byte
	for i := 0; i < noteWantedPeer+500; i++ {
		id := make([]byte, p2p.NoteIDLen)
		_, _ = rand.Read(id)
		many = append(many, id)
	}
	for i := 0; i < len(many); i += p2p.MaxNoteOffers {
		svc.NotesOffered(b.ID.ID, []*pb.NoteOffer{{GroupId: gid, Ids: many[i:min(i+p2p.MaxNoteOffers, len(many))]}})
	}
	a.notes.mu.Lock()
	n, of := len(a.notes.wanted), a.notes.wantOf[b.ID.ID]
	a.notes.mu.Unlock()
	if n > noteWantedPeer || of > noteWantedPeer {
		t.Fatalf("%d offers of one member are remembered (%d counted), limit %d", n, of, noteWantedPeer)
	}
	// Offers nobody can fill are given up.
	waitLong(t, "offers that nobody fills are forgotten", func() bool {
		a.notes.mu.Lock()
		defer a.notes.mu.Unlock()
		return len(a.notes.wanted) == 0
	})
}

// Six of the connected links get notes in full, always the same six.
func TestEagerLinks(t *testing.T) {
	a := newNode(t, "alice", 0)
	var conns []peer.ID
	for i := 0; i < 20; i++ {
		conns = append(conns, peer.ID(fmt.Sprint("peer-", i)))
	}
	first := a.eagerLinks(conns)
	if len(first) != noteEager {
		t.Fatalf("%d links get notes in full", len(first))
	}
	for i := 0; i < 5; i++ {
		conns[i], conns[19-i] = conns[19-i], conns[i]
		for p := range a.eagerLinks(conns) {
			if !first[p] {
				t.Fatal("the choice changed with the order of the list")
			}
		}
	}
	if got := a.eagerLinks(conns[:4]); len(got) != 4 {
		t.Fatalf("with 4 links, %d get notes in full", len(got))
	}
}

// In a group where members have more than six links, a room note reaches
// everybody although most links are only offered it, and a node with only
// such links to it gets it by asking.
func TestRoomNotesReachEverybodyWithOffers(t *testing.T) {
	if testing.Short() {
		t.Skip("sixteen nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 16)
	lazy := 0
	for _, nd := range nodes {
		g := nd.Groups.Get(gid)
		if conns := nd.Host.ConnectedIn(g); len(conns) > noteEager {
			lazy += len(conns) - len(nd.eagerLinks(conns))
		}
	}
	if lazy == 0 {
		t.Skip("no member has more than six connected links: nothing is offered in this group")
	}
	t.Logf("%d links in the group are offered notes instead of being sent them", lazy)
	for i := 0; i < 5; i++ {
		if _, err := nodes[1+i].Node.SendNote(gid, "", fmt.Sprint("note ", i)); err != nil {
			t.Fatal(err)
		}
	}
	waitLong(t, "every node holds the five notes", func() bool {
		for _, nd := range nodes {
			n := 0
			for _, tx := range texts(t, nd, "room") {
				if len(tx) > 5 && tx[:5] == "note " {
					n++
				}
			}
			if n != 5 {
				return false
			}
		}
		return true
	})

	// A node that only got offers: a note is stored on one node without
	// being passed on, and that node offers it to a link.
	a, b := nodes[2], nodes[3]
	var to *testNode
	for _, nd := range nodes {
		if nd != b && nd != a && b.Host.Connected(nd.ID.ID) {
			to = nd
			break
		}
	}
	if to == nil {
		t.Fatal("b has no connected link")
	}
	note := signedNote(t, a.ID, &pb.Note{GroupId: gid, From: a.ID.ID.String(), Text: "only offered"})
	putRoom(t, b, gid, []*pb.SignedNote{note})
	if _, err := b.Host.PushNotes(ctxT(t), to.ID.ID, nil, &pb.NoteOffer{GroupId: gid, Ids: [][]byte{noteKey(note.Note)}}); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the offered note is asked for and then reaches everybody", func() bool {
		for _, nd := range nodes {
			if !nd.Store.HasNote(noteKey(note.Note)) {
				return false
			}
		}
		return true
	})
}

// One author that is over its rate must not keep the room notes of the
// other authors away (finding S12 of the security review, second part):
// its notes are left out, the sync goes on behind them, and they arrive
// with a later sync once the author may send again.
func TestRoomSyncGoesOnPastAnAuthorOverItsRate(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	m := newNode(t, "mallory", 0)
	join(t, a, b)
	join(t, a, c)
	join(t, a, m)
	gid := a.groupID()
	waitFor(t, "mallory knows the members", func() bool {
		g := m.Groups.Get(gid)
		return g != nil && g.IsMember(b.ID.ID) && g.IsMember(c.ID.ID) && a.Host.Connected(m.ID.ID)
	})
	// Mallory holds 1,000 notes of its own, more than one answer carries,
	// and behind them a few notes of bob and carol.
	// (dated from now on: a note from before the group began is refused.)
	base := time.Now().UnixMilli()
	long := strings.Repeat("x", 700)
	var notes []*pb.SignedNote
	for i := 0; i < 1000; i++ {
		notes = append(notes, signedNote(t, m.ID, &pb.Note{GroupId: gid, From: m.ID.ID.String(), Text: fmt.Sprint("flood ", i, " ", long), SentUnixMs: base + int64(i)}))
	}
	for i := 0; i < 3; i++ {
		notes = append(notes, signedNote(t, b.ID, &pb.Note{GroupId: gid, From: b.ID.ID.String(), Text: fmt.Sprint("bob ", i), SentUnixMs: base + 2000 + int64(i)}))
		notes = append(notes, signedNote(t, c.ID, &pb.Note{GroupId: gid, From: c.ID.ID.String(), Text: fmt.Sprint("carol ", i), SentUnixMs: base + 3000 + int64(i)}))
	}
	putRoom(t, m, gid, notes)
	if _, more, _ := (*services)(m.Node).NotesMissing(gid, a.ID.ID, nil, 0); !more {
		t.Fatal("the notes fit into one answer: the test does not reach the code")
	}
	// Mallory has used up what it may send to alice.
	allow := func(tokens float64) {
		np := a.Node.notePeer(m.ID.ID)
		a.Node.notes.mu.Lock()
		np.tokens, np.refilled = tokens, time.Now()
		a.Node.notes.mu.Unlock()
	}
	count := func() (flood, others int) {
		for _, text := range texts(t, a, "room") {
			switch {
			case strings.HasPrefix(text, "flood "):
				flood++
			case strings.HasPrefix(text, "bob "), strings.HasPrefix(text, "carol "):
				others++
			}
		}
		return
	}
	time.Sleep(noteSyncEvery + 300*time.Millisecond) // a member answers one sync per interval
	allow(0)
	a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), m.ID.ID)
	flood, others := count()
	if others != 6 {
		t.Errorf("one sync with a member whose own notes are over its rate brought %d of the 6 notes of other members", others)
	}
	if flood > 100 {
		t.Errorf("%d notes of the member that is over its rate were taken", flood)
	}
	// Later the member may send again: what was left out arrives.
	held := roomCount(a, gid)
	time.Sleep(noteSyncEvery + 300*time.Millisecond)
	allow(noteBurst)
	a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), m.ID.ID)
	if got := roomCount(a, gid) - held; got < noteBurst-20 || got > noteBurst+20 {
		t.Errorf("after the member's allowance came back a sync brought %d of its notes, want about %d", got, noteBurst)
	}
}

// fixMsgSyncGroup starts alice, bob, carol and mallory in one group and
// returns them when mallory knows the others.
func fixMsgSyncGroup(t *testing.T) (a, b, c, m *testNode, gid string) {
	t.Helper()
	a = newNode(t, "alice", 0)
	b = newNode(t, "bob", 0)
	c = newNode(t, "carol", 0)
	m = newNode(t, "mallory", 0)
	join(t, a, b)
	join(t, a, c)
	join(t, a, m)
	gid = a.groupID()
	waitFor(t, "mallory knows the members", func() bool {
		g := m.Groups.Get(gid)
		return g != nil && g.IsMember(b.ID.ID) && g.IsMember(c.ID.ID) && a.Host.Connected(m.ID.ID)
	})
	return a, b, c, m, gid
}

// fixMsgRoomTexts counts the room notes of a node whose text starts with prefix.
func fixMsgRoomTexts(t *testing.T, n *testNode, gid, prefix string) (count int) {
	t.Helper()
	err := n.Store.RoomNotes(gid, 0, func(_, raw []byte, _ string) bool {
		var sn pb.SignedNote
		var nt pb.Note
		if proto.Unmarshal(raw, &sn) == nil && proto.Unmarshal(sn.Note, &nt) == nil && strings.HasPrefix(nt.Text, prefix) {
			count++
		}
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	return count
}

// A whole answer of notes that this node refuses (here: older than the
// 2,000 notes it keeps of one author) must not end the sync: the notes of
// other authors behind them arrive in the same sync.
func TestRoomSyncGoesOnPastRefusedNotes(t *testing.T) {
	a, b, c, m, gid := fixMsgSyncGroup(t)
	base := time.Now().UnixMilli()
	bID := b.ID.ID.String()
	// Alice holds as many notes of bob as it keeps of one author.
	var held []*pb.SignedNote
	for i := 0; i < noteMaxPerSender; i++ {
		held = append(held, signedNote(t, b.ID, &pb.Note{GroupId: gid, From: bID, Text: fmt.Sprint("newer ", i), SentUnixMs: base + 10000 + int64(i)}))
	}
	putRoom(t, a, gid, held)
	// Mallory holds 200 older notes of bob, more than one answer carries
	// and fewer than bob may send at once, and behind them notes of carol.
	long := strings.Repeat("x", 2900)
	var notes []*pb.SignedNote
	for i := 0; i < 200; i++ {
		notes = append(notes, signedNote(t, b.ID, &pb.Note{GroupId: gid, From: bID, Text: fmt.Sprint("older ", i, " ", long), SentUnixMs: base + int64(i)}))
	}
	for i := 0; i < 3; i++ {
		notes = append(notes, signedNote(t, c.ID, &pb.Note{GroupId: gid, From: c.ID.ID.String(), Text: fmt.Sprint("carol ", i), SentUnixMs: base + 1000 + int64(i)}))
	}
	putRoom(t, m, gid, notes)
	first, more, _ := (*services)(m.Node).NotesMissing(gid, a.ID.ID, nil, 0)
	if !more || len(first) >= 200 {
		t.Fatalf("the first answer holds %d notes (more: %v): the test does not reach the code", len(first), more)
	}
	time.Sleep(noteSyncEvery + 300*time.Millisecond) // a member answers one sync per interval
	a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), m.ID.ID)
	if got := fixMsgRoomTexts(t, a, gid, "carol "); got != 3 {
		t.Errorf("behind a whole answer of refused notes, %d of 3 notes of another member arrived in one sync", got)
	}
	if got := fixMsgRoomTexts(t, a, gid, "older "); got != 0 {
		t.Errorf("%d notes beyond what is kept of one author were stored", got)
	}
	if got := fixMsgRoomTexts(t, a, gid, "newer "); got != noteMaxPerSender {
		t.Errorf("%d of the author's newest notes are left, want %d", got, noteMaxPerSender)
	}
}

// Notes of one moment are not stepped over. A member that is over its rate
// dates 1,100 notes exactly like another member's note: that note arrives
// in one sync all the same, and the member's own notes arrive with later
// syncs, when it may send again.
func TestRoomSyncWithinOneMoment(t *testing.T) {
	a, b, _, m, gid := fixMsgSyncGroup(t)
	at := time.Now().UnixMilli()
	long := strings.Repeat("x", 700)
	var notes []*pb.SignedNote
	for i := 0; i < 1100; i++ {
		notes = append(notes, signedNote(t, m.ID, &pb.Note{GroupId: gid, From: m.ID.ID.String(), Text: fmt.Sprint("flood ", i, " ", long), SentUnixMs: at}))
	}
	// Bob's note comes late in the order of that moment (by ID), so it is
	// not in the first answer.
	var bobs *pb.SignedNote
	for bobs == nil || noteKey(bobs.Note)[0] < 0xf4 {
		bobs = signedNote(t, b.ID, &pb.Note{GroupId: gid, From: b.ID.ID.String(), Text: "bob in the same moment", SentUnixMs: at})
	}
	putRoom(t, m, gid, append(notes, bobs))
	first, more, _ := (*services)(m.Node).NotesMissing(gid, a.ID.ID, nil, 0)
	if !more || slices.ContainsFunc(first, func(sn *pb.SignedNote) bool { return bytes.Equal(sn.Note, bobs.Note) }) {
		t.Fatalf("bob's note is in the first answer (more: %v): the test does not reach the code", more)
	}
	allow := func(tokens float64) {
		np := a.Node.notePeer(m.ID.ID)
		a.Node.notes.mu.Lock()
		np.tokens, np.refilled = tokens, time.Now()
		a.Node.notes.mu.Unlock()
	}
	time.Sleep(noteSyncEvery + 300*time.Millisecond) // a member answers one sync per interval
	allow(0)
	a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), m.ID.ID)
	if got := fixMsgRoomTexts(t, a, gid, "bob "); got != 1 {
		t.Errorf("a note dated like 1,100 notes of a member that is over its rate did not arrive in one sync")
	}
	flood := fixMsgRoomTexts(t, a, gid, "flood ")
	if flood > 100 {
		t.Errorf("%d notes of the member that is over its rate were taken", flood)
	}
	// What was left out arrives when the member may send again.
	for i := 0; i < 2; i++ {
		time.Sleep(noteSyncEvery + 300*time.Millisecond)
		allow(noteBurst)
		a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), m.ID.ID)
	}
	if got := fixMsgRoomTexts(t, a, gid, "flood ") - flood; got < 2*noteBurst-40 || got > 2*noteBurst+60 {
		t.Errorf("two later syncs, each with the member's allowance back, brought %d of its notes, want about %d", got, 2*noteBurst)
	}
}

// Notes dated ahead that the user deleted (finding S13) do not come back
// by a sync, do not keep later notes away, and are not sent again at
// every sync: they are named as held, as a pushed note that was deleted is.
func TestRoomSyncAfterDeletingNotesDatedAhead(t *testing.T) {
	a, _, c, m, gid := fixMsgSyncGroup(t)
	svc := (*services)(a.Node)
	now := time.Now()
	long := strings.Repeat("x", 2900)
	// More than one answer carries, dated five minutes ahead.
	var ahead []*pb.SignedNote
	for i := 0; i < 250; i++ {
		ahead = append(ahead, signedNote(t, m.ID, &pb.Note{GroupId: gid, From: m.ID.ID.String(), Text: fmt.Sprint("ahead ", i, " ", long),
			SentUnixMs: now.Add(5*time.Minute).UnixMilli() + int64(i)}))
	}
	for i := 0; i < len(ahead); i += 50 {
		if have, code := svc.Notes(m.ID.ID, ahead[i:i+50]); len(have) != 50 {
			t.Fatalf("the notes dated ahead were not taken: %v", code)
		}
	}
	putRoom(t, m, gid, ahead)
	if _, more, _ := (*services)(m.Node).NotesMissing(gid, a.ID.ID, nil, 0); !more {
		t.Fatal("the notes dated ahead fit into one answer: the test does not reach the code")
	}
	if err := a.DeleteNotes("room"); err != nil {
		t.Fatal(err)
	}
	// Carol writes after that; its notes reach alice only by a sync with
	// mallory. One is dated before the deleted notes, one behind them.
	cID := c.ID.ID.String()
	putRoom(t, m, gid, []*pb.SignedNote{
		signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: "carol now"}),
		signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: "carol ahead", SentUnixMs: now.Add(8 * time.Minute).UnixMilli()}),
	})
	time.Sleep(noteSyncEvery + 300*time.Millisecond) // a member answers one sync per interval
	start := time.Now()
	a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), m.ID.ID)
	if got := fixMsgRoomTexts(t, a, gid, "carol "); got != 2 {
		t.Errorf("after the room was deleted, %d of 2 new notes of another member arrived in one sync", got)
	}
	if got := fixMsgRoomTexts(t, a, gid, "ahead "); got != 0 {
		t.Errorf("%d deleted notes came back", got)
	}
	// The deleted notes were not sent again: one answer was enough.
	if took := time.Since(start); took > noteSyncEvery {
		t.Errorf("the sync took %v: more than one answer was needed", took.Round(time.Millisecond))
	}
	// A second sync transfers nothing, by the list and by the summary:
	// both sides name the same notes.
	since := a.Store.NotesClearedMs(gid, store.RoomConv)
	have, err := a.Store.RoomNoteIDs(gid, since)
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := m.Store.RoomNoteIDs(gid, since)
	if err != nil {
		t.Fatal(err)
	}
	salt := make([]byte, p2p.NoteSaltLen)
	mine, _ := notePrints(salt, 16, have)
	other, _ := notePrints(salt, 16, theirs)
	if !bytes.Equal(mine, other) {
		t.Errorf("the summaries differ: alice names %d notes, mallory %d", len(have), len(theirs))
	}
	time.Sleep(noteSyncEvery + 300*time.Millisecond)
	if notes, more, code := (*services)(m.Node).NotesMissing(gid, a.ID.ID, have, since); len(notes) != 0 || more {
		t.Errorf("a second sync transfers %d notes (more: %v, %v)", len(notes), more, code)
	}
}
