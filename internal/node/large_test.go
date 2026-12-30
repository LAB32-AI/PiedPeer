package node

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// A group in which members are connected to their links only, made small
// enough for a test: twelve nodes that treat every group above four
// members as a large one. Each has eight links and is not connected to
// three of the others.
func largeGroup(t *testing.T, n int, knownEvery ...time.Duration) ([]*testNode, string) {
	t.Helper()
	every := 300 * time.Millisecond
	if len(knownEvery) > 0 {
		every = knownEvery[0]
	}
	nodes := make([]*testNode, n)
	for i := range nodes {
		nodes[i] = newNode(t, fmt.Sprintf("m%02d", i), 0, func(_ *config.Config, o *Options) {
			o.ConnectAll = 4
			o.KnownEvery = every
			o.IdleClose = 2 * time.Second
		})
		quickPulls(nodes[i])
	}
	g, err := nodes[0].Node.GroupCreate("large", true)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := nodes[0].Node.GroupInvite(g.ID(), time.Hour, n)
	if err != nil {
		t.Fatal(err)
	}
	for _, nd := range nodes[1:] {
		if _, err := nd.Node.GroupJoin(ctxT(t), tok, true); err != nil {
			t.Fatal(err)
		}
	}
	gid := g.ID()
	waitLong(t, "every node has the whole member list and its links", func() bool {
		for _, nd := range nodes {
			gg := nd.Groups.Get(gid)
			if gg == nil || gg.Size() != n {
				return false
			}
			for _, p := range gg.Links(nd.ID.ID, 4) {
				if !nd.Host.Connected(p) {
					nd.Host.ConnectMembers()
					return false
				}
			}
		}
		return true
	})
	return nodes, gid
}

// apart returns two nodes that are not linked to each other.
func apart(t *testing.T, nodes []*testNode, gid string) (a, b *testNode) {
	t.Helper()
	for _, x := range nodes[1:] {
		for _, y := range nodes[1:] {
			if x != y && !x.Groups.Get(gid).Linked(x.ID.ID, y.ID.ID, 4) {
				return x, y
			}
		}
	}
	t.Fatal("every member is linked to every other: this is not a large group")
	return nil, nil
}

func TestLargeGroupWorksOverLinks(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 12)
	a, b := apart(t, nodes, gid)
	aID, bID := a.ID.ID.String(), b.ID.ID.String()
	if l := len(a.Groups.Get(gid).Links(a.ID.ID, 4)); l >= len(nodes)-1 {
		t.Fatalf("a member has %d links in a group of %d", l, len(nodes))
	}

	// A connection that was only needed for joining goes away again: the
	// two are not linked, so neither keeps one to the other.
	waitLong(t, "no connection between two members that are not linked", func() bool {
		a.Host.ConnectMembers()
		b.Host.ConnectMembers()
		return !a.Host.Connected(b.ID.ID)
	})

	// b loads a model. a hears of it from its links, dials b and is served.
	importModel(t, b, "tiny", 64<<10, true)
	var served string
	waitLong(t, "a request from a member that is not connected to the only serving member", func() bool {
		res, _, err := chat(t, a, "tiny", []byte(`{"model":"tiny","max_tokens":4,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			return false
		}
		served = res.ServedBy
		return true
	})
	if served != bID {
		t.Fatalf("served by %q, want the member that has the model", served)
	}
	// The list of models names it too, for every member.
	waitLong(t, "every member lists the model", func() bool {
		for _, nd := range nodes {
			all, err := nd.Node.AllModels(ctxT(t))
			if err != nil || !slices.ContainsFunc(all, func(v *ModelView) bool { return slices.Contains(v.Names, "tiny") }) {
				return false
			}
		}
		return true
	})

	// A room message reaches everybody, also those its author is not
	// connected to: members pass it on.
	if _, err := a.Node.SendNote(gid, "", "hello all"); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the room message at every member", func() bool {
		for _, nd := range nodes {
			th, err := nd.Node.NoteThread(gid, "room", 0, 50)
			if err != nil || !slices.ContainsFunc(th, func(v NoteView) bool { return v.Text == "hello all" && v.From == aID }) {
				return false
			}
		}
		return true
	})

	// A message to one member: that member is dialled.
	if _, err := a.Node.SendNote(gid, bID, "just you"); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the direct message", func() bool {
		th, err := b.Node.NoteThread(gid, aID, 0, 50)
		return err == nil && len(th) == 1 && th[0].Text == "just you"
	})
	for _, nd := range nodes {
		if nd == a || nd == b {
			continue
		}
		if th, _ := nd.Node.NoteThread(gid, aID, 0, 50); len(th) != 0 {
			t.Fatalf("%s holds a message that was for another member", nd.Cfg.NodeName)
		}
	}

	// A model's files come from a member that is not a link.
	id := importModel(t, b, "big", manifest.PieceSize+4321, false)
	waitLong(t, "a download from a member that is not connected", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return a.Node.Pull(ctx, "big", "", nil) == nil
	})
	if !complete(a, id) {
		t.Fatal("the model is not complete")
	}

	// The owner removes b: every member drops it, b learns it.
	if err := nodes[0].Node.GroupRemove(gid, bID); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the removal at every member", func() bool {
		for _, nd := range nodes {
			if nd == b {
				continue
			}
			if nd.Groups.Get(gid).IsMember(b.ID.ID) {
				return false
			}
		}
		return b.Groups.Get(gid) == nil
	})
	if _, _, err := b.Host.QueryCaps(ctxT(t), gid, a.ID.ID, false); err == nil {
		t.Fatal("the removed member still got an answer from a member")
	}
}

// What a member may pass on in a large group: room notes of current
// members, and nothing else.
func TestLargeGroupPassedOnNotesAreChecked(t *testing.T) {
	if testing.Short() {
		t.Skip("six nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 6)
	a, b, c := nodes[1], nodes[2], nodes[3]
	x := newNode(t, "outsider", 0)
	svc := (*services)(a.Node)
	aID, cID := a.ID.ID.String(), c.ID.ID.String()

	refused := map[string]*pb.SignedNote{
		"written by an outsider":           signedNote(t, x.ID, &pb.Note{GroupId: gid, From: x.ID.ID.String(), Text: "x"}),
		"signed by bob in carol's name":    signedNote(t, b.ID, &pb.Note{GroupId: gid, From: cID, Text: "x"}),
		"carol's note to alice":            signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, To: aID, Text: "x"}),
		"carol's note to somebody else":    signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, To: nodes[4].ID.ID.String(), Text: "x"}),
		"carol's note, changed on the way": tamper(signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: "pay alice"})),
	}
	for name, sn := range refused {
		if have, code := svc.Notes(b.ID.ID, []*pb.SignedNote{sn}); code != pb.ErrorCode_ERROR_UNSPECIFIED || len(have) != 0 {
			t.Errorf("%s, passed on by bob: accepted (have %d, code %s)", name, len(have), code)
		}
	}
	count := func() int {
		c := 0
		_ = a.Store.RoomNotes(gid, 0, func(_, _ []byte, _ string) bool { c++; return true })
		th, _ := a.Node.NoteThread(gid, cID, 0, 50)
		return c + len(th)
	}
	if got := count(); got != 0 {
		t.Fatalf("%d notes that must be refused were stored", got)
	}

	// Carol's room note, passed on by bob, is taken, once.
	good := signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: "fine"})
	for i := 0; i < 3; i++ {
		if have, _ := svc.Notes(b.ID.ID, []*pb.SignedNote{good}); len(have) != 1 {
			t.Fatal("a room note of a member, passed on by another member, was refused")
		}
	}
	if got := count(); got != 1 {
		t.Fatalf("the note is stored %d times", got)
	}

	// An author cannot get more into the group through others than it
	// could send itself: the burst, and then a few per second.
	taken := 0
	for i := 0; i < noteBurst+200; i++ {
		sn := signedNote(t, c.ID, &pb.Note{GroupId: gid, From: cID, Text: fmt.Sprint("n", i)})
		// From several members in turn, so that no one of them is over
		// what it may pass on.
		from := nodes[2+i%3].ID.ID
		if from == c.ID.ID {
			from = b.ID.ID
		}
		if have, _ := svc.Notes(from, []*pb.SignedNote{sn}); len(have) == 1 {
			taken++
		}
	}
	if taken > noteBurst+20 || taken < noteBurst-20 {
		t.Fatalf("%d notes of one author were taken from members that passed them on; the author's own limit is %d at once", taken, noteBurst)
	}
	// Bringing notes of an author that are held here already does not
	// use up what that author may send.
	more := signedNote(t, nodes[4].ID, &pb.Note{GroupId: gid, From: nodes[4].ID.ID.String(), Text: "first"})
	if have, _ := svc.Notes(nodes[5].ID.ID, []*pb.SignedNote{more}); len(have) != 1 {
		t.Fatal("a room note was refused")
	}
	for i := 0; i < noteBurst+50; i++ {
		_, _ = svc.Notes(nodes[2+i%3].ID.ID, []*pb.SignedNote{more})
	}
	next := signedNote(t, nodes[4].ID, &pb.Note{GroupId: gid, From: nodes[4].ID.ID.String(), Text: "second"})
	if have, _ := svc.Notes(nodes[5].ID.ID, []*pb.SignedNote{next}); len(have) != 1 {
		t.Fatal("an author's new note was refused after others brought its old one many times")
	}
}

// What a node remembers about which member holds which note is filled by
// what members send: it is bounded for all members together and goes with
// a member that is no longer connected.
func TestHoldsTablesAreBounded(t *testing.T) {
	a := newNode(t, "alice", 0)
	note := func(i int) *pb.SignedNote {
		return &pb.SignedNote{Note: []byte(fmt.Sprintf("note %d", i))}
	}
	held := func() (entries, members int) {
		a.notes.mu.Lock()
		defer a.notes.mu.Unlock()
		for _, q := range a.notes.queue {
			entries += len(q.holds)
		}
		if entries != a.notes.held {
			t.Fatalf("the count of entries is %d, the tables hold %d", a.notes.held, entries)
		}
		return entries, len(a.notes.queue)
	}
	// 64 members that are not connected each bring 6,000 notes: more
	// than may be remembered for all together.
	const members, each = 64, 6000
	for m := 0; m < members; m++ {
		p := peer.ID(fmt.Sprintf("member-%02d", m))
		for i := 0; i < each; i++ {
			a.holds(p, note(m*each+i))
			a.holds(p, note(m*each+i)) // twice: counted once
		}
	}
	entries, n := held()
	if entries > noteHoldsAll || n != members {
		t.Fatalf("%d entries for %d members; at most %d may be kept", entries, n, noteHoldsAll)
	}
	if entries == 0 {
		t.Fatal("nothing is remembered at all")
	}
	a.dropIdleQueues()
	if entries, n := held(); entries != 0 || n != 0 {
		t.Fatalf("%d entries for %d members are kept for members that are not connected", entries, n)
	}
}

// A link that asks again is named only the members about whom there is
// something new for it; a link that asks without "again", and any member
// that is not a link, gets everything.
func TestLinksAreToldOnlyWhatChanged(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 12, time.Hour) // nobody asks by itself
	a, far := apart(t, nodes, gid)
	g := a.Groups.Get(gid)
	other := far.ID.ID
	var link peer.ID
	var about []peer.ID
	for _, nd := range nodes {
		switch id := nd.ID.ID; {
		case id == a.ID.ID, id == other:
		case g.Linked(a.ID.ID, id, 4) && link == "":
			link = id
		default:
			about = append(about, id)
		}
	}
	if link == "" || other == "" || len(about) < 3 {
		t.Fatalf("link %q, other %q, %d more", link, other, len(about))
	}
	model := func(s string) []*pb.ModelInfo {
		return []*pb.ModelInfo{{ModelId: s, Seeding: true}}
	}
	// Whole spans back from now, so that "a span later" below is certain.
	base := time.Now().Add(-2 * knownEpoch)
	k := &a.Node.known
	k.mu.Lock()
	k.groups = map[string]map[peer.ID]*knownPeer{gid: {}}
	for _, id := range about {
		ms := model("m1")
		k.groups[gid][id] = &knownPeer{models: ms, at: base, hops: 1, sid: id.String(), sig: offerSig(ms, 0)}
	}
	k.mu.Unlock()
	names := func(to peer.ID, again bool) int {
		return len(a.Node.knownFor(gid, to, nil, again))
	}
	if got := names(link, false); got != len(about) {
		t.Fatalf("first answer to a link names %d members, want %d", got, len(about))
	}
	if got := names(link, true); got != 0 {
		t.Fatalf("nothing changed, and the link is named %d members again", got)
	}
	// One member offers something else now.
	k.mu.Lock()
	ms := model("m2")
	k.groups[gid][about[0]] = &knownPeer{models: ms, at: base, hops: 1, sid: about[0].String(), sig: offerSig(ms, 0)}
	k.mu.Unlock()
	if got := a.Node.knownFor(gid, link, nil, true); len(got) != 1 || got[0].PeerId != about[0].String() {
		t.Fatalf("after one member changed its offer the link is named %d members", len(got))
	}
	// Another was heard of again a moment later: nothing for the link.
	// A whole span later: it is named, so that it does not grow old there.
	k.mu.Lock()
	k.groups[gid][about[1]].at = base.Add(time.Second)
	k.mu.Unlock()
	if got := names(link, true); got > 1 {
		t.Fatalf("a member heard of a second later: the link is named %d members", got)
	}
	k.mu.Lock()
	k.groups[gid][about[1]].at = base.Add(knownEpoch + time.Second)
	k.mu.Unlock()
	if got := a.Node.knownFor(gid, link, nil, true); len(got) != 1 || got[0].PeerId != about[1].String() {
		t.Fatalf("a member heard of a span later: the link is named %d members", len(got))
	}
	// A member that is not a link gets all of it every time, and nothing
	// is remembered about it.
	for i := 0; i < 2; i++ {
		if got := names(other, true); got != len(about) {
			t.Fatalf("a member that is not a link is named %d members, want %d", got, len(about))
		}
	}
	// The link starts anew (no "again"): everything.
	if got := names(link, false); got != len(about) {
		t.Fatalf("a link that asks without again is named %d members, want %d", got, len(about))
	}
	k.mu.Lock()
	n := len(k.told[gid])
	k.mu.Unlock()
	if n != 1 {
		t.Fatalf("what was told is remembered for %d members, want 1 (the link)", n)
	}
}
