package node

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

func fixMsgModel(i int, serving bool, names ...string) *pb.ModelInfo {
	return &pb.ModelInfo{ModelId: fmt.Sprintf("%064x", i+1), Serving: serving, Seeding: !serving, Names: names}
}

// What links say about a member is bounded for each link and for all of
// them together, and one link cannot fill the entry so that another
// link's claim finds no room (finding S11 of the security review).
func TestHearsayBounds(t *testing.T) {
	now := time.Now()
	l1, l2, l3 := peer.ID("link-1"), peer.ID("link-2"), peer.ID("link-3")
	e := &knownPeer{models: []*pb.ModelInfo{fixMsgModel(0, true, "tiny")}, at: now.Add(-time.Minute), hops: 1}
	e.spread(l1)
	has := func(m *pb.ModelInfo) bool {
		return slices.ContainsFunc(e.models, func(x *pb.ModelInfo) bool { return sameClaim(x, m) })
	}
	// One link names 40 other models, in three statements, each "just now".
	for i := 0; i < 40; i++ {
		e.add(l2, []*pb.ModelInfo{fixMsgModel(100+i, false)}, now)
	}
	if _, n := e.oldestOf(l2); n != knownModels {
		t.Fatalf("one link holds %d claims about a member, the bound is %d", n, knownModels)
	}
	if !has(fixMsgModel(0, true, "tiny")) {
		t.Fatal("a link that names many models removed what another link said")
	}
	// It says other things about the same model: that is added, the first
	// claim stays.
	e.add(l2, []*pb.ModelInfo{fixMsgModel(0, false, "tiny"), fixMsgModel(0, true, "other")}, now)
	if !has(fixMsgModel(0, true, "tiny")) {
		t.Fatal("a link that says something else about a model removed what another link said about it")
	}
	// A second link fills the rest; a third one still finds room, at the
	// cost of the links that hold most.
	for i := 0; i < 40; i++ {
		e.add(l3, []*pb.ModelInfo{fixMsgModel(200+i, false)}, now)
	}
	if len(e.models) != knownClaims || len(e.seen) != knownClaims || len(e.by) != knownClaims {
		t.Fatalf("%d claims about a member (%d times, %d sources), the bound is %d", len(e.models), len(e.seen), len(e.by), knownClaims)
	}
	if !has(fixMsgModel(0, true, "tiny")) {
		t.Fatal("two links that fill the entry removed what a third link said")
	}
	l4 := peer.ID("link-4")
	for i := 0; i < 4; i++ {
		if !e.add(l4, []*pb.ModelInfo{fixMsgModel(300+i, true)}, now.Add(-5*time.Minute)) {
			t.Fatalf("claim %d of a further link found no room in an entry that two links filled", i)
		}
	}
	if len(e.models) != knownClaims {
		t.Fatalf("%d claims, the bound is %d", len(e.models), knownClaims)
	}
	// Claims expire by their own age; the others stay.
	if !e.expire(now.Add(knownTTL-2*time.Minute)) || !has(fixMsgModel(0, true, "tiny")) {
		t.Fatal("a claim expired before its time")
	}
	if !e.expire(now.Add(knownTTL-30*time.Second)) || has(fixMsgModel(0, true, "tiny")) || has(fixMsgModel(300, true)) {
		t.Fatal("claims older than knownTTL did not expire")
	}
	if e.expire(now.Add(knownTTL + time.Second)) {
		t.Fatalf("%d claims left after knownTTL", len(e.models))
	}

	// What the member said itself: a link's claim that the member said
	// something else before that is not added; a later one is.
	own := &knownPeer{models: []*pb.ModelInfo{fixMsgModel(0, true, "tiny")}, at: now, own: now}
	if own.add(l1, []*pb.ModelInfo{fixMsgModel(1, true)}, now.Add(-time.Second)) || len(own.models) != 1 {
		t.Fatal("a claim older than the member's own word was added to it")
	}
	if !own.add(l1, []*pb.ModelInfo{fixMsgModel(1, true)}, now.Add(time.Second)) || len(own.models) != 2 {
		t.Fatal("a claim newer than the member's own word was not added")
	}
}

// A wrong claim that a link adds about a member is not kept alive by
// honest nodes that pass it to each other, also while newer true claims
// about the same member travel with it; and the member's own word removes
// it. (The other direction, a link that leaves the truth out, is
// TestSecurityReview_MSG_OneLinkOverrulesWhatOthersHeard.)
func TestAWrongClaimGrowsOldAndGoes(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid, h, a1, _, model := reviewMsgHearsayGroup(t)
	hID := h.ID.ID.String()
	g := a1.Groups.Get(gid)
	// a1 and one of its links, b, are the two honest nodes; another link
	// of a1 makes the wrong claim.
	links := reviewMsgLinksOf(t, a1, gid, h.ID.ID)
	liar := links[1]
	var b *testNode
	for _, nd := range nodes {
		if nd.ID.ID == links[0] {
			b = nd
		}
	}
	wrong := strings.Repeat("cd", 32)
	said := func(age uint32, id string) *pb.CapsResponse {
		return &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: hID, FreeSlots: 1, AgeSeconds: age, Hops: 1,
			Models: []*pb.ModelInfo{{ModelId: id, Names: []string{"tiny"}, Serving: true}}}}}
	}
	ageOf := func(n *testNode, id string) (time.Duration, bool) {
		n.Node.known.mu.Lock()
		defer n.Node.known.mu.Unlock()
		e := n.Node.known.groups[gid][h.ID.ID]
		if e == nil {
			return 0, false
		}
		for i, m := range e.models {
			if m.ModelId == id {
				if e.seen == nil {
					return time.Since(e.at), true
				}
				return time.Since(e.seen[i]), true
			}
		}
		return 0, false
	}
	// The wrong claim is made once, ten minutes old. The true one is heard
	// again and again, and the two honest nodes tell each other all they
	// know each time.
	a1.Node.learn(g, liar, said(600, wrong))
	for i := 0; i < 5; i++ {
		a1.Node.learn(g, b.ID.ID, said(uint32(40-i), model))
		b.Node.learn(b.Groups.Get(gid), a1.ID.ID, &pb.CapsResponse{Known: a1.Node.knownFor(gid, b.ID.ID, nil, false)})
		a1.Node.learn(g, b.ID.ID, &pb.CapsResponse{Known: b.Node.knownFor(gid, a1.ID.ID, nil, false)})
	}
	for _, n := range []*testNode{a1, b} {
		if age, ok := ageOf(n, wrong); !ok || age < 595*time.Second {
			t.Errorf("%s: the wrong claim is %v old after being passed back and forth (held: %v); it was 600 s old when it was made", n.Cfg.NodeName, age.Round(time.Second), ok)
		}
		if age, ok := ageOf(n, model); !ok || age > 60*time.Second {
			t.Errorf("%s: the true claim is %v old (held: %v); it was last heard 36 s old", n.Cfg.NodeName, age.Round(time.Second), ok)
		}
	}
	// Six minutes later the wrong claim is gone and the true one is not.
	for _, n := range []*testNode{a1, b} {
		n.Node.known.mu.Lock()
		e := n.Node.known.groups[gid][h.ID.ID]
		for i := range e.seen {
			e.seen[i] = e.seen[i].Add(-6 * time.Minute)
		}
		e.at = e.at.Add(-6 * time.Minute)
		n.Node.known.mu.Unlock()
		var ids []string
		for _, x := range n.Node.heard(n.Groups.All()) {
			if x.peer == h.ID.ID {
				for _, m := range x.models {
					ids = append(ids, m.ModelId)
				}
			}
		}
		if !slices.Contains(ids, model) || slices.Contains(ids, wrong) {
			t.Errorf("%s: after the wrong claim's time: wrong claim held: %v, true claim held: %v", n.Cfg.NodeName, slices.Contains(ids, wrong), slices.Contains(ids, model))
		}
	}
	// A wrong claim that is made again is held again, until the member is
	// asked itself: its own word replaces everything.
	a1.Node.learn(g, liar, said(30, wrong))
	if _, ok := ageOf(a1, wrong); !ok {
		t.Fatal("the wrong claim was not taken: the test does not reach the code")
	}
	a1.Node.learn(g, h.ID.ID, &pb.CapsResponse{FreeSlots: 1, Models: []*pb.ModelInfo{{ModelId: model, Names: []string{"tiny"}, Serving: true}}})
	if _, ok := ageOf(a1, wrong); ok {
		t.Error("the member's own word did not remove a wrong claim about it")
	}
	if _, ok := ageOf(a1, model); !ok {
		t.Error("the member's own word is not held")
	}
}

// The members that are dialled because they are heard to serve a model
// are taken in turn from the links that brought the claims (second
// security review, R2-MSG-3): a link that names many members, all "with
// free slots", moves only those, and a member that said itself that it
// serves the model comes before all of them.
func TestDialOrderTakesLinksInTurn(t *testing.T) {
	l1, l2 := peer.ID("link-1"), peer.ID("link-2")
	m := fixMsgModel(0, true, "tiny")
	f := &find{names: []string{"tiny"}, serving: true, enough: 2}
	one := func(id string, free uint32, by peer.ID) heardOf {
		return heardOf{peer: peer.ID(id), models: []*pb.ModelInfo{m}, free: free, by: []peer.ID{by}}
	}
	// One link named the member that serves; the newest word about its
	// free slots is the other link's: none.
	cands := []heardOf{one("o1", 8, l2), one("o2", 8, l2), one("o3", 8, l2), one("o4", 8, l2), one("srv", 0, l1),
		{peer: "own", models: []*pb.ModelInfo{m}, free: 0, direct: true}, {peer: "own-free", models: []*pb.ModelInfo{m}, free: 1, direct: true}}
	got := dialOrder(cands, f)
	var ids []string
	for _, h := range got {
		ids = append(ids, string(h.peer))
	}
	if len(ids) != len(cands) {
		t.Fatalf("%d members in the order, %d were heard of: %v", len(ids), len(cands), ids)
	}
	if ids[0] != "own-free" || ids[1] != "own" {
		t.Errorf("members that said so themselves are not first, the one with a free slot before the other: %v", ids)
	}
	if at := slices.Index(ids, "srv"); at > 3 {
		t.Errorf("the member one link named comes after %d others that another link named: %v", at-2, ids)
	}
	// A claim about something else does not count for the link that
	// brought it.
	other := heardOf{peer: "x", models: []*pb.ModelInfo{fixMsgModel(5, true, "big"), m}, by: []peer.ID{l1, l2}}
	if got := dialOrder([]heardOf{other, one("srv", 0, l1)}, f); len(got) != 2 || got[0].peer != "x" || got[1].peer != "srv" {
		t.Errorf("a member is counted for a link that said something else about it: %v", got)
	}
}

// An age is passed on in whole seconds, rounded up: a claim never leaves
// a node younger than it is (second security review, R2-MSG-4).
func TestAgeIsRoundedUpWhenPassedOn(t *testing.T) {
	now := time.Now()
	for _, c := range []struct {
		old  time.Duration
		want uint32
	}{{0, 0}, {time.Millisecond, 1}, {999 * time.Millisecond, 1}, {time.Second, 1}, {1200 * time.Millisecond, 2}, {-time.Second, 0}} {
		e := &knownPeer{models: []*pb.ModelInfo{fixMsgModel(0, true, "tiny")}, at: now.Add(-c.old), hops: 1, sid: "member"}
		if got := e.byAge(now)[0].AgeSeconds; got != c.want {
			t.Errorf("a claim %v old is passed on as %d s old, want %d", c.old, got, c.want)
		}
		e.spread("link")
		if got := e.byAge(now)[0].AgeSeconds; got != c.want {
			t.Errorf("a claim %v old with its own time is passed on as %d s old, want %d", c.old, got, c.want)
		}
	}
}

// What is passed on about one member never has more than knownModels
// models in one entry, and what one answer may hold of it is counted in
// entries, as the node that asked counts them (second security review,
// R2-P2P-3).
func TestPassedOnIsCountedInEntries(t *testing.T) {
	now := time.Now()
	l1, l2 := peer.ID("link-1"), peer.ID("link-2")
	// The most there can be about a member: knownClaims claims of
	// knownNames names, half of them of another moment.
	e := &knownPeer{at: now.Add(-time.Minute), hops: 2, sid: "member"}
	for i := 0; i < knownModels; i++ {
		e.models = append(e.models, fixMsgModel(i, true, "a", "b"))
	}
	e.spread(l1)
	for i := 0; i < knownModels; i++ {
		e.add(l2, []*pb.ModelInfo{fixMsgModel(100+i, true, "a", "b")}, now)
	}
	if len(e.models) != knownClaims {
		t.Fatalf("%d claims, want %d", len(e.models), knownClaims)
	}
	parts := e.byAge(now)
	if len(parts) != 2 || len(parts[0].Models) != knownModels || len(parts[1].Models) != knownModels {
		t.Fatalf("%d entries for a member with %d claims of two moments", len(parts), knownClaims)
	}
	if got, want := knownCount(parts), 2*(1+knownModels*(1+knownNames)); got != want {
		t.Fatalf("counted %d entries, want %d", got, want)
	}
	// All of one moment: still two entries.
	for i := range e.seen {
		e.seen[i] = now
	}
	if parts = e.byAge(now); len(parts) != 2 || len(parts[0].Models) != knownModels || len(parts[1].Models) != knownModels {
		t.Fatalf("%d entries for a member with %d claims of one moment", len(parts), knownClaims)
	}
	// knownSend members like this one are twice what an answer may hold;
	// the bound is the count, not the number of members.
	if most := knownEntries / knownCount(parts); most >= knownSend || most < knownSend/2 {
		t.Fatalf("an answer has room for %d members with %d claims each", most, knownClaims)
	}
}
