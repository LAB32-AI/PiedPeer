package group

// Finding S9, second part (docs/SECURITY-REVIEW.md, step 16): a member's
// place among the others comes from a value the owner chose.

import (
	"bytes"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/identity"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// The owner writes 8 random bytes into its own entry and into the entry of
// every member it adds, never the same twice, and never changes them; the
// place on the ring is the hash with that value, not the one anybody can
// work out from the two IDs.
func TestSecurityFix3_Place_OwnerChoosesEveryNewMembersPlace(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, _ := owner.CreateInvite(time.Hour, 100, nil)
	si, _, _ := ParseInvite(tok)
	var first peer.ID
	for i := 0; i < 40; i++ {
		id := reviewGroupPeer(t)
		if i == 0 {
			first = id
		}
		if _, err := ownerSet.AcceptJoin(id, &pb.JoinRequest{Invite: si, Name: "m"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	values := map[string]string{} // peer ID -> value
	seen := map[string]bool{}
	for _, m := range owner.Roster().Members {
		if len(m.Place) != PlaceLen {
			t.Fatalf("member %s has a place value of %d bytes, want %d", m.PeerId, len(m.Place), PlaceLen)
		}
		if seen[string(m.Place)] {
			t.Fatal("two members were given the same place value")
		}
		seen[string(m.Place)] = true
		values[m.PeerId] = string(m.Place)
		id, _ := decodeID(m.PeerId)
		owner.mu.RLock()
		got := owner.place[owner.at[id]]
		owner.mu.RUnlock()
		if got != placeOf(owner.ID(), id, m.Place) {
			t.Fatalf("member %s is not at the place its value gives", m.PeerId)
		}
		if got == reviewGroupPlace(owner.ID(), id) {
			t.Fatalf("member %s is at the place its IDs alone give", m.PeerId)
		}
	}
	// A join by a member that is in already, a removal and a change of
	// relays leave every other entry as it was.
	if _, err := ownerSet.AcceptJoin(first, &pb.JoinRequest{Invite: si, Name: "again"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Remove(first); err != nil {
		t.Fatal(err)
	}
	if err := owner.SetRelays(nil); err != nil {
		t.Fatal(err)
	}
	for _, m := range owner.Roster().Members {
		if string(m.Place) != values[m.PeerId] {
			t.Fatalf("the place value of member %s changed", m.PeerId)
		}
	}
}

// A roster signed before owners wrote the value has none: its members stay
// where they were, so the members of such a group go on agreeing on their
// links, also after a member with a value joins.
func TestSecurityFix3_Place_EntriesWithoutAValueKeepTheirPlace(t *testing.T) {
	g, ids := ringOf(t, 200)
	before := map[peer.ID][]peer.ID{}
	for _, id := range ids {
		g.mu.RLock()
		got := g.place[g.at[id]]
		g.mu.RUnlock()
		if got != reviewGroupPlace(g.id, id) {
			t.Fatal("a member without a place value is not at the place its IDs give")
		}
		before[id] = g.Links(id, 0)
	}
	// One joins with a value. Exactly as when any member joins, only the
	// links around its place change: most members keep theirs.
	r := proto.Clone(g.roster).(*pb.Roster)
	r.Version++
	joiner := reviewGroupPeer(t)
	value, err := newPlace()
	if err != nil {
		t.Fatal(err)
	}
	r.Members = append(r.Members, &pb.Member{PeerId: joiner.String(), Place: value, Since: r.Version})
	g.set(r, nil)
	same := 0
	for _, id := range ids {
		g.mu.RLock()
		got := g.place[g.at[id]]
		g.mu.RUnlock()
		if got != reviewGroupPlace(g.id, id) {
			t.Fatal("a member without a place value moved when another joined")
		}
		now := map[peer.ID]bool{}
		for _, l := range g.Links(id, 0) {
			if l != joiner {
				now[l] = true
			}
		}
		kept := 0
		for _, l := range before[id] {
			if now[l] {
				kept++
			}
		}
		if kept == len(before[id]) && len(now) == kept {
			same++
		}
	}
	if same < len(ids)*3/4 {
		t.Fatalf("after one join only %d of %d members have the links they had", same, len(ids))
	}
}

// The value is the owner's word like the rest of the roster, but a node
// still takes only what it understands: none, or 8 bytes.
func TestSecurityFix3_Place_ValueOfAnotherLengthIsRefused(t *testing.T) {
	_, owner := newGroup(t)
	gid, err := NewID(owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	for n, want := range map[int]bool{0: true, 1: false, 7: false, 8: true, 9: false, 64: false} {
		raw, _ := proto.Marshal(&pb.Roster{GroupId: gid, Version: 1,
			Members: []*pb.Member{{PeerId: owner.ID.String(), Place: make([]byte, n)}}})
		sig, _ := owner.Sign(rosterDomain, raw)
		_, err := VerifyRoster(&pb.SignedRoster{Roster: raw, Signature: sig})
		if (err == nil) != want {
			t.Errorf("a roster whose member has a place value of %d bytes: %v", n, err)
		}
	}
}

// A member that learns of a join from a delta puts together the owner's
// bytes, the value included, and so has the same links as the owner.
func TestSecurityFix3_Place_DeltaCarriesTheValue(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, _ := ownerSet.Create("g", "owner", nil)
	gid := owner.ID()
	tok, _, _ := owner.CreateInvite(time.Hour, 100, nil)
	si, _, _ := ParseInvite(tok)
	memberSet, member := newGroup(t)
	sr, err := ownerSet.AcceptJoin(member.ID, &pb.JoinRequest{Invite: si, Name: "m"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := memberSet.Apply(sr, gid); res != Updated || err != nil {
		t.Fatalf("join: %v %v", res, err)
	}
	m := memberSet.Get(gid)
	for i := 0; i < ConnectAll+20; i++ {
		from := owner.Version()
		if _, err := ownerSet.AcceptJoin(reviewGroupPeer(t), &pb.JoinRequest{Invite: si, Name: "m"}, nil); err != nil {
			t.Fatal(err)
		}
		d := owner.DeltaFrom(from)
		if d == nil || len(d.Added) != 1 {
			t.Fatalf("no delta of one entry for join %d", i)
		}
		var added pb.Member
		if err := proto.Unmarshal(d.Added[0], &added); err != nil || len(added.Place) != PlaceLen {
			t.Fatalf("the entry in the delta has a place value of %d bytes (%v)", len(added.Place), err)
		}
		made, err := m.FromDelta(d)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(made.Roster, owner.Signed().Roster) {
			t.Fatal("the roster made from the delta is not the owner's")
		}
		if res, err := memberSet.Apply(made, gid); res != Updated || err != nil {
			t.Fatalf("delta %d: %v %v", i, res, err)
		}
	}
	for _, id := range owner.Members() {
		a, b := owner.Links(id, 0), m.Links(id, 0)
		if len(a) != len(b) {
			t.Fatalf("owner and member count %d and %d links of %s", len(a), len(b), id)
		}
		for _, l := range a {
			if !m.Linked(id, l, 0) {
				t.Fatalf("owner and member disagree on the links of %s", id)
			}
		}
	}
}

// What is left to the holder of one invite once places cannot be chosen:
// it can only join, see where the owner put it, and join again. With the
// 13 joins that were enough to take every link of a chosen member in a
// group of 100 (S9), and with 50, it takes them in none of the trials
// here. It still does when its members are most of the group: that is
// logged, not asserted, and is what an invite with many uses in one hand
// means. (Places are drawn as the owner draws them; the roster is not
// signed, to try many groups.)
func TestSecurityFix3_Place_JoiningOftenDoesNotSurroundAChosenMember(t *testing.T) {
	const honest, trials = 100, 40
	steps := []int{13, 50, 100, 300, 1000}
	if testing.Short() {
		steps = steps[:3]
	}
	surrounded := make([]int, len(steps))
	for trial := 0; trial < trials; trial++ {
		r := &pb.Roster{GroupId: "place-test", Version: 1}
		add := func() peer.ID {
			id := reviewGroupPeer(t)
			value, err := newPlace()
			if err != nil {
				t.Fatal(err)
			}
			r.Members = append(r.Members, &pb.Member{PeerId: id.String(), Place: value})
			return id
		}
		victim := add()
		for i := 1; i < honest; i++ {
			add()
		}
		g := &Group{id: r.GroupId, self: &identity.Identity{ID: victim}}
		mine := map[peer.ID]bool{}
		for s, n := range steps {
			for len(mine) < n {
				mine[add()] = true
			}
			r.Version++
			g.set(proto.Clone(r).(*pb.Roster), nil)
			all := true
			for _, l := range g.Links(victim, 0) {
				all = all && mine[l]
			}
			if all {
				surrounded[s]++
			}
		}
	}
	for s, n := range steps {
		t.Logf("%d honest members, one invite's holder joined %d times: every link of the chosen member is the holder's in %d of %d trials", honest, n, surrounded[s], trials)
		if n <= 50 && surrounded[s] > 0 {
			t.Errorf("with %d joins the holder of one invite took every link of a chosen member in %d of %d trials", n, surrounded[s], trials)
		}
	}
}
