package group

import (
	"crypto/rand"
	"slices"
	"testing"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/identity"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// ringOf makes a group object with n members, without a database.
func ringOf(t *testing.T, n int) (*Group, []peer.ID) {
	t.Helper()
	ids := make([]peer.ID, n)
	r := &pb.Roster{GroupId: "ring-test", Version: 1}
	for i := range ids {
		_, pub, err := crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if ids[i], err = peer.IDFromPublicKey(pub); err != nil {
			t.Fatal(err)
		}
		r.Members = append(r.Members, &pb.Member{PeerId: ids[i].String()})
	}
	g := &Group{id: r.GroupId, self: &identity.Identity{ID: ids[0]}}
	g.set(r, nil)
	return g, ids
}

func TestLinksOfASmallGroupAreEverybody(t *testing.T) {
	g, ids := ringOf(t, ConnectAll)
	for _, a := range ids {
		if got := len(g.Links(a, 0)); got != len(ids)-1 {
			t.Fatalf("a member of a group of %d has %d links", len(ids), got)
		}
	}
}

// In a large group every member has few links, both ends of a link agree
// on it, and every member is a few links away from every other.
func TestLinksOfALargeGroup(t *testing.T) {
	for _, n := range []int{33, 100, 1000, 3000} {
		g, ids := ringOf(t, n)
		most := 0
		links := map[peer.ID][]peer.ID{}
		for _, a := range ids {
			l := g.Links(a, 0)
			links[a] = l
			most = max(most, len(l))
			seen := map[peer.ID]bool{}
			for _, b := range l {
				if b == a || seen[b] {
					t.Fatalf("n=%d: a member is linked to itself or twice to one member", n)
				}
				seen[b] = true
				if !g.Linked(a, b, 0) || !g.Linked(b, a, 0) {
					t.Fatalf("n=%d: Links and Linked disagree", n)
				}
			}
		}
		for _, a := range ids[:min(n, 50)] {
			for _, b := range links[a] {
				found := false
				for _, c := range links[b] {
					found = found || c == a
				}
				if !found {
					t.Fatalf("n=%d: a link is known to one end only", n)
				}
			}
		}
		// Breadth first from one member: how far is the farthest?
		dist := map[peer.ID]int{ids[0]: 0}
		queue := []peer.ID{ids[0]}
		far := 0
		for len(queue) > 0 {
			a := queue[0]
			queue = queue[1:]
			for _, b := range links[a] {
				if _, ok := dist[b]; !ok {
					dist[b] = dist[a] + 1
					far = max(far, dist[b])
					queue = append(queue, b)
				}
			}
		}
		if len(dist) != n {
			t.Fatalf("n=%d: only %d members can be reached over links", n, len(dist))
		}
		total := 0
		for _, l := range links {
			total += len(l)
		}
		t.Logf("%d members: %d links on average, at most %d, the farthest member is %d links away", n, total/n, most, far)
		if total/n > 32 || most > 80 || far > 8 {
			t.Fatalf("n=%d: %d links, %d steps: more than this design promises", n, most, far)
		}
	}
}

func TestLinksOfAStranger(t *testing.T) {
	g, ids := ringOf(t, 40)
	other, _ := ringOf(t, 1)
	stranger := other.ring[0]
	if len(g.Links(stranger, 0)) != 0 || g.Linked(stranger, ids[1], 0) || g.Linked(ids[1], ids[1], 0) {
		t.Fatal("someone who is not a member has links, or a member is linked to itself")
	}
	if got := g.After(ids[3], 0, 10); len(got) != 10 || got[0] == ids[3] {
		t.Fatalf("After returned %d members", len(got))
	}
}

// When one member joins, the links of the others stay as they are, but for
// a few: a group that is filling up must not reconnect all the time.
func TestLinksStayWhenAMemberJoins(t *testing.T) {
	g, ids := ringOf(t, 1001)
	last := ids[len(ids)-1]
	after := map[peer.ID]map[peer.ID]bool{}
	for _, a := range ids[:200] {
		after[a] = map[peer.ID]bool{}
		for _, b := range g.Links(a, 0) {
			after[a][b] = true
		}
	}
	// The same group without its last member.
	r := &pb.Roster{GroupId: g.id, Version: 1}
	for _, id := range ids[:len(ids)-1] {
		r.Members = append(r.Members, &pb.Member{PeerId: id.String()})
	}
	g.set(r, nil)
	changed, total := 0, 0
	for _, a := range ids[:200] {
		before := g.Links(a, 0)
		total += len(before)
		for _, b := range before {
			if !after[a][b] {
				changed++
			}
		}
		for b := range after[a] {
			if b != last && !slices.Contains(before, b) {
				changed++
			}
		}
	}
	t.Logf("one member joined a group of 1,000: %d of %d links of 200 members changed", changed, total)
	if changed > total/50 {
		t.Fatalf("%d of %d links changed when one member joined", changed, total)
	}
}
