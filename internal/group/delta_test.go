package group

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// A member that is a few versions behind is brought up to date by a delta:
// the roster it puts together is, byte for byte, the owner's, with the
// owner's signature and list for relays.
func TestRosterDelta(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, _ := ownerSet.Create("g", "owner", nil)
	gid := owner.ID()
	type node struct {
		set *Set
		id  peer.ID
	}
	var nodes []node
	joinOne := func() *pb.SignedRoster {
		set, id := newGroup(t)
		// An invite each: removing a member ends the invite it came with.
		tok, _, _ := owner.CreateInvite(time.Hour, 1, nil)
		si, _, _ := ParseInvite(tok)
		sr, err := ownerSet.AcceptJoin(id.ID, &pb.JoinRequest{Invite: si, Name: "m"}, []string{"/ip4/127.0.0.1/tcp/1"})
		if err != nil {
			t.Fatal(err)
		}
		if res, err := set.Apply(sr, gid); res != Updated || err != nil {
			t.Fatalf("join: %v %v", res, err)
		}
		nodes = append(nodes, node{set, id.ID})
		return sr
	}
	for i := 0; i < 5; i++ {
		joinOne()
	}
	behind := nodes[4].set.Get(gid) // holds the roster of its own join
	from := behind.Version()
	// Since then: three join, one that the member knows is removed, and
	// one that joined after it is removed again.
	joinOne()
	joinOne()
	if _, err := owner.Remove(nodes[1].id); err != nil {
		t.Fatal(err)
	}
	joinOne()
	if _, err := owner.Remove(nodes[6].id); err != nil {
		t.Fatal(err)
	}
	d := owner.DeltaFrom(from)
	if d == nil {
		t.Fatal("the owner made no delta")
	}
	if len(d.Added) != 2 || len(d.Removed) != 2 {
		t.Fatalf("delta adds %d and removes %d members, want 2 and 2", len(d.Added), len(d.Removed))
	}
	full := owner.Signed()
	if whole, part := proto.Size(full), proto.Size(d); part >= whole {
		t.Fatalf("the delta has %d bytes, the roster %d", part, whole)
	}
	sr, err := behind.FromDelta(d)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(sr.Roster, full.Roster) || !bytes.Equal(sr.MemberList.GetList(), full.MemberList.GetList()) {
		t.Fatal("the roster made from the delta is not the owner's")
	}
	if res, err := nodes[4].set.Apply(sr, ""); res != Updated || err != nil {
		t.Fatalf("apply of the roster made from the delta: %v %v", res, err)
	}
	if behind.Version() != owner.Version() || behind.Size() != owner.Size() || behind.MemberListForRelays() == nil {
		t.Fatalf("after the delta: version %d of %d, %d of %d members", behind.Version(), owner.Version(), behind.Size(), owner.Size())
	}
	// The member passes it on the same way. To one that is further behind
	// than it ever was itself it can say what was added (the roster says
	// when), but not what was removed in that time: no delta.
	if behind.DeltaFrom(from-1) != nil {
		t.Fatal("a delta across a removal this node did not see")
	}
	if d2 := behind.DeltaFrom(from); d2 == nil {
		t.Fatal("the member made no delta from the version it held")
	} else if sr2, err := nodes[3].set.Get(gid).FromDelta(d2); err == nil {
		// nodes[3] holds an older version than "from": the delta is not for it.
		t.Fatalf("a delta for another version was taken: %d bytes", len(sr2.Roster))
	}

	// A delta that was changed gives a roster the signature does not fit.
	late := nodes[5].set.Get(gid)
	for name, change := range map[string]func(*pb.RosterDelta){
		"a member added":   func(d *pb.RosterDelta) { d.Added = append(d.Added, d.Added[0][:len(d.Added[0])-1]) },
		"a removal hidden": func(d *pb.RosterDelta) { d.Removed = nil },
		"another head":     func(d *pb.RosterDelta) { d.Head = append([]byte(nil), d.Head...); d.Head[len(d.Head)-1] ^= 1 },
		"a member made up": func(d *pb.RosterDelta) {
			raw, _ := proto.Marshal(&pb.Member{PeerId: nodes[1].id.String(), Name: "back"})
			d.Added = append(d.Added, raw)
		},
	} {
		d := owner.DeltaFrom(late.Version())
		if d == nil {
			t.Fatal("no delta")
		}
		change(d)
		sr, err := late.FromDelta(d)
		if err != nil {
			continue
		}
		if res, err := nodes[5].set.Apply(sr, ""); err == nil || res != Ignored {
			t.Fatalf("%s: the changed delta was taken (%v)", name, res)
		}
	}
	// Unchanged, the same delta is taken.
	sr, err = late.FromDelta(owner.DeltaFrom(late.Version()))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := nodes[5].set.Apply(sr, ""); res != Updated || err != nil {
		t.Fatalf("apply: %v %v", res, err)
	}

	// The owner signs a fresh list for relays: a delta of the same version
	// carries it.
	time.Sleep(1100 * time.Millisecond) // expiry times count in seconds
	if !owner.SignMemberList(MemberListValid + time.Hour) {
		t.Fatal("no new list")
	}
	sr, err = late.FromDelta(owner.DeltaFrom(late.Version()))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := nodes[5].set.Apply(sr, ""); res != Refreshed || err != nil {
		t.Fatalf("apply of a fresh list: %v %v", res, err)
	}
}

// A member that has just joined never saw an older roster. It can still
// tell a member that joined before it what was added since: the roster
// says at which version each member came.
func TestRosterDeltaFromANewMember(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, _ := ownerSet.Create("g", "owner", nil)
	gid := owner.ID()
	tok, _, _ := owner.CreateInvite(time.Hour, 100, nil)
	si, _, _ := ParseInvite(tok)
	var sets []*Set
	for i := 0; i < 14; i++ {
		set, id := newGroup(t)
		sr, err := ownerSet.AcceptJoin(id.ID, &pb.JoinRequest{Invite: si, Name: "m"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := set.Apply(sr, gid); res != Updated || err != nil {
			t.Fatalf("join: %v %v", res, err)
		}
		sets = append(sets, set)
	}
	early, last := sets[9].Get(gid), sets[13].Get(gid)
	d := last.DeltaFrom(early.Version())
	if d == nil {
		t.Fatal("the newest member made no delta for an earlier one")
	}
	if len(d.Added) != 4 || len(d.Removed) != 0 {
		t.Fatalf("delta adds %d and removes %d members, want 4 and 0", len(d.Added), len(d.Removed))
	}
	sr, err := early.FromDelta(d)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := sets[9].Apply(sr, ""); res != Updated || err != nil {
		t.Fatalf("apply: %v %v", res, err)
	}
	if early.Version() != owner.Version() || early.Size() != 15 {
		t.Fatalf("version %d of %d, %d members", early.Version(), owner.Version(), early.Size())
	}
}

func BenchmarkRosterDelta(b *testing.B) {
	for _, n := range []int{200, 1000} {
		_, g, req := benchGroup(b, n, nil)
		from := g.Version()
		if _, err := g.AcceptJoin(benchPeer(b), req, nil); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if g.DeltaFrom(from) == nil {
					b.Fatal("no delta")
				}
			}
			b.ReportMetric(float64(proto.Size(g.DeltaFrom(from))), "delta-bytes")
			b.ReportMetric(float64(proto.Size(g.Signed())), "roster-bytes")
		})
	}
}

// A delta is what a member sends: any bytes. Whatever they are, putting
// the roster together must not panic, and a roster that then passes the
// check is one the owner signed for this group.
func FuzzRosterDelta(f *testing.F) {
	ownerSet, _ := newGroup(f)
	owner, _ := ownerSet.Create("g", "owner", nil)
	gid := owner.ID()
	var behind *Group
	for i := 0; i < 6; i++ {
		set, id := newGroup(f)
		tok, _, _ := owner.CreateInvite(time.Hour, 1, nil)
		si, _, _ := ParseInvite(tok)
		sr, err := ownerSet.AcceptJoin(id.ID, &pb.JoinRequest{Invite: si, Name: "m"}, []string{"/ip4/127.0.0.1/tcp/1"})
		if err != nil {
			f.Fatal(err)
		}
		if i == 2 {
			if _, err := set.Apply(sr, gid); err != nil {
				f.Fatal(err)
			}
			behind = set.Get(gid)
		}
	}
	d := owner.DeltaFrom(behind.Version())
	if d == nil {
		f.Fatal("no delta")
	}
	good, _ := proto.Marshal(d)
	f.Add(good)
	f.Add([]byte{})
	f.Add(good[:len(good)/2])
	f.Fuzz(func(t *testing.T, raw []byte) {
		var d pb.RosterDelta
		if proto.Unmarshal(raw, &d) != nil {
			return
		}
		sr, err := behind.FromDelta(&d)
		if err != nil {
			return
		}
		if r, err := VerifyRoster(sr); err == nil && r.GroupId != gid {
			t.Fatalf("a delta gave a valid roster of another group: %s", r.GroupId)
		}
	})
}
