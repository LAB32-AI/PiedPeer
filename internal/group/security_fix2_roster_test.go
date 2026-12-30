package group

// Repairs after the second security review, area GROUP (rosters).

import (
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fix2RosterSplit returns the bytes of a message in which every field
// that a count before decoding has to get right is given the awkward way:
// a list of strings, bytes or messages has per entries; a field that
// holds one message is given parts times, each time filled like this (a
// decoder merges them into one message and joins their lists); a field
// that holds one string or one bytes value is given twice with different
// content (a decoder takes the last).
func fix2RosterSplit(t testing.TB, md protoreflect.MessageDescriptor, per, parts, depth int) []byte {
	var raw []byte
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		num := f.Number()
		text := f.Kind() == protoreflect.StringKind || f.Kind() == protoreflect.BytesKind
		msg := f.Kind() == protoreflect.MessageKind
		var in []byte
		if msg && depth > 0 {
			in = fix2RosterSplit(t, f.Message(), per, min(parts, 3), depth-1) // deeper down, a few parts
		}
		switch {
		case f.IsMap() || f.IsList() && !text && !msg:
			t.Fatalf("field %s: a map or a list of numbers; this test does not build one yet", f.FullName())
		case f.IsList():
			for n := 0; n < per; n++ {
				raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), in)
			}
		case msg:
			for n := 0; n < parts; n++ {
				raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), in)
			}
		case text:
			raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), []byte("first"))
			raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), []byte("last"))
		}
	}
	return raw
}

// R2-GROUP-1 and its class of mistake: a check that walks the bytes of a
// message before they are decoded must see what the decoder will make of
// them. Every such check of this package is given its message with each
// list filled and each field of one message split into parts: what the
// check counted is never less than what decoding produces, a message
// above a limit is refused, and a value read from the bytes is the one
// the decoder takes.
func TestSecurityFix2_Roster_ChecksAgreeWithDecoding(t *testing.T) {
	for _, c := range []struct{ per, parts int }{
		{1, 1}, {3, 1}, {3, 7}, {10, 50}, {1, MaxMembers}, {1, MaxMembers + 1}, {MaxMembers, 1},
		{MaxMembers/2 + 1, 2}, {MaxMembers, 16}, {100, 1}, {MaxRelayAddrs, 1}, {MaxRelayAddrs + 1, 1},
	} {
		// CheckSync: a RosterSync and the delta in it.
		raw := fix2RosterSplit(t, (&pb.RosterSync{}).ProtoReflect().Descriptor(), c.per, c.parts, 4)
		added, removed, err := countSync(raw)
		var sync pb.RosterSync
		if e := proto.Unmarshal(raw, &sync); e != nil {
			t.Fatalf("RosterSync %v: %v", c, e)
		}
		gotA, gotR := len(sync.GetDelta().GetAdded()), len(sync.GetDelta().GetRemoved())
		if gotA != c.per*c.parts || gotR != c.per*c.parts {
			t.Fatalf("RosterSync %v: decoded into %d and %d entries; the test does not build what it says", c, gotA, gotR)
		}
		if err == nil && (added < gotA || removed < gotR) {
			t.Errorf("RosterSync %v: CheckSync counted %d added and %d removed, decoding gives %d and %d", c, added, removed, gotA, gotR)
		}
		if over := gotA > MaxMembers || gotR > MaxMembers; over != (err != nil) {
			t.Errorf("RosterSync %v: %d added and %d removed when decoded; CheckSync says %v", c, gotA, gotR, err)
		}

		// scanRoster: a Roster, its members and their addresses, its relays.
		// (At most 128 members here: each has as many addresses.)
		per := min(c.per, 128)
		raw = fix2RosterSplit(t, (&pb.Roster{}).ProtoReflect().Descriptor(), per, c.parts, 4)
		groupID, members, err := scanRoster(raw)
		var r pb.Roster
		if e := proto.Unmarshal(raw, &r); e != nil {
			t.Fatalf("Roster %v: %v", c, e)
		}
		addrs := 0
		for _, m := range r.Members {
			addrs += len(m.Addrs)
		}
		if len(r.Members) != per || addrs != per*per {
			t.Fatalf("Roster %v: decoded into %d members with %d addresses", c, len(r.Members), addrs)
		}
		if err == nil && (members < len(r.Members) || groupID != r.GroupId) {
			t.Errorf("Roster %v: scanRoster saw %d members of %q, decoding gives %d of %q", c, members, groupID, len(r.Members), r.GroupId)
		}
		if over := addrs > maxRosterAddrs || len(r.Relays) > MaxRelayAddrs; over != (err != nil) {
			t.Errorf("Roster %v: %d addresses and %d relays when decoded; scanRoster says %v", c, addrs, len(r.Relays), err)
		}

		// scanList (verifyMemberList): a MemberList.
		raw = fix2RosterSplit(t, (&pb.MemberList{}).ProtoReflect().Descriptor(), c.per, c.parts, 4)
		groupID, names, err := scanList(raw)
		var ml pb.MemberList
		if e := proto.Unmarshal(raw, &ml); e != nil {
			t.Fatalf("MemberList %v: %v", c, e)
		}
		if err != nil || names != len(ml.MemberIds) || len(ml.MemberIds) != c.per || groupID != ml.GroupId {
			t.Errorf("MemberList %v: scanList saw %d names of %q (%v), decoding gives %d of %q", c, names, groupID, err, len(ml.MemberIds), ml.GroupId)
		}

		// memberID: one Member, as a delta brings it.
		raw = fix2RosterSplit(t, (&pb.Member{}).ProtoReflect().Descriptor(), c.per, c.parts, 4)
		id, err := memberID(raw)
		var m pb.Member
		if e := proto.Unmarshal(raw, &m); e != nil {
			t.Fatalf("Member %v: %v", c, e)
		}
		if err != nil || id != m.PeerId || id != "last" {
			t.Errorf("Member %v: memberID read %q (%v), decoding gives %q", c, id, err, m.PeerId)
		}
		// Member.place (S9, step 16) is a single bytes value: nothing to
		// count. No check reads it from the bytes: verifyRoster and
		// setRing take it from the decoded entry, after the signature. So
		// the decoder's choice, the last one, is the only one there is.
		if string(m.Place) != "last" {
			t.Errorf("Member %v: decoding gives the place value %q, want the last one given", c, m.Place)
		}
	}
	// These checks know the fields by number. A new field that is a list
	// or holds a message changes what they have to count: this fails then,
	// so that the check is looked at again.
	for name, want := range map[string]int{"RosterSync": 2, "RosterDelta": 2, "SignedRoster": 1, "SignedMemberList": 0, "Roster": 2, "Member": 1, "MemberList": 1} {
		md := (&pb.RosterSync{}).ProtoReflect().Descriptor().ParentFile().Messages().ByName(protoreflect.Name(name))
		got := 0
		for i := 0; i < md.Fields().Len(); i++ {
			if f := md.Fields().Get(i); f.IsList() || f.IsMap() || f.Kind() == protoreflect.MessageKind {
				got++
			}
		}
		if got != want {
			t.Errorf("message %s has %d fields that are lists or messages, this test knows %d: read CheckSync, scanRoster, scanList and memberID again", name, got, want)
		}
	}
	// A member's entry is also what its place is made from (links.go,
	// placeOf) and what a delta carries as bytes. Any new field of it is
	// looked at: this test knows peer_id, name, addrs, since and place.
	if n := (&pb.Member{}).ProtoReflect().Descriptor().Fields().Len(); n != 5 {
		t.Errorf("message Member has %d fields, this test knows 5: read memberID, scanRoster, verifyRoster and placeOf again", n)
	}
}

// If CheckSync accepts the bytes of a RosterSync, the delta decoded from
// them has at most the entries FromDelta allows.
func FuzzFix2RosterCheckSyncAgreesWithDecode(f *testing.F) {
	ownerSet, _ := newGroup(f)
	owner, _ := ownerSet.Create("g", "owner", nil)
	for i := 0; i < 3; i++ {
		_, id := newGroup(f)
		tok, _, _ := owner.CreateInvite(time.Hour, 1, nil)
		si, _, _ := ParseInvite(tok)
		if _, err := ownerSet.AcceptJoin(id.ID, &pb.JoinRequest{Invite: si, Name: "m"}, []string{"/ip4/127.0.0.1/tcp/1"}); err != nil {
			f.Fatal(err)
		}
	}
	if d := owner.DeltaFrom(owner.Version() - 1); d != nil {
		good, _ := proto.Marshal(&pb.RosterSync{GroupId: owner.ID(), Delta: d})
		f.Add(good)
	}
	whole, _ := proto.Marshal(&pb.RosterSync{Roster: owner.Signed()})
	f.Add(whole)
	f.Add([]byte{})
	md := (&pb.RosterSync{}).ProtoReflect().Descriptor()
	f.Add(fix2RosterSplit(f, md, 3, 7, 4))
	f.Add(fix2RosterSplit(f, md, MaxMembers/2, 2, 4))   // as many as allowed, in two parts
	f.Add(fix2RosterSplit(f, md, MaxMembers/2+1, 2, 4)) // two too many
	f.Fuzz(func(t *testing.T, raw []byte) {
		added, removed, err := countSync(raw)
		if (CheckSync(raw) == nil) != (err == nil) {
			t.Fatal("CheckSync and countSync disagree")
		}
		if err != nil {
			return
		}
		var in pb.RosterSync
		if proto.Unmarshal(raw, &in) != nil {
			return
		}
		a, r := len(in.GetDelta().GetAdded()), len(in.GetDelta().GetRemoved())
		if a > MaxMembers || r > MaxMembers || a > added || r > removed {
			t.Fatalf("CheckSync accepted %d bytes (counted %d added, %d removed); decoded, the delta has %d added and %d removed entries (at most %d)",
				len(raw), added, removed, a, r, MaxMembers)
		}
	})
}

// fix2RosterAdd makes a new identity a member of the owner's group and
// returns its set, its ID and the roster the owner answered with.
func fix2RosterAdd(t *testing.T, ownerSet *Set, owner *Group, name string) (*Set, peer.ID, *pb.SignedRoster) {
	t.Helper()
	set, id := newGroup(t)
	tok, _, err := owner.CreateInvite(time.Hour, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	si, _, _ := ParseInvite(tok)
	sr, err := ownerSet.AcceptJoin(id.ID, &pb.JoinRequest{Invite: si, Name: name}, []string{"/ip4/127.0.0.1/tcp/1"})
	if err != nil {
		t.Fatal(err)
	}
	return set, id.ID, proto.Clone(sr).(*pb.SignedRoster)
}

// R2-GROUP-5, what a removed member is sent. It is the roster in which
// it was removed, never a later one: a later one names the members that
// joined after the removal. A node that saw the removal and later
// members in one step has no roster for the removed peer at all.
func TestSecurityFix2_Roster_ARemovedMemberIsNotSentALaterRoster(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, gone, _ := fix2RosterAdd(t, ownerSet, owner, "gone")
	followed, _, sr := fix2RosterAdd(t, ownerSet, owner, "followed")
	if _, err := followed.Apply(sr, owner.ID()); err != nil {
		t.Fatal(err)
	}
	behind, _, sr := fix2RosterAdd(t, ownerSet, owner, "behind")
	if _, err := behind.Apply(sr, owner.ID()); err != nil {
		t.Fatal(err)
	}
	if _, err := followed.Apply(proto.Clone(owner.Signed()).(*pb.SignedRoster), ""); err != nil {
		t.Fatal(err)
	}
	// The removal, seen by "followed" at once; then two members join.
	if _, err := owner.Remove(gone); err != nil {
		t.Fatal(err)
	}
	removedAt := owner.Version()
	if res, err := followed.Apply(proto.Clone(owner.Signed()).(*pb.SignedRoster), ""); err != nil || res != Updated {
		t.Fatalf("%v %v", res, err)
	}
	_, late1, _ := fix2RosterAdd(t, ownerSet, owner, "late-one")
	_, late2, _ := fix2RosterAdd(t, ownerSet, owner, "late-two")
	for _, set := range []*Set{followed, behind} { // "behind" sees all of it in one step
		if res, err := set.Apply(proto.Clone(owner.Signed()).(*pb.SignedRoster), ""); err != nil || res != Updated {
			t.Fatalf("%v %v", res, err)
		}
	}
	for name, g := range map[string]*Group{"the owner": owner, "a member that followed": followed.First()} {
		if !g.Departed(gone) {
			t.Fatalf("%s: the removed member is not waiting to be told", name)
		}
		sr, was := g.TakeDeparted(gone)
		if !was || sr == nil {
			t.Fatalf("%s: no roster for the removed member (was=%v)", name, was)
		}
		var r pb.Roster
		if err := proto.Unmarshal(sr.Roster, &r); err != nil {
			t.Fatal(err)
		}
		if r.Version != removedAt {
			t.Errorf("%s: the removed member is sent version %d, it was removed in %d (held now: %d)", name, r.Version, removedAt, g.Version())
		}
		for _, m := range r.Members {
			if m.PeerId == late1.String() || m.PeerId == late2.String() || m.PeerId == gone.String() {
				t.Errorf("%s: the roster for the removed member names %s (%s)", name, m.Name, m.PeerId)
			}
		}
		if sr, was := g.TakeDeparted(gone); was || sr != nil {
			t.Errorf("%s: told twice", name)
		}
	}
	// One step from before the removal to after the later joins: the
	// peer is taken off the list, and there is no roster for it.
	g := behind.First()
	if !g.Departed(gone) {
		t.Fatal("a member that was behind: the removed member is not waiting to be told")
	}
	if sr, was := g.TakeDeparted(gone); !was || sr != nil {
		t.Fatalf("a member that was behind has a roster for the removed member (was=%v, roster=%v): it can only be the one that names the later members", was, sr != nil)
	}
	if g.Departed(gone) {
		t.Fatal("still waiting to be told")
	}
}
