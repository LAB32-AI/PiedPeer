package group

// Tests added while finding S3 of docs/SECURITY-REVIEW.md was fixed: what
// is looked at in a roster before its signature is checked and before it
// is decoded.

import (
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/identity"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fixRosterSign signs a roster as its owner would.
func fixRosterSign(t *testing.T, id *identity.Identity, raw []byte) *pb.SignedRoster {
	t.Helper()
	sig, err := id.Sign(rosterDomain, raw)
	if err != nil {
		t.Fatal(err)
	}
	return &pb.SignedRoster{Roster: raw, Signature: sig}
}

// fixRosterAppend adds count empty entries of one field to a serialized
// message.
func fixRosterAppend(raw []byte, field protowire.Number, count int) []byte {
	for i := 0; i < count; i++ {
		raw = protowire.AppendTag(raw, field, protowire.BytesType)
		raw = protowire.AppendBytes(raw, nil)
	}
	return raw
}

// A roster with a valid signature is not enough: the key that signs is
// named by the group ID in the roster itself. A node takes a roster only
// of a group it is in, is closing, or is joining right now.
func TestSecurityReview_Group_RosterOfAGroupNotExpectedHere(t *testing.T) {
	set, _ := newGroup(t)
	if _, err := set.Create("mine", "me", nil); err != nil {
		t.Fatal(err)
	}
	otherSet, _ := newGroup(t)
	other, err := otherSet.Create("made up", "other", nil)
	if err != nil {
		t.Fatal(err)
	}
	sr := other.Signed()
	if _, err := VerifyRoster(proto.Clone(sr).(*pb.SignedRoster)); err != nil {
		t.Fatalf("the roster is not valid by itself: %v", err)
	}
	if _, err := set.VerifyRoster(proto.Clone(sr).(*pb.SignedRoster)); err == nil || !strings.Contains(err.Error(), "not expected") {
		t.Fatalf("a roster of a group this node is not in: %v", err)
	}
	if _, err := set.First().VerifyRoster(proto.Clone(sr).(*pb.SignedRoster)); err == nil || !strings.Contains(err.Error(), "not expected") {
		t.Fatalf("a roster of another group, given as this group's: %v", err)
	}
	if res, err := set.Apply(proto.Clone(sr).(*pb.SignedRoster), ""); err == nil || res != Ignored {
		t.Fatalf("Apply: %v %v", res, err)
	}
	if set.Len() != 1 {
		t.Fatalf("the node is in %d groups", set.Len())
	}
	// The group that is being joined is expected: the roster gets past
	// this check (this node is not in it; what Apply then does with it is
	// not this test's subject).
	if _, err := set.Apply(proto.Clone(sr).(*pb.SignedRoster), other.ID()); err != nil && strings.Contains(err.Error(), "not expected") {
		t.Fatalf("the roster of the group being joined: %v", err)
	}

	// Signed by its sender, 2 MiB, about a million strings if it were
	// decoded: refused with next to no memory.
	_, aid := newGroup(t)
	entry := protowire.AppendTag(nil, 1, protowire.BytesType)
	entry = protowire.AppendString(entry, aid.ID.String())
	raw := protowire.AppendTag(nil, rosterGroupField, protowire.BytesType)
	raw = protowire.AppendString(raw, aid.ID.String()+".0123456789abcdef")
	raw = protowire.AppendTag(raw, rosterMembersField, protowire.BytesType)
	raw = protowire.AppendBytes(raw, fixRosterAppend(entry, memberAddrsField, (MaxRosterBytes-1024)/2))
	big := fixRosterSign(t, aid, raw)
	got := reviewGroupAllocatedBy(func() { _, err = set.VerifyRoster(big) })
	if err == nil {
		t.Fatal("accepted")
	}
	t.Logf("a self-signed roster of %d bytes of a made-up group: %d bytes allocated, refused with: %v", len(raw), got, err)
	if got > 64<<10 {
		t.Fatalf("refusing it allocated %d bytes", got)
	}
}

// What costs more memory decoded than on the wire is counted before the
// roster is decoded, also in a roster its owner really signed: an owner is
// a member like any other to the nodes of its group.
func TestSecurityReview_Group_SignedRosterIsCountedBeforeItIsDecoded(t *testing.T) {
	set, id := newGroup(t)
	g, err := set.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	r := g.Roster()
	r.Version++
	base, err := proto.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyRoster(fixRosterSign(t, id, base)); err != nil {
		t.Fatalf("the roster the others are made from: %v", err)
	}
	entry := protowire.AppendTag(nil, 1, protowire.BytesType)
	entry = protowire.AppendString(entry, reviewGroupPeer(t).String())
	withMember := func(addrs int) []byte {
		raw := protowire.AppendTag(append([]byte(nil), base...), rosterMembersField, protowire.BytesType)
		return protowire.AppendBytes(raw, fixRosterAppend(append([]byte(nil), entry...), memberAddrsField, addrs))
	}
	for _, c := range []struct {
		name string
		raw  []byte
		want string
		ok   bool
	}{
		{"5,000 relay addresses", fixRosterAppend(append([]byte(nil), base...), rosterRelaysField, 5000), "too many relay addresses", false},
		{"17 relay addresses", fixRosterAppend(append([]byte(nil), base...), rosterRelaysField, MaxRelayAddrs+1), "too many relay addresses", false},
		{"a member entry of 1 MiB of addresses", withMember(1 << 19), "too many member addresses", false},
		{"one address too many", withMember(maxRosterAddrs + 1), "too many member addresses", false},
		{"as many addresses as allowed", withMember(maxRosterAddrs), "", true},
	} {
		sr := fixRosterSign(t, id, c.raw)
		var err error
		got := reviewGroupAllocatedBy(func() { _, err = set.VerifyRoster(sr) })
		t.Logf("%s (%d bytes): %d bytes allocated, %v", c.name, len(c.raw), got, err)
		if c.ok {
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v", c.name, err)
		}
		if got > 16<<10 {
			t.Errorf("%s: refusing it allocated %d bytes; it was decoded", c.name, got)
		}
	}
}

// The list for relays travels beside the roster, outside its signature:
// whoever passes a roster on can put any bytes there. Its names are
// counted before it is decoded, and it is dropped.
func TestSecurityReview_Group_MemberListIsCountedBeforeItIsDecoded(t *testing.T) {
	set, _ := newGroup(t)
	g, err := set.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	sr := proto.Clone(g.Signed()).(*pb.SignedRoster)
	list := protowire.AppendTag(nil, listGroupField, protowire.BytesType)
	list = protowire.AppendString(list, g.ID())
	list = fixRosterAppend(list, listMembersField, (MaxMemberListBytes-len(list))/2)
	sr.MemberList = &pb.SignedMemberList{List: list, Signature: make([]byte, 64)}
	got := reviewGroupAllocatedBy(func() { _, err = set.VerifyRoster(sr) })
	if err != nil {
		t.Fatalf("the roster itself is the owner's: %v", err)
	}
	if sr.MemberList != nil {
		t.Fatal("a list nobody signed was kept")
	}
	t.Logf("a roster of %d bytes with a list of %d bytes nobody signed: %d bytes allocated", len(sr.Roster), len(list), got)
	if got > 64<<10 {
		t.Fatalf("dropping a list of %d bytes allocated %d bytes; it was decoded", len(list), got)
	}
	if _, err := VerifyMemberList(&pb.SignedMemberList{List: list, Signature: make([]byte, 64)}); err == nil || !strings.Contains(err.Error(), "member count") {
		t.Fatalf("VerifyMemberList: %v", err)
	}
}

// A delta's entries are counted in the bytes of the message that brings it.
func TestSecurityReview_Group_CheckSync(t *testing.T) {
	sync := func(field protowire.Number, count int) []byte {
		raw, _ := proto.Marshal(&pb.RosterSync{GroupId: "g", Version: 3})
		raw = protowire.AppendTag(raw, syncDeltaField, protowire.BytesType)
		return protowire.AppendBytes(raw, fixRosterAppend([]byte{0x08, 0x01}, field, count))
	}
	for _, field := range []protowire.Number{deltaAddedField, deltaRemovedField} {
		if err := CheckSync(sync(field, MaxMembers)); err != nil {
			t.Errorf("field %d, %d entries: %v", field, MaxMembers, err)
		}
		if err := CheckSync(sync(field, MaxMembers+1)); err == nil {
			t.Errorf("field %d: %d entries passed", field, MaxMembers+1)
		}
	}
	whole, _ := proto.Marshal(&pb.RosterSync{Roster: &pb.SignedRoster{Roster: make([]byte, 1000)}})
	if err := CheckSync(whole); err != nil {
		t.Errorf("a whole roster: %v", err)
	}
	if err := CheckSync([]byte{0x32, 0x05, 0x01}); err == nil {
		t.Error("a cut message passed")
	}
}

// S26: a name is cut between two characters and holds no invalid bytes.
func TestSecurityReview_Group_SanitizeName(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"bob", "bob"},
		{"b\x00o\x1bb\x7f", "bob"},
		{"b\xffo\xc3b", "bob"},
		{strings.Repeat("a", 64), strings.Repeat("a", 64)},
		{strings.Repeat("a", 65), strings.Repeat("a", 64)},
		{strings.Repeat("a", 63) + "é", strings.Repeat("a", 63)},
		{strings.Repeat("a", 62) + "é" + "b", strings.Repeat("a", 62) + "é"},
		{strings.Repeat("a", 61) + "😀", strings.Repeat("a", 61)},
		{strings.Repeat("😀", 20), strings.Repeat("😀", 16)},
		{strings.Repeat("a", 63) + "\xc3", strings.Repeat("a", 63)},
	} {
		got := sanitizeName(c.in)
		if got != c.want || len(got) > 64 || !utf8.ValidString(got) {
			t.Errorf("sanitizeName(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// S26: a join that fails after the invite's use was counted gives the use
// back, and the next join with the same invite succeeds.
func TestSecurityReview_Group_FailedJoinGivesTheInviteUseBack(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := owner.CreateInvite(time.Hour, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	si, _, _ := ParseInvite(tok)
	joiner := reviewGroupPeer(t)
	// An address that cannot be written into a roster makes storing it
	// fail. (The node passes the connection's address here, which is
	// always valid text; this is the test's way to a failure at that step.)
	if _, err := ownerSet.AcceptJoin(joiner, &pb.JoinRequest{Invite: si, Name: "m"}, []string{"\xff"}); err == nil {
		t.Fatal("a roster with invalid text was stored")
	}
	inv, _ := owner.Invites()
	if inv[0].Uses != 0 || owner.IsMember(joiner) {
		t.Fatalf("after a failed join: invite uses %d of %d, member: %v", inv[0].Uses, inv[0].MaxUses, owner.IsMember(joiner))
	}
	if _, err := ownerSet.AcceptJoin(joiner, &pb.JoinRequest{Invite: si, Name: "m"}, nil); err != nil {
		t.Fatalf("the join after the failed one: %v", err)
	}
	inv, _ = owner.Invites()
	if inv[0].Uses != 1 || !owner.IsMember(joiner) {
		t.Fatalf("after the join: invite uses %d of %d, member: %v", inv[0].Uses, inv[0].MaxUses, owner.IsMember(joiner))
	}
	// Used up: nobody else gets in with it.
	if _, err := ownerSet.AcceptJoin(reviewGroupPeer(t), &pb.JoinRequest{Invite: si, Name: "m"}, nil); err == nil {
		t.Fatal("an invite for one use admitted a second member")
	}
}

// A delta brings its new members as serialized entries. FromDelta
// decoded each to read its peer ID: one entry filled with empty
// addresses, two bytes each, was a million strings (90 MB for a delta of
// 2 MiB, 43 times). The ID is now read from the bytes; the roster that
// is put together is refused by VerifyRoster undecoded.
func TestSecurityReview_Group_NewMembersOfADeltaAreNotDecoded(t *testing.T) {
	set, _ := newGroup(t)
	g, err := set.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	const addrs = (MaxRosterBytes - 1024) / 2
	member := fixRosterAppend(protowire.AppendString(protowire.AppendTag(nil, memberIDField, protowire.BytesType), "12D3KooWx"), memberAddrsField, addrs)
	d := &pb.RosterDelta{FromVersion: g.Version(), Added: [][]byte{member}, Signature: make([]byte, 64)}
	size := proto.Size(&pb.RosterSync{GroupId: g.ID(), Version: g.Version() + 1, Delta: d})
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	sr, err := g.FromDelta(d)
	if err != nil {
		t.Fatal(err)
	}
	_, verr := g.VerifyRoster(sr)
	runtime.ReadMemStats(&b)
	got := b.TotalAlloc - a.TotalAlloc
	t.Logf("a delta of %d bytes with one new member of %d empty addresses: putting the roster together and checking it allocated %d bytes, %.1f times (%v)",
		size, addrs, got, float64(got)/float64(size), verr)
	if verr == nil {
		t.Error("the roster passed")
	}
	if got > uint64(16*size) {
		t.Errorf("a delta of %d bytes cost %d bytes, %.0f times its size", size, got, float64(got)/float64(size))
	}
	// The ID is the one decoding would take.
	for _, m := range []*pb.Member{{PeerId: "a"}, {PeerId: "12D3KooWx", Name: "n", Addrs: []string{"x", "y"}, Since: 7}, {}} {
		raw, _ := proto.Marshal(m)
		if id, err := memberID(raw); err != nil || id != m.PeerId {
			t.Errorf("%v: %q, %v", m, id, err)
		}
	}
	twice := append([]byte{0x0a, 0x01, 'a'}, 0x0a, 0x01, 'b')
	var m pb.Member
	if err := proto.Unmarshal(twice, &m); err != nil {
		t.Fatal(err)
	}
	if id, _ := memberID(twice); id != m.PeerId {
		t.Errorf("an entry with two IDs: %q, decoding takes %q", id, m.PeerId)
	}
	if _, err := memberID([]byte{0x0a, 0x05, 'a'}); err == nil {
		t.Error("a cut entry passed")
	}
}
