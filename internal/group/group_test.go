package group

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/identity"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// newGroup returns the (empty) set of groups of a new node.
func newGroup(t testing.TB) (*Set, *identity.Identity) {
	t.Helper()
	dir := t.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	g, err := Load(id, st, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return g, id
}

func TestInviteValidation(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := owner.CreateInvite(time.Hour, 1, []string{"/ip4/127.0.0.1/tcp/1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, inv, err := ParseInvite(tok); err != nil || inv.GroupName != "g" {
		t.Fatalf("valid invite rejected: %v", err)
	}
	bad := []string{
		"", "hello", "inv1.", "inv1.!!!!", "inv1." + strings.Repeat("A", MaxTokenLen),
		tok[:len(tok)-2] + "zz", // damaged signature
		strings.Replace(tok, "inv1.", "inv2.", 1),
	}
	for _, b := range bad {
		if _, _, err := ParseInvite(b); err == nil {
			t.Errorf("accepted bad token %.20q", b)
		}
	}
	// An expired invite is rejected by the parser as well as by the owner.
	if _, _, err := owner.CreateInvite(-time.Second, 1, nil); err == nil {
		t.Error("created an invite that is already expired")
	}
	// An invite signed by someone other than the named group owner.
	otherSet, _ := newGroup(t)
	other, _ := otherSet.Create("g2", "other", nil)
	otherTok, _, _ := other.CreateInvite(time.Hour, 1, nil)
	si, inv, _ := ParseInvite(otherTok)
	inv.GroupId = owner.Roster().GroupId // claim it is for the first group
	si.Invite, _ = proto.Marshal(inv)
	if _, err := VerifyInvite(si); err == nil {
		t.Error("accepted an invite whose signature does not match the group owner")
	}
}

func TestRosterRulesForMembers(t *testing.T) {
	ownerSet, ownerID := newGroup(t)
	member, memberID := newGroup(t)
	owner, _ := ownerSet.Create("g", "owner", nil)
	gid := owner.ID()
	if o, err := OwnerOf(gid); err != nil || o != ownerID.ID || gid == ownerID.ID.String() {
		t.Fatalf("group id %q does not name its owner plus a number: %v", gid, err)
	}
	tok, _, _ := owner.CreateInvite(time.Hour, 1, nil)
	si, _, _ := ParseInvite(tok)
	v2, err := ownerSet.AcceptJoin(memberID.ID, &pb.JoinRequest{Invite: si, Name: "m\x00\n<script>"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// A node with no group ignores rosters it did not ask for.
	if res, _ := member.Apply(v2, ""); res != Ignored || member.Len() != 0 {
		t.Fatal("a node adopted a group it never joined")
	}
	if res, err := member.Apply(v2, gid); res != Updated || err != nil {
		t.Fatalf("join apply: %v %v", res, err)
	}
	if n := member.First().MemberName(memberID.ID); strings.ContainsAny(n, "\x00\n") {
		t.Fatalf("control characters kept in a member name: %q", n)
	}
	// A roster with a forged signature, or signed by a non-owner, is rejected.
	forged := proto.Clone(v2).(*pb.SignedRoster)
	forged.Signature[0] ^= 1
	if _, err := member.Apply(forged, ""); err == nil {
		t.Fatal("accepted a roster with a bad signature")
	}
	var r pb.Roster
	_ = proto.Unmarshal(v2.Roster, &r)
	r.Version = 99
	raw, _ := proto.Marshal(&r)
	sig, _ := memberID.Sign(rosterDomain, raw) // signed by the member, not the owner
	if _, err := member.Apply(&pb.SignedRoster{Roster: raw, Signature: sig}, ""); err == nil {
		t.Fatal("accepted a roster signed by a member")
	}
	// Removal, then replay of the older roster that still lists the member.
	v3, err := owner.Remove(memberID.ID)
	if err != nil {
		t.Fatal(err)
	}
	if res, _ := member.Apply(v3, ""); res != RemovedSelf || member.Len() != 0 {
		t.Fatalf("removal not applied: %v", res)
	}
	third, _ := newGroup(t)
	_ = third // a still-member would hold v3; replaying v2 to it must be ignored:
	holder, holderID := newGroup(t)
	tok2, _, _ := owner.CreateInvite(time.Hour, 1, nil)
	si2, _, _ := ParseInvite(tok2)
	v4, err := ownerSet.AcceptJoin(holderID.ID, &pb.JoinRequest{Invite: si2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res, _ := holder.Apply(v4, gid); res != Updated {
		t.Fatal("holder could not join")
	}
	if res, _ := holder.Apply(v2, ""); res != Ignored || holder.IsMember(memberID.ID) {
		t.Fatal("an older roster rolled the group back")
	}
	// State survives a restart.
	reloaded, err := Load(holderID, holder.st, nil, nil)
	if err != nil || !reloaded.IsMember(ownerID.ID) || reloaded.IsMember(memberID.ID) {
		t.Fatalf("reload: %v", err)
	}
}

// The list for relays travels outside the roster's signature, so a peer
// that passes a roster on can leave it out or swap it. A member must end up
// with the owner's list for exactly this roster, or with none.
func TestMemberListForRelays(t *testing.T) {
	ownerSet, _ := newGroup(t)
	memberSet, memberID := newGroup(t)
	owner, _ := ownerSet.Create("g", "owner", []string{"/ip4/192.0.2.1/tcp/1"})
	gid := owner.ID()
	member := applier{memberSet}
	v1list := proto.Clone(owner.MemberListForRelays()).(*pb.SignedMemberList)
	tok, _, _ := owner.CreateInvite(time.Hour, 1, nil)
	si, _, _ := ParseInvite(tok)
	v2, err := ownerSet.AcceptJoin(memberID.ID, &pb.JoinRequest{Invite: si, Name: "mallory-visible-name"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ml, err := VerifyMemberList(v2.MemberList)
	if err != nil || len(ml.MemberIds) != 2 {
		t.Fatalf("owner's list: %v %v", ml, err)
	}
	if raw := string(v2.MemberList.List); strings.Contains(raw, "visible-name") || strings.Contains(raw, "192.0.2.1") {
		t.Fatal("the list for relays contains a name or an address")
	}

	// Stripped on the way: the member joins without a list.
	stripped := proto.Clone(v2).(*pb.SignedRoster)
	stripped.MemberList = nil
	if res, err := member.Apply(stripped, gid); res != Updated || err != nil {
		t.Fatalf("apply: %v %v", res, err)
	}
	if member.MemberListForRelays() != nil {
		t.Fatal("list appeared from nowhere")
	}
	// A list for another version of the roster is not taken.
	swapped := proto.Clone(v2).(*pb.SignedRoster)
	swapped.MemberList = v1list
	_, _ = member.Apply(swapped, "")
	if member.MemberListForRelays() != nil {
		t.Fatal("took a list that belongs to an older roster")
	}
	// A list with a broken signature is not taken.
	broken := proto.Clone(v2).(*pb.SignedRoster)
	broken.MemberList.Signature[0] ^= 1
	_, _ = member.Apply(broken, "")
	if member.MemberListForRelays() != nil {
		t.Fatal("took a list with a bad signature")
	}
	// A complete copy of the same roster repairs it, and it is stored. Extra
	// data a sender packed around the signed list is not kept.
	padded := proto.Clone(v2).(*pb.SignedRoster)
	padded.MemberList.ProtoReflect().SetUnknown(append([]byte{0x7a, 0x80, 0x08}, make([]byte, 1024)...)) // field 15, 1 KiB
	_, _ = member.Apply(padded, "")
	got := member.MemberListForRelays()
	if got == nil {
		t.Fatal("did not take the owner's list from a complete copy of the same roster")
	}
	if proto.Size(got) > len(got.List)+80 {
		t.Fatalf("stored list carries %d extra bytes from the sender", proto.Size(got)-len(got.List)-64)
	}
	reloaded, err := Load(memberSet.self, memberSet.st, nil, nil)
	if err != nil || reloaded.First().MemberListForRelays() == nil {
		t.Fatalf("the repaired list was not stored: %v", err)
	}
}

// applier lets a test apply rosters to a node and look at its only group.
type applier struct{ *Set }

func (a applier) MemberListForRelays() *pb.SignedMemberList { return a.First().MemberListForRelays() }

func FuzzParseInvite(f *testing.F) {
	f.Add("inv1.AAAA")
	f.Add("inv1.CgASAA")
	f.Fuzz(func(t *testing.T, s string) {
		_, _, _ = ParseInvite(s) // must not panic
	})
}
