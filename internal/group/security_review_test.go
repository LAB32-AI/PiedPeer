package group

// Proofs for the security review of 2026-12-28 (docs/SECURITY-REVIEW.md),
// area GROUP. Each test of a finding states what should hold, was seen to
// fail, and is skipped until the finding is fixed. The tests named
// ..._Sound_... pass: they record what was checked and found to hold.

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

func reviewGroupPeer(t testing.TB) peer.ID {
	t.Helper()
	_, pub, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// allocatedBy returns the bytes the Go heap handed out while f ran.
func reviewGroupAllocatedBy(f func()) uint64 {
	var a, b runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&a)
	f()
	runtime.ReadMemStats(&b)
	return b.TotalAlloc - a.TotalAlloc
}

// GROUP-1. A roster from the network is decoded in full before its
// signature and its member count are looked at. A message of 2 MB that
// nobody signed (the roster protocol takes one from any connected peer, a
// stranger included while an invite is open) made of empty member entries
// costs the node about sixty times its size in memory.
func TestSecurityReview_Group_UnsignedRosterIsDecodedBeforeAnyCheck(t *testing.T) {
	// Roster.group_id, then as many empty Roster.members entries as fit.
	raw := protowire.AppendTag(nil, 1, protowire.BytesType)
	raw = protowire.AppendString(raw, reviewGroupPeer(t).String()+".0123456789abcdef")
	for len(raw)+2 <= MaxRosterBytes {
		raw = protowire.AppendTag(raw, rosterMembersField, protowire.BytesType)
		raw = protowire.AppendBytes(raw, nil)
	}
	sr := &pb.SignedRoster{Roster: raw, Signature: make([]byte, 64)}
	var err error
	start := time.Now()
	got := reviewGroupAllocatedBy(func() { _, err = VerifyRoster(sr) })
	took := time.Since(start)
	if err == nil {
		t.Fatal("a roster nobody signed was accepted")
	}
	t.Logf("an unsigned roster of %d bytes: %d bytes allocated (%.0f times its size), %v, refused with: %v",
		len(raw), got, float64(got)/float64(len(raw)), took, err)
	if limit := uint64(4 * len(raw)); got > limit {
		t.Fatalf("refusing an unsigned roster of %d bytes allocated %d bytes, more than %d", len(raw), got, limit)
	}
}

// The same through a roster delta: the bytes "around the member entries"
// are the sender's and may hold member entries themselves.
func TestSecurityReview_Group_DeltaHeadIsDecodedBeforeAnyCheck(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	var head []byte
	for len(head)+2 <= MaxRosterBytes-1024 {
		head = protowire.AppendTag(head, rosterMembersField, protowire.BytesType)
		head = protowire.AppendBytes(head, nil)
	}
	d := &pb.RosterDelta{FromVersion: owner.Version(), Head: head, Signature: make([]byte, 64)}
	got := reviewGroupAllocatedBy(func() {
		sr, err := owner.FromDelta(d)
		if err != nil {
			t.Fatalf("the delta was refused before the roster was decoded: %v", err)
		}
		if _, err := VerifyRoster(sr); err == nil {
			t.Fatal("a roster nobody signed was accepted")
		}
	})
	t.Logf("a delta of %d bytes: %d bytes allocated (%.0f times its size)", len(head), got, float64(got)/float64(len(head)))
	if limit := uint64(6 * len(head)); got > limit {
		t.Fatalf("refusing a delta of %d bytes allocated %d bytes, more than %d", len(head), got, limit)
	}
}

// S3, the other half: a roster with a member count in range is not decoded
// either before the owner's signature was checked. One member entry with a
// million empty addresses is a million strings once decoded.
func TestSecurityReview_Group_UnsignedRosterWithOneLargeMemberIsNotDecoded(t *testing.T) {
	var member []byte
	for len(member)+2 <= MaxRosterBytes-1024 {
		member = protowire.AppendTag(member, 3, protowire.BytesType) // Member.addrs
		member = protowire.AppendBytes(member, nil)
	}
	raw := protowire.AppendTag(nil, 1, protowire.BytesType)
	raw = protowire.AppendString(raw, reviewGroupPeer(t).String()+".0123456789abcdef")
	raw = protowire.AppendTag(raw, rosterMembersField, protowire.BytesType)
	raw = protowire.AppendBytes(raw, member)
	sr := &pb.SignedRoster{Roster: raw, Signature: make([]byte, 64)}
	var err error
	got := reviewGroupAllocatedBy(func() { _, err = VerifyRoster(sr) })
	if err == nil {
		t.Fatal("a roster nobody signed was accepted")
	}
	t.Logf("an unsigned roster of %d bytes with one member: %d bytes allocated, refused with: %v", len(raw), got, err)
	// Checking the signature copies the bytes once.
	if limit := uint64(2 * len(raw)); got > limit {
		t.Fatalf("refusing an unsigned roster of %d bytes allocated %d bytes, more than %d", len(raw), got, limit)
	}
}

func reviewGroupPlace(groupID string, id peer.ID) uint64 {
	h := sha256.Sum256([]byte(groupID + "\n" + string(id)))
	return binary.BigEndian.Uint64(h[:8])
}

// GROUP-2. A member's place among the others is a hash of the group's ID
// and its own, both known before it joins. Whoever holds one invite with
// enough uses left makes keys until their places are where it wants them,
// and so becomes EVERY link of a member it chose: that member then hears
// of the group (rosters, so also removals; room messages; who has which
// model) only through the attacker, until some other member dials it.
// docs/THREAT_MODEL.md names the choice of one place; it reasons with one
// silent link among twenty.
func TestSecurityReview_Group_OneInviteSurroundsAChosenMember(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	gid := owner.ID()
	tok, _, err := owner.CreateInvite(time.Hour, 1000, nil) // one invite, many uses
	if err != nil {
		t.Fatal(err)
	}
	si, _, err := ParseInvite(tok)
	if err != nil {
		t.Fatal(err)
	}
	joinAs := func(id peer.ID) {
		t.Helper()
		if _, err := ownerSet.AcceptJoin(id, &pb.JoinRequest{Invite: si, Name: "m"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	const honest = 99
	var victim peer.ID
	for i := 0; i < honest; i++ {
		id := reviewGroupPeer(t)
		joinAs(id)
		if i == 10 {
			victim = id
		}
	}
	me := reviewGroupPlace(gid, victim)
	sybil := map[peer.ID]bool{}
	keys := 0
	// grind makes keys until one has a place p with lo < p-base <= hi
	// (distances on the ring from base), and joins with it.
	//
	// Since step 16 a key's place is no longer the one worked out here, so
	// the attacker is never done and asks for ever narrower places, round
	// after round. When it has made 2,000,000 keys it stops: that is the
	// attack failing, not this test (it ended the test with "gave up
	// making keys" in some runs). What is asserted at the end is unchanged.
	spent := false
	grind := func(base, lo, hi uint64) {
		for !spent {
			keys++
			id := reviewGroupPeer(t)
			if d := reviewGroupPlace(gid, id) - base; d > lo && d <= hi {
				sybil[id] = true
				joinAs(id)
				return
			}
			if keys > 2_000_000 {
				spent = true
			}
		}
	}
	surrounded := func() bool {
		links := owner.Links(victim, 0)
		for _, l := range links {
			if !sybil[l] {
				return false
			}
		}
		return len(links) > 0
	}
	for round := 0; round < 8 && !surrounded() && !spent; round++ {
		members := owner.Members()
		// The nearest member that is not the attacker's, before and after.
		before, after := uint64(math.MaxUint64), uint64(math.MaxUint64)
		// And the nearest member of any kind, for the later rounds.
		anyBefore, anyAfter := before, after
		for _, m := range members {
			if m == victim {
				continue
			}
			p := reviewGroupPlace(gid, m)
			anyBefore, anyAfter = min(anyBefore, me-p), min(anyAfter, p-me)
			if !sybil[m] {
				before, after = min(before, me-p), min(after, p-me)
			}
		}
		if round == 0 {
			// Three on each side, nearer than any other member.
			for i := 0; i < near; i++ {
				grind(me, 0, after-1)
				grind(me-before, 0, before-1)
			}
		} else {
			// Somebody else still points at the victim's part of the
			// ring: make that part smaller.
			grind(me, 0, anyAfter-1)
			grind(me-anyBefore, 0, anyBefore-1)
		}
		// The places the victim itself points to: be the nearest there.
		for k := 1; k <= farBits(len(owner.Members())+farBits(honest)); k++ {
			target := me + uint64(1)<<(64-k)
			nearest, mine := uint64(math.MaxUint64), false
			for _, m := range owner.Members() {
				p := reviewGroupPlace(gid, m)
				if d := min(p-target, target-p); d < nearest {
					nearest, mine = d, sybil[m] || m == victim
				}
			}
			if !mine && nearest > 1 {
				grind(target-nearest/2, 0, nearest-1)
			}
		}
	}
	links := owner.Links(victim, 0)
	t.Logf("group of %d: %d keys made, %d of them joined with one invite; the chosen member has %d links",
		owner.Size(), keys, len(sybil), len(links))
	if surrounded() {
		t.Fatalf("all %d links of the chosen member belong to the holder of one invite", len(links))
	}
}

// GROUP-3. A name is cut at 64 bytes, also in the middle of a character.
// The roster then cannot be serialized: the join fails after the invite's
// use was counted.
func TestSecurityReview_Group_NameCutInACharacterBurnsTheInvite(t *testing.T) {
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
	name := strings.Repeat("a", 63) + "é" // 65 bytes of valid UTF-8
	joiner := reviewGroupPeer(t)
	_, err = ownerSet.AcceptJoin(joiner, &pb.JoinRequest{Invite: si, Name: name}, nil)
	inv, _ := owner.Invites()
	t.Logf("join: %v; invite uses %d of %d; member: %v", err, inv[0].Uses, inv[0].MaxUses, owner.IsMember(joiner))
	if err != nil {
		t.Fatalf("a join with a valid name of 65 bytes failed (invite uses now %d of %d): %v", inv[0].Uses, inv[0].MaxUses, err)
	}
}

// ---------- found sound ----------

// An invite that expired, is used up or was revoked admits nobody, and a
// removed member stays out under its old key and, with the invite it came
// with, under a new one.
func TestSecurityReview_Group_Sound_DeadInvitesAndRemovedMembers(t *testing.T) {
	ownerSet, _ := newGroup(t)
	owner, err := ownerSet.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	try := func(tok string, id peer.ID) error {
		si, _, err := ParseInvite(tok)
		if err != nil {
			return err
		}
		_, err = ownerSet.AcceptJoin(id, &pb.JoinRequest{Invite: si, Name: "m"}, nil)
		return err
	}
	// Used up.
	once, _, _ := owner.CreateInvite(time.Hour, 1, nil)
	first := reviewGroupPeer(t)
	if err := try(once, first); err != nil {
		t.Fatal(err)
	}
	if err := try(once, reviewGroupPeer(t)); err == nil {
		t.Error("an invite that was used up admitted a second peer")
	}
	// Revoked.
	tok, id, _ := owner.CreateInvite(time.Hour, 5, nil)
	if err := owner.RevokeInvite(id); err != nil {
		t.Fatal(err)
	}
	if err := try(tok, reviewGroupPeer(t)); err == nil {
		t.Error("a revoked invite admitted a peer")
	}
	// Expired between making and using it (the shortest life is a second).
	short, _, err := owner.CreateInvite(time.Second, 5, nil)
	if err != nil {
		t.Fatal(err)
	}
	si, _, _ := ParseInvite(short)
	time.Sleep(2100 * time.Millisecond)
	if _, err := ownerSet.AcceptJoin(reviewGroupPeer(t), &pb.JoinRequest{Invite: si, Name: "m"}, nil); err == nil {
		t.Error("an expired invite admitted a peer")
	}
	if owner.HasOpenInvites() {
		t.Error("the group still counts as open for strangers with no usable invite left")
	}
	// Removed: not with its key, not with its invite under another key,
	// and not as "already a member" through another group's invite.
	many, _, _ := owner.CreateInvite(time.Hour, 5, nil)
	gone := reviewGroupPeer(t)
	if err := try(many, gone); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Remove(gone); err != nil {
		t.Fatal(err)
	}
	if err := try(many, gone); err == nil || owner.IsMember(gone) {
		t.Error("a removed member came back with its old key")
	}
	if err := try(many, reviewGroupPeer(t)); err == nil {
		t.Error("the invite of a removed member admitted a new key")
	}
	fresh, _, _ := owner.CreateInvite(time.Hour, 5, nil)
	if err := try(fresh, gone); err == nil || owner.IsMember(gone) {
		t.Error("a removed member came back with its old key and a new invite")
	}
	other, _ := ownerSet.Create("g2", "owner", nil)
	otherTok, _, _ := other.CreateInvite(time.Hour, 5, nil)
	if err := try(otherTok, gone); err != nil || owner.IsMember(gone) || !other.IsMember(gone) {
		t.Errorf("an invite of the owner's other group: %v; in the first group: %v", err, owner.IsMember(gone))
	}
}

// A member cannot make a node take a roster the owner did not sign, of
// its group or of another, by any mix of roster, signature and list for
// relays that it holds; an older roster is not taken; a closed roster is
// only the owner's.
func TestSecurityReview_Group_Sound_RostersOnlyFromTheOwnerAndOnlyNewer(t *testing.T) {
	ownerSet, ownerID := newGroup(t)
	a, _ := ownerSet.Create("a", "owner", nil)
	b, _ := ownerSet.Create("b", "owner", nil)
	memberSet, memberID := newGroup(t)
	joinTo := func(g *Group) *pb.SignedRoster {
		tok, _, _ := g.CreateInvite(time.Hour, 1, nil)
		si, _, _ := ParseInvite(tok)
		sr, err := ownerSet.AcceptJoin(memberID.ID, &pb.JoinRequest{Invite: si, Name: "m"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := memberSet.Apply(sr, g.ID()); res != Updated || err != nil {
			t.Fatalf("join: %v %v", res, err)
		}
		return sr
	}
	srA := joinTo(a)
	srB := joinTo(b)
	clone := func(sr *pb.SignedRoster) *pb.SignedRoster { return proto.Clone(sr).(*pb.SignedRoster) }

	// Group A's signature under group B's roster, and the reverse.
	x := clone(srB)
	x.Signature = srA.Signature
	if _, err := VerifyRoster(x); err == nil {
		t.Error("a roster with another roster's signature was accepted")
	}
	// A's roster rewritten to name B (signed by nobody).
	var r pb.Roster
	_ = proto.Unmarshal(srA.Roster, &r)
	r.GroupId, r.Version = b.ID(), 99
	x = clone(srA)
	x.Roster, _ = proto.Marshal(&r)
	if res, err := memberSet.Apply(x, ""); res != Ignored || err == nil {
		t.Errorf("a rewritten roster: %v %v", res, err)
	}
	// A roster the member signs itself, for the owner's group ID.
	r.Version = 100
	raw, _ := proto.Marshal(&r)
	sig, _ := memberID.Sign(rosterDomain, raw)
	if res, err := memberSet.Apply(&pb.SignedRoster{Roster: raw, Signature: sig}, ""); res != Ignored || err == nil {
		t.Errorf("a roster signed by a member: %v %v", res, err)
	}
	// A closed roster signed by a member.
	closed, _ := proto.Marshal(&pb.Roster{GroupId: a.ID(), Version: math.MaxUint64, Closed: true,
		Members: []*pb.Member{{PeerId: ownerID.ID.String()}}})
	sig, _ = memberID.Sign(rosterDomain, closed)
	if res, _ := memberSet.Apply(&pb.SignedRoster{Roster: closed, Signature: sig}, ""); res != Ignored || memberSet.Get(a.ID()) == nil {
		t.Errorf("a member closed the group: %v", res)
	}
	// The owner's signature of an invite or of a list for relays is not a
	// signature of a roster with the same bytes.
	tok, _, _ := a.CreateInvite(time.Hour, 1, nil)
	si, _, _ := ParseInvite(tok)
	if _, err := VerifyRoster(&pb.SignedRoster{Roster: si.Invite, Signature: si.Signature}); err == nil {
		t.Error("an invite was accepted as a roster")
	}
	ml := a.MemberListForRelays()
	if _, err := VerifyRoster(&pb.SignedRoster{Roster: ml.List, Signature: ml.Signature}); err == nil {
		t.Error("a list for relays was accepted as a roster")
	}
	// B's list for relays under A's roster is dropped, not kept.
	x = clone(a.Signed())
	x.MemberList = b.MemberListForRelays()
	if _, err := VerifyRoster(x); err != nil || x.MemberList != nil {
		t.Errorf("another group's list for relays was kept: %v", err)
	}
	// An older roster of the same group, after a newer one was taken.
	old := clone(memberSet.Get(a.ID()).Signed())
	extra := reviewGroupPeer(t)
	tok, _, _ = a.CreateInvite(time.Hour, 1, nil)
	si, _, _ = ParseInvite(tok)
	if _, err := ownerSet.AcceptJoin(extra, &pb.JoinRequest{Invite: si}, nil); err != nil {
		t.Fatal(err)
	}
	newer, err := a.Remove(extra)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := memberSet.Apply(clone(newer), ""); res != Updated || err != nil {
		t.Fatalf("newer roster: %v %v", res, err)
	}
	if res, _ := memberSet.Apply(old, ""); res != Ignored {
		t.Errorf("an older roster was taken: %v", res)
	}
	// A roster of a group this node is not in is taken only for a join.
	thirdSet, _ := newGroup(t)
	if res, _ := thirdSet.Apply(clone(newer), ""); res != Ignored || thirdSet.Len() != 0 {
		t.Errorf("a roster of an unknown group was taken: %v", res)
	}
	if res, _ := thirdSet.Apply(clone(newer), a.ID()); res != Ignored || thirdSet.Len() != 0 {
		t.Errorf("a roster that does not list this node was taken as a join: %v", res)
	}
	// A delta the owner made for group B, given to the member's group A.
	tok, _, _ = b.CreateInvite(time.Hour, 1, nil)
	si, _, _ = ParseInvite(tok)
	if _, err := ownerSet.AcceptJoin(reviewGroupPeer(t), &pb.JoinRequest{Invite: si}, nil); err != nil {
		t.Fatal(err)
	}
	var rb pb.Roster
	_ = proto.Unmarshal(srB.Roster, &rb)
	d := b.DeltaFrom(rb.Version)
	if d == nil {
		t.Fatal("no delta")
	}
	ga := memberSet.Get(a.ID())
	d.FromVersion = ga.Version()
	// Where the two groups' entries are the same bytes this can give a
	// roster that verifies. It is then the owner's own roster of B, byte
	// for byte, and it names B: the same as sending B's roster whole.
	if sr, err := ga.FromDelta(d); err == nil {
		if r, err := VerifyRoster(sr); err == nil && (r.GroupId != b.ID() || string(sr.Roster) != string(b.Signed().Roster)) {
			t.Error("a delta of another group gave a valid roster that is not the owner's")
		}
	}
	if res, _ := memberSet.Apply(&pb.SignedRoster{Roster: b.Signed().Roster, Signature: a.Signed().Signature}, ""); res != Ignored {
		t.Errorf("group B's roster with group A's signature: %v", res)
	}
}
