package group

// Second security review (after the fixes), area GROUP.

import (
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// R2-GROUP-1, in this package: CheckSync counts each "delta" field of a
// RosterSync by itself, and decoding joins them. 255 parts of 4,096 empty
// entries pass the count and decode into one delta of a million entries.
func TestSecurityReview2_Group_CheckSyncCountsEachPartOfADeltaAlone(t *testing.T) {
	var part []byte
	for i := 0; i < MaxMembers; i++ {
		part = protowire.AppendTag(part, deltaAddedField, protowire.BytesType)
		part = protowire.AppendBytes(part, nil)
	}
	var msg []byte
	for len(msg)+len(part)+8 < MaxRosterBytes {
		msg = protowire.AppendTag(msg, syncDeltaField, protowire.BytesType)
		msg = protowire.AppendBytes(msg, part)
	}
	err := CheckSync(msg)
	var in pb.RosterSync
	got := reviewGroupAllocatedBy(func() {
		if err == nil {
			_ = proto.Unmarshal(msg, &in)
		}
	})
	t.Logf("a RosterSync of %d bytes: CheckSync says %v; decoded, its delta has %d entries; %d bytes allocated (%.0f times its size)",
		len(msg), err, len(in.GetDelta().GetAdded()), got, float64(got)/float64(len(msg)))
	if err == nil && len(in.GetDelta().GetAdded()) > MaxMembers {
		t.Fatalf("CheckSync let a delta of %d entries through (at most %d)", len(in.GetDelta().GetAdded()), MaxMembers)
	}
}

// Section 4 of the first review: "Refreshed writes the member list in
// place while Signed() hands out the same pointer". A member takes a
// fresher list for relays of the roster it holds (Group.apply, result
// Refreshed) by writing it into the SignedRoster that Signed() has handed
// to the goroutines that send the roster. Run with -race.
func TestSecurityReview2_Group_RefreshedListIsWrittenInPlace(t *testing.T) {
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
	memberSet, mid := newGroup(t)
	sr, err := ownerSet.AcceptJoin(mid.ID, &pb.JoinRequest{Invite: si, Name: "m"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := memberSet.Apply(proto.Clone(sr).(*pb.SignedRoster), owner.ID()); err != nil || res != Updated {
		t.Fatalf("join: %v %v", res, err)
	}
	g := memberSet.First()
	before := g.Signed()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // what a roster stream does with Signed()
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = proto.Marshal(g.Signed())
			}
		}
	}()
	refreshed := 0
	for i := 1; i <= 50; i++ {
		if !owner.SignMemberList(MemberListValid + time.Duration(i)*time.Minute) {
			t.Fatal("the owner could not sign a list")
		}
		res, err := memberSet.Apply(proto.Clone(owner.Signed()).(*pb.SignedRoster), "")
		if err != nil {
			t.Fatal(err)
		}
		if res == Refreshed {
			refreshed++
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%d fresher lists were taken", refreshed)
	if refreshed == 0 {
		t.Fatal("no list was taken: the test did not test what it is for")
	}
	if g.Signed() == before {
		t.Fatalf("the SignedRoster handed out before was changed in place %d times while it could be read", refreshed)
	}
}
