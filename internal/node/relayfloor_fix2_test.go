package node

import (
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fix2RelayFloor is a relay with a clock and a state file, an owner it
// serves, and a member.
type fix2RelayFloor struct {
	t      *testing.T
	now    time.Time
	state  string
	id     *identity.Identity
	owner  *identity.Identity
	member *identity.Identity
	gid    string
}

func fix2RelayNewFloor(t *testing.T) *fix2RelayFloor {
	t.Helper()
	f := &fix2RelayFloor{t: t, now: time.Now(), state: filepath.Join(t.TempDir(), "relay-groups.state")}
	var err error
	for _, id := range []**identity.Identity{&f.id, &f.owner, &f.member} {
		if *id, err = identity.LoadOrCreate(t.TempDir()); err != nil {
			t.Fatal(err)
		}
	}
	if f.gid, err = group.NewID(f.owner.ID); err != nil {
		t.Fatal(err)
	}
	return f
}

// start starts the relay; the one before must be closed.
func (f *fix2RelayFloor) start() *p2p.RelayServer {
	f.t.Helper()
	rs, err := p2p.NewRelay(f.id, p2p.RelayOptions{Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{f.owner.ID.String()}, Now: func() time.Time { return f.now }, StatePath: f.state,
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 16 << 20}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { rs.Close() })
	return rs
}

func (f *fix2RelayFloor) list(gid string, version uint64, signedAt time.Time, members ...string) *pb.SignedMemberList {
	f.t.Helper()
	raw, _ := proto.Marshal(&pb.MemberList{GroupId: gid, Version: version, MemberIds: members,
		IssuedUnix: signedAt.Unix(), ExpiresUnix: signedAt.Add(group.MemberListValid).Unix()})
	sig, err := f.owner.Sign(app.Name+"/member-list/v1\n", raw)
	if err != nil {
		f.t.Fatal(err)
	}
	return &pb.SignedMemberList{List: raw, Signature: sig}
}

// R2-RELAY-2 across a restart: the version of a list that expired while
// the relay was not running is in the state file, and an older list that
// is still good is refused. The older list is one the relay has never
// seen.
func TestRelayRemembersVersionAcrossRestart(t *testing.T) {
	f := fix2RelayNewFloor(t)
	own, mem := f.owner.ID.String(), f.member.ID.String()
	v5 := f.list(f.gid, 5, f.now.Add(9*24*time.Hour), own, mem) // signed with a clock 9 days ahead; never shown
	rs := f.start()
	if err := rs.Present(f.owner.ID, f.list(f.gid, 6, f.now, own)); err != nil {
		t.Fatal(err)
	}
	rs.Close()
	f.now = f.now.Add(group.MemberListValid + 2*time.Hour) // version 6 has expired
	rs = f.start()
	if err := rs.Present(f.member.ID, v5); err == nil || rs.Serves(f.member.ID) {
		t.Fatalf("after a restart the relay took version 5 although it had held version 6 (err=%v, served=%v)", err, rs.Serves(f.member.ID))
	}
	// The same version signed again, and a higher one, are taken.
	if err := rs.Present(f.owner.ID, f.list(f.gid, 6, f.now, own)); err != nil || !rs.Serves(f.owner.ID) {
		t.Fatalf("version 6 signed again was refused: %v", err)
	}
	if err := rs.Present(f.member.ID, f.list(f.gid, 7, f.now, own, mem)); err != nil || !rs.Serves(f.member.ID) {
		t.Fatalf("version 7 was refused: %v", err)
	}
	// When no older list that the relay would have taken can still be
	// good, the version is forgotten, and with it the group: the state
	// file is empty again.
	rs.Close()
	f.now = f.now.Add(group.MemberListMaxValid + 2*time.Hour)
	rs = f.start()
	if err := rs.Present(f.owner.ID, f.list(f.gid, 1, f.now, own)); err != nil {
		t.Fatalf("version 1, long after everything of the group had expired: %v", err)
	}
	raw, err := os.ReadFile(f.state)
	if err != nil {
		t.Fatal(err)
	}
	var st pb.RelayState
	if err := proto.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Lists) != 1 || len(st.Floors) != 1 || st.Floors[0].Version != 1 {
		t.Fatalf("the state file holds %d lists and %d versions (%v), want one list and version 1", len(st.Lists), len(st.Floors), st.Floors)
	}
}

// A state file written before versions were remembered has lists only.
// It is read, and the versions of its lists are remembered from then on.
func TestRelayReadsStateFileWithoutVersions(t *testing.T) {
	f := fix2RelayNewFloor(t)
	own, mem := f.owner.ID.String(), f.member.ID.String()
	v5 := f.list(f.gid, 5, f.now.Add(9*24*time.Hour), own, mem)
	raw, err := proto.Marshal(&pb.RelayState{Lists: []*pb.SignedMemberList{f.list(f.gid, 6, f.now, own)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.state, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	rs := f.start()
	if !rs.Serves(f.owner.ID) {
		t.Fatal("the list of an old state file was not read")
	}
	if rs.Present(f.member.ID, v5) == nil || rs.Serves(f.member.ID) {
		t.Fatal("version 5 was taken after version 6")
	}
	rs.Close()
	f.now = f.now.Add(group.MemberListValid + 2*time.Hour)
	rs = f.start()
	if err := rs.Present(f.member.ID, v5); err == nil || rs.Serves(f.member.ID) {
		t.Fatalf("version 5 was taken after version 6 of an old state file had expired (err=%v)", err)
	}
}

// The versions that are remembered are bounded like the lists: groups
// whose lists were forgotten count against what one owner may have here.
func TestRelayRememberedVersionsAreBounded(t *testing.T) {
	f := fix2RelayNewFloor(t)
	own := f.owner.ID.String()
	rs := f.start()
	taken := 0
	for range 2 * 300 {
		gid, err := group.NewID(f.owner.ID)
		if err != nil {
			t.Fatal(err)
		}
		if rs.Present(f.owner.ID, f.list(gid, 1, f.now, own)) == nil {
			taken++
		}
	}
	if taken == 0 || taken > 300 {
		t.Fatalf("%d groups of one owner were taken, want some and at most 300", taken)
	}
	// Their lists expire and are forgotten; the versions are not yet.
	f.now = f.now.Add(group.MemberListValid + 2*time.Hour)
	gid, _ := group.NewID(f.owner.ID)
	if err := rs.Present(f.owner.ID, f.list(gid, 1, f.now, own)); err == nil {
		t.Fatalf("a new group was taken while the versions of %d forgotten groups were still remembered", taken)
	}
	f.now = f.now.Add(group.MemberListMaxValid - group.MemberListValid)
	if err := rs.Present(f.owner.ID, f.list(gid, 1, f.now, own)); err != nil {
		t.Fatalf("a new group after the versions ran out: %v", err)
	}
}

// R2-RELAY-2, what was left: a relay does not take a member list that
// says it was signed later than the relay's clock, beyond the 10 minutes
// two clocks may differ. Such a list would outlast the lists signed after
// the owner's clock is set right. The owner's node is told why. When the
// time has come the same list is taken.
func TestRelayRefusesAListSignedAhead(t *testing.T) {
	f := fix2RelayNewFloor(t)
	own, mem := f.owner.ID.String(), f.member.ID.String()
	rs := f.start()
	ahead := f.list(f.gid, 3, f.now.Add(11*time.Minute), own, mem)
	err := rs.Present(f.member.ID, ahead)
	if err == nil || rs.Serves(f.member.ID) {
		t.Fatalf("a list signed 11 minutes ahead of the relay's clock was taken (err=%v)", err)
	}
	if !errors.Is(err, group.ErrMemberListAhead) {
		t.Fatalf("the reason given: %v", err)
	}
	if err := rs.Present(f.member.ID, f.list(f.gid, 3, f.now.Add(9*time.Minute), own, mem)); err != nil || !rs.Serves(f.member.ID) {
		t.Fatalf("a list signed 9 minutes ahead (clocks may differ by 10) was refused: %v", err)
	}
	// A list of a lower version signed a day ahead: refused now, and
	// refused when its day has come, because version 3 is remembered for
	// as long as that list lasts.
	old := f.list(f.gid, 2, f.now.Add(24*time.Hour), own, mem, f.id.ID.String())
	if rs.Present(f.id.ID, old) == nil || rs.Serves(f.id.ID) {
		t.Fatal("a list signed a day ahead was taken")
	}
	f.now = f.now.Add(group.MemberListValid + 12*time.Hour) // version 3 has expired; version 2 has 12 hours left
	if rs.Present(f.id.ID, old) == nil || rs.Serves(f.id.ID) {
		t.Fatal("version 2, signed ahead, was taken after version 3 had expired")
	}
	// A group that is new to the relay, signed ahead: taken when the time has come.
	gid, err := group.NewID(f.owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	first := f.list(gid, 1, f.now.Add(time.Hour), own, mem)
	if rs.Present(f.member.ID, first) == nil {
		t.Fatal("a list signed an hour ahead was taken")
	}
	f.now = f.now.Add(time.Hour)
	if err := rs.Present(f.member.ID, first); err != nil || !rs.Serves(f.member.ID) {
		t.Fatalf("the same list an hour later: %v", err)
	}
}

// A list signed ahead of the relay's clock gives nothing before its time,
// but what it takes away counts at once: the owner removed a member with
// it, and the relay must not go on serving that member because the
// owner's clock runs ahead (or its own runs behind).
func TestRelayAppliesRemovalsOfAListSignedAhead(t *testing.T) {
	f := fix2RelayNewFloor(t)
	own, removed := f.owner.ID.String(), f.member.ID.String()
	kept, _ := identity.LoadOrCreate(t.TempDir())
	added, _ := identity.LoadOrCreate(t.TempDir())
	rs := f.start()
	v6 := f.list(f.gid, 6, f.now, own, removed, kept.ID.String())
	if err := rs.Present(f.member.ID, v6); err != nil || !rs.Serves(f.member.ID) || !rs.Serves(kept.ID) {
		t.Fatalf("version 6: %v", err)
	}
	// Version 7, signed a day ahead: one member removed, one added.
	v7 := f.list(f.gid, 7, f.now.Add(24*time.Hour), own, kept.ID.String(), added.ID.String())
	if err := rs.Present(f.owner.ID, v7); !errors.Is(err, group.ErrMemberListAhead) {
		t.Fatalf("version 7, signed a day ahead: %v", err)
	}
	if rs.Serves(f.member.ID) {
		t.Fatal("the relay still serves the member that version 7 removed")
	}
	if rs.Serves(added.ID) {
		t.Fatal("the relay serves a member that only a list signed ahead names")
	}
	if !rs.Serves(kept.ID) || !rs.Serves(f.owner.ID) {
		t.Fatal("the relay no longer serves the members that both lists name")
	}
	// The removed member shows version 6 again.
	if rs.Present(f.member.ID, v6) == nil || rs.Serves(f.member.ID) {
		t.Fatal("version 6 gave the removed member its slot back")
	}
	// After a restart the stored list is below the remembered version:
	// nobody of the group is served until a list that is current is shown.
	rs.Close()
	rs = f.start()
	if rs.Serves(f.member.ID) || rs.Present(f.member.ID, v6) == nil || rs.Serves(f.member.ID) {
		t.Fatal("after a restart the removed member is served again")
	}
	// When its time has come version 7 is taken.
	f.now = f.now.Add(24 * time.Hour)
	if err := rs.Present(added.ID, v7); err != nil || !rs.Serves(added.ID) || !rs.Serves(kept.ID) || rs.Serves(f.member.ID) {
		t.Fatalf("version 7 a day later: %v", err)
	}
	// A closing list (the owner alone) signed ahead closes at once.
	closing := f.list(f.gid, 8, f.now.Add(3*time.Hour), own)
	if err := rs.Present(f.owner.ID, closing); !errors.Is(err, group.ErrMemberListAhead) {
		t.Fatalf("the closing list, signed ahead: %v", err)
	}
	if rs.Serves(kept.ID) || rs.Serves(added.ID) {
		t.Fatal("the relay still serves members of a group whose closing list it was shown")
	}
	if rs.Present(kept.ID, v7) == nil || rs.Serves(kept.ID) {
		t.Fatal("version 7 was taken after the closing list")
	}
}

// A state file that holds a list signed ahead of the clock (written when
// relays still took such lists, or the relay's clock went back), and no
// versions: the list is not served, and its version is remembered, so an
// older list is not taken after the restart.
func TestRelayRemembersVersionOfAStoredListSignedAhead(t *testing.T) {
	f := fix2RelayNewFloor(t)
	own, mem := f.owner.ID.String(), f.member.ID.String()
	raw, err := proto.Marshal(&pb.RelayState{Lists: []*pb.SignedMemberList{f.list(f.gid, 6, f.now.Add(5*24*time.Hour), own)}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.state, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	rs := f.start()
	if rs.Serves(f.owner.ID) {
		t.Fatal("a stored list signed 5 days ahead is served")
	}
	v5 := f.list(f.gid, 5, f.now, own, mem)
	if rs.Present(f.member.ID, v5) == nil || rs.Serves(f.member.ID) {
		t.Fatal("version 5 was taken although the state file held version 6")
	}
	// The version is in the file now: the same after another restart.
	rs.Close()
	rs = f.start()
	if rs.Present(f.member.ID, v5) == nil || rs.Serves(f.member.ID) {
		t.Fatal("version 5 was taken after a second restart")
	}
	if err := rs.Present(f.owner.ID, f.list(f.gid, 6, f.now, own)); err != nil || !rs.Serves(f.owner.ID) {
		t.Fatalf("version 6, signed now: %v", err)
	}
}
