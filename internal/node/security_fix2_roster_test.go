package node

// Repairs after the second security review, area GROUP (rosters, joining).

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fix2RosterJoin makes a plain libp2p host a member of a's first group
// with an invite, as a node would.
func fix2RosterJoin(t *testing.T, a *testNode, h host.Host, tok string) *pb.SignedRoster {
	t.Helper()
	if err := h.Connect(ctxT(t), peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}); err != nil {
		t.Fatal(err)
	}
	si, _, err := group.ParseInvite(tok)
	if err != nil {
		t.Fatal(err)
	}
	js, err := h.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "join"))
	if err != nil {
		t.Fatal(err)
	}
	defer js.Close()
	_ = js.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := protodelim.MarshalTo(js, &pb.JoinRequest{Invite: si, Name: "mallory"}); err != nil {
		t.Fatal(err)
	}
	var resp pb.JoinResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(js), &resp); err != nil || !resp.Ok {
		t.Fatalf("join: %v %s", err, resp.Error)
	}
	return resp.Roster
}

// R2-GROUP-5, the other half: a member that was away when it was removed
// is no longer left alone when it comes back, so it must be told then.
// It is sent the roster in which it was removed as it connects, once,
// and not the roster held now: two members joined since, and what it
// receives names neither of them, not by ID, by name or by address. A
// second visit brings nothing. Both times it is closed like any peer in
// no group and its own roster streams are not answered.
func TestSecurityFix2_Roster_RemovedMemberThatWasAwayIsTold(t *testing.T) {
	a := newNode(t, "alice", 0, func(_ *config.Config, o *Options) { o.StrangerClose = 3 * time.Second })
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.GroupInvite(time.Hour, 5)
	if err != nil {
		t.Fatal(err)
	}
	g := a.Groups.First()
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}
	key, _, err := crypto.GenerateEd25519Key(nil)
	if err != nil {
		t.Fatal(err)
	}
	first := rev2GroupHost(t, key)
	fix2RosterJoin(t, a, first, tok)
	// The pass after the join is over. (A pass that still has this peer
	// on its list when the peer is removed counts it as told when it
	// tries to send, also when that fails: the peer is then a peer in no
	// group and nothing more. That is as it was, and not what is tested.)
	time.Sleep(time.Second)
	_ = first.Close()
	// Away, and no closing connection of it left: a pass after a change
	// goes over every peer the network still lists.
	waitFor(t, "the member is away", func() bool { return len(a.Host.H.Network().ConnsToPeer(first.ID())) == 0 })
	if err := a.Node.GroupRemove(g.ID(), first.ID().String()); err != nil {
		t.Fatal(err)
	}
	removedAt := g.Version()
	// Two members join after the removal.
	carol := newNode(t, "carol-who-came-later", 0)
	dave := newNode(t, "dave-who-came-later", 0)
	join(t, a, carol)
	join(t, a, dave)
	waitFor(t, "the new members are in the roster", func() bool { return g.IsMember(carol.ID.ID) && g.IsMember(dave.ID.ID) })
	time.Sleep(time.Second) // the passes after these changes are over
	if _, _, err := a.GroupInvite(time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // "an invite is open" is read at most once a second
	// What must not reach the removed member, as text in the bytes.
	var secret []string
	for _, n := range []*testNode{carol, dave} {
		secret = append(secret, n.ID.ID.String(), g.MemberName(n.ID.ID))
		secret = append(secret, g.MemberAddrs(n.ID.ID)...)
	}
	if len(secret) < 6 || secret[1] != "carol-who-came-later" {
		t.Fatalf("the roster does not hold the new members' names and addresses as expected: %q", secret)
	}

	var told, wrong, answered atomic.Int32
	visit := func() {
		back := rev2GroupHost(t, key)
		back.SetStreamHandler(reviewP2PPID(a, "roster"), func(s network.Stream) {
			defer s.Close()
			_ = s.SetDeadline(time.Now().Add(5 * time.Second))
			rd := bufio.NewReader(s)
			size, err := binary.ReadUvarint(rd)
			if err != nil || size > 4<<20 {
				return
			}
			raw := make([]byte, size)
			if _, err := io.ReadFull(rd, raw); err != nil {
				return
			}
			for _, text := range secret {
				if bytes.Contains(raw, []byte(text)) {
					wrong.Add(1)
					t.Errorf("what the removed member was sent holds %q of a member that joined after it was removed", text)
				}
			}
			var in pb.RosterSync
			var r pb.Roster
			if proto.Unmarshal(raw, &in) != nil || in.Roster == nil || proto.Unmarshal(in.Roster.Roster, &r) != nil || r.GroupId != g.ID() {
				return
			}
			if _, err := group.VerifyRoster(in.Roster); err != nil {
				t.Errorf("the roster sent to the removed member is not valid: %v", err)
			}
			// The roster in which it was removed: the owner alone.
			if r.Version != removedAt || len(r.Members) != 1 || r.Members[0].PeerId != a.ID.ID.String() {
				wrong.Add(1)
				t.Errorf("the removed member was sent version %d with %d members; it was removed in version %d, which names the owner alone", r.Version, len(r.Members), removedAt)
			}
			_, _ = protodelim.MarshalTo(s, &pb.RosterSync{})
			told.Add(1)
		})
		if err := back.Connect(ctxT(t), owner); err != nil {
			t.Fatalf("connect: %v", err)
		}
		waitFor(t, "the owner sees the connection", func() bool { return a.Host.H.Network().Connectedness(back.ID()) == network.Connected })
		came := time.Now()
		// A peer in no group: its own roster streams are not answered,
		// and it is closed when its time is over.
		for a.Host.H.Network().Connectedness(back.ID()) == network.Connected {
			if s, err := back.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster")); err == nil {
				_ = s.SetDeadline(time.Now().Add(2 * time.Second))
				if _, err := protodelim.MarshalTo(s, &pb.RosterSync{GroupId: g.ID(), Version: 1}); err == nil {
					var in pb.RosterSync
					if protodelim.UnmarshalFrom(bufio.NewReader(s), &in) == nil {
						answered.Add(1)
					}
				}
				_ = s.Reset()
			}
			if time.Since(came) > 10*time.Second {
				t.Fatal("the removed member was not closed (a peer in no group has 3 s)")
			}
			time.Sleep(300 * time.Millisecond)
		}
		_ = back.Close()
	}
	visit()
	if told.Load() != 1 || wrong.Load() != 0 {
		t.Fatalf("the member that was removed while it was away was sent %d rosters when it came back (%d wrong), want the one in which it was removed", told.Load(), wrong.Load())
	}
	time.Sleep(300 * time.Millisecond)
	visit()
	if told.Load() != 1 {
		t.Fatalf("it was sent a roster again on its second visit (%d in all)", told.Load())
	}
	if answered.Load() != 0 {
		t.Fatalf("%d roster streams of the removed member were answered", answered.Load())
	}
}

// The second review's "to check" about toldBy. A node answers, for a
// minute, the roster streams of the peer whose roster has just taken it
// out of a group (rosterPeer), so that an owner that closes a group gets
// its answers. The peer was noted before the roster was applied: any
// roster the owner signed that does not name this node did it, also an
// old one that changes nothing here. A member that joined before this
// node holds such a roster. It sends it, is removed, and its roster
// streams are still read and answered; it can send the roster again on
// each of them, so the minute never ends.
func TestSecurityFix2_Roster_AnOldRosterDoesNotBuyRosterStreams(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0, func(_ *config.Config, o *Options) { o.StrangerClose = 5 * time.Second })
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.GroupInvite(time.Hour, 5)
	if err != nil {
		t.Fatal(err)
	}
	g := a.Groups.First()
	key, _, err := crypto.GenerateEd25519Key(nil)
	if err != nil {
		t.Fatal(err)
	}
	// Mallory joins first: the roster it gets names the owner and itself.
	m := rev2GroupHost(t, key)
	old := fix2RosterJoin(t, a, m, tok)
	// Bob joins after it, and has a group of its own with an open invite
	// (so a peer in no group can connect to it at all).
	join(t, a, b)
	bg := b.Groups.Get(g.ID())
	waitFor(t, "bob knows mallory", func() bool { return bg.IsMember(m.ID()) })
	own, err := b.Node.GroupCreate("bob's own", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Node.GroupInvite(own.ID(), time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	bob := peer.AddrInfo{ID: b.ID.ID, Addrs: b.Host.H.Addrs()}
	// push sends the old roster to bob and reports whether the stream
	// was answered.
	push := func(h host.Host) bool {
		s, err := h.NewStream(ctxT(t), b.ID.ID, reviewP2PPID(b, "roster"))
		if err != nil {
			return false
		}
		defer s.Reset()
		_ = s.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := protodelim.MarshalTo(s, &pb.RosterSync{Roster: old}); err != nil {
			return false
		}
		var in pb.RosterSync
		return (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(s), &in) == nil
	}
	if err := m.Connect(ctxT(t), bob); err != nil {
		t.Fatalf("mallory, a member, cannot connect to bob: %v", err)
	}
	if !push(m) {
		t.Fatal("a member's roster stream was not answered: the test does not test what it is for")
	}
	if !bg.IsMember(b.ID.ID) || bg.Version() < 3 {
		t.Fatalf("the old roster changed bob's group (version %d)", bg.Version())
	}
	// Mallory is removed. Bob learns it and closes the connection.
	if err := a.Node.GroupRemove(g.ID(), m.ID().String()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob learns of the removal", func() bool { return !bg.IsMember(m.ID()) })
	waitFor(t, "bob closes mallory", func() bool { return len(b.Host.H.Network().ConnsToPeer(m.ID())) == 0 })
	_ = m.Close()
	time.Sleep(1100 * time.Millisecond) // "an invite is open" is read at most once a second

	// It comes back, a peer in no group, let in because of bob's invite.
	back := rev2GroupHost(t, key)
	if err := back.Connect(ctxT(t), bob); err != nil {
		t.Fatalf("connect: %v", err)
	}
	answered := 0
	for i := 0; i < 4; i++ {
		if push(back) {
			answered++
		}
		time.Sleep(200 * time.Millisecond)
	}
	if answered > 0 {
		t.Fatalf("%d of 4 roster streams of a removed member were read and answered, because it had sent an old roster that does not name this node", answered)
	}
}

// R2-GROUP-2 and R2-GROUP-3 must not cost an honest user anything: a
// node whose join was refused (the invite was used up) is closed and
// remembered, and joins with a good invite when it tries again; a member
// that asks with a bad invite keeps its connection.
func TestSecurityFix2_Roster_ARefusedJoinCanBeTriedAgain(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	used, _, err := a.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.GroupJoin(ctxT(t), used); err != nil {
		t.Fatal(err)
	}
	good, _, err := a.GroupInvite(time.Hour, 5) // an invite is open: bob can connect
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // "an invite is open" is read at most once a second
	if err := b.GroupJoin(ctxT(t), used); err == nil {
		t.Fatal("a used invite was taken")
	} else {
		t.Logf("the first try: %v", err)
	}
	waitFor(t, "the owner closes the refused peer", func() bool { return len(a.Host.H.Network().ConnsToPeer(b.ID.ID)) == 0 })
	waitFor(t, "bob sees it", func() bool { return b.Host.H.Network().Connectedness(a.ID.ID) != network.Connected })
	if err := b.GroupJoin(ctxT(t), good); err != nil {
		t.Fatalf("the second try, with a good invite, within a minute of the refusal: %v", err)
	}
	g := a.Groups.First()
	if !g.IsMember(b.ID.ID) {
		t.Fatal("bob is not a member")
	}
	// A member that asks with no invite is refused and stays. (Its own
	// node would not send such a request: the stream is opened by hand.)
	st, err := c.Host.H.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "join"))
	if err != nil {
		t.Fatal(err)
	}
	_ = st.SetDeadline(time.Now().Add(5 * time.Second))
	var resp pb.JoinResponse
	if _, err := protodelim.MarshalTo(st, &pb.JoinRequest{Name: "carol"}); err != nil {
		t.Fatal(err)
	}
	if err := protodelim.UnmarshalFrom(bufio.NewReader(st), &resp); err != nil || resp.Ok || resp.Error == "" {
		t.Fatalf("a member's join request with no invite: %v, ok=%v", err, resp.Ok)
	}
	_ = st.Close()
	time.Sleep(time.Second) // past the half second after a refusal
	if a.Host.H.Network().Connectedness(c.ID.ID) != network.Connected || !g.IsMember(c.ID.ID) {
		t.Fatal("a member was closed because its join request was refused")
	}
}
