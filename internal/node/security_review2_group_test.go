package node

// Second security review (after the fixes), area GROUP: rosters, joining,
// invites, links.

import (
	"bufio"
	"runtime"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// rev2GroupSplitDelta returns the bytes of one RosterSync of about total
// bytes whose field "delta" is given many times, each time with at most
// group.MaxMembers empty "added" entries. Decoding puts the parts
// together into one RosterDelta (protobuf: a message field given several
// times is merged, its repeated fields are joined).
func rev2GroupSplitDelta(total int) (msg []byte, entries int) {
	var part []byte
	for i := 0; i < group.MaxMembers; i++ {
		part = protowire.AppendTag(part, 5, protowire.BytesType) // RosterDelta.added
		part = protowire.AppendBytes(part, nil)
	}
	for len(msg)+len(part)+8 < total {
		msg = protowire.AppendTag(msg, 6, protowire.BytesType) // RosterSync.delta
		msg = protowire.AppendBytes(msg, part)
		entries += group.MaxMembers
	}
	return msg, entries
}

// R2-GROUP-1 (S3 not closed for a delta). group.CheckSync counts the
// entries of each "delta" field of a RosterSync by itself. A member sends
// the field 255 times with 4,096 empty entries each: every part passes
// the count, and decoding joins them into one delta of a million entries.
// The test is TestSecurityReview_Group_DeltaEntriesAreCountedBeforeDecoding
// with the entries split up; its limit (16 times the bytes sent) is kept.
func TestSecurityReview2_Group_DeltaGivenInPartsIsNotCounted(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	g := a.Groups.First()
	msg, entries := rev2GroupSplitDelta(group.MaxRosterBytes)
	// Before the repair the test stopped here if the count refused the
	// message: it was written to show that the count let it through. The
	// count now refuses it, which is the repair; what is sent and the
	// limit on what it may cost are as they were.
	if err := group.CheckSync(msg); err != nil {
		t.Logf("the count refuses the message: %v", err)
	}
	wire := append(protowire.AppendVarint(nil, uint64(len(msg))), msg...)

	const times = 6
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	sent := 0
	for i := 0; i < times; i++ {
		s, err := b.Host.H.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster"))
		if err != nil {
			t.Fatal(err)
		}
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		rd := bufio.NewReader(s)
		if _, err := protodelim.MarshalTo(s, &pb.RosterSync{GroupId: g.ID(), Version: g.Version() + 1, DeltaOk: true}); err != nil {
			t.Fatal(err)
		}
		var in pb.RosterSync
		if err := protodelim.UnmarshalFrom(rd, &in); err != nil || in.Version != g.Version() {
			t.Fatalf("the first answer: %v", err)
		}
		n, _ := s.Write(wire)
		sent += n
		in.Reset()
		err = protodelim.UnmarshalFrom(rd, &in)
		t.Logf("stream %d: answer to a delta of %d entries in parts: need_full=%v err=%v", i, entries, in.NeedFull, err)
		_ = s.Reset()
	}
	time.Sleep(500 * time.Millisecond)
	runtime.ReadMemStats(&after)
	got := after.TotalAlloc - before.TotalAlloc
	t.Logf("a member sent %d bytes of deltas on %d roster streams; this process allocated %d bytes meanwhile, %.1f times as much",
		sent, times, got, float64(got)/float64(max(sent, 1)))
	if limit := uint64(16 * sent); sent < len(wire) || got > limit {
		t.Fatalf("%d bytes of deltas cost %d bytes of memory allocations, more than %d", sent, got, limit)
	}
}

// R2-GROUP-2 (S5 reduced, not closed). A peer in no group has the time of
// a join request (here 5 s), and 3 s when it was closed for not joining
// and comes back within a minute. A peer that opens a join stream just
// before its time is over and sends nothing is spared by closeStranger
// (a join "in flight"), stays for the 15 s the join stream may take, is
// then closed by handleJoin, which does not remember it, and so has the
// whole time again when it comes back.
func TestSecurityReview2_P2P_StrangerWithAnEmptyJoinStream(t *testing.T) {
	const strangerClose = 5 * time.Second
	a := newNode(t, "alice", 0, func(_ *config.Config, o *Options) { o.StrangerClose = strangerClose })
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.GroupInvite(time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}
	stay := func(h host.Host, joinAfter time.Duration) time.Duration {
		t.Helper()
		if err := h.Connect(ctxT(t), owner); err != nil {
			t.Fatalf("connect: %v", err)
		}
		came := time.Now()
		opened := joinAfter <= 0
		for a.Host.H.Network().Connectedness(h.ID()) == network.Connected {
			if !opened && time.Since(came) >= joinAfter {
				opened = true
				s, err := h.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "join"))
				if err != nil {
					t.Fatalf("join stream: %v", err)
				}
				// One byte: the length of a message that never comes.
				// (A stream is agreed lazily; without a write the other
				// side would not see it.)
				if _, err := s.Write([]byte{0x10}); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if time.Since(came) > 40*time.Second {
				t.Fatal("the peer was not closed")
			}
			time.Sleep(50 * time.Millisecond)
		}
		return time.Since(came)
	}
	s := reviewP2PStranger(t)
	first := stay(s, strangerClose-time.Second)
	time.Sleep(300 * time.Millisecond) // the stranger's side notices the close
	second := stay(s, 0)
	t.Logf("a peer with no invite that opened an empty join stream after %s stayed %s (a peer in no group has %s); when it came back it stayed %s (a peer that comes back has 3 s)",
		strangerClose-time.Second, first.Round(100*time.Millisecond), strangerClose, second.Round(100*time.Millisecond))
	if first > strangerClose+3*time.Second {
		t.Errorf("the first stay was %s, want about %s", first.Round(100*time.Millisecond), strangerClose)
	}
	if second > 4*time.Second {
		t.Errorf("the peer that came back stayed %s, want about 3 s", second.Round(100*time.Millisecond))
	}
}

// R2-GROUP-3 (section 4: "every refused join writes a warning line").
// handleJoin writes one line at level Warn for every refused join
// (protocols.go, "join refused") and closes the peer half a second after
// the first refusal; until then it reads and refuses more requests, and
// the peer may come back at once: a refused join is not remembered
// (closeStranger's table is for peers that did not ask at all). The test
// counts the refusals one peer with no invite gets in five seconds while
// an invite is open; each one is a line in the owner's log.
func TestSecurityReview2_P2P_RefusedJoinsWriteLogLines(t *testing.T) {
	a := newNode(t, "alice", 0) // production timing
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.GroupInvite(time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}
	s := reviewP2PStranger(t)
	const length = 5 * time.Second
	refused, connects := 0, 0
	for start := time.Now(); time.Since(start) < length; {
		if s.Network().Connectedness(a.ID.ID) != network.Connected {
			if err := s.Connect(ctxT(t), owner); err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			connects++
		}
		st, err := s.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "join"))
		if err != nil {
			continue
		}
		_ = st.SetDeadline(time.Now().Add(2 * time.Second))
		// A join request without an invite.
		if _, err := protodelim.MarshalTo(st, &pb.JoinRequest{Name: "x"}); err == nil {
			var resp pb.JoinResponse
			if protodelim.UnmarshalFrom(bufio.NewReader(st), &resp) == nil && !resp.Ok && resp.Error != "" {
				refused++
			}
		}
		_ = st.Reset()
	}
	perSec := float64(refused) / length.Seconds()
	t.Logf("one peer with no invite was refused %d joins in %s over %d connections: %.0f lines a second in the owner's log", refused, length, connects, perSec)
	if perSec > 10 {
		t.Fatalf("a peer with no invite makes the owner write %.0f log lines a second", perSec)
	}
}

// rev2GroupHost starts a plain libp2p host with the given key.
func rev2GroupHost(t *testing.T, key crypto.PrivKey) host.Host {
	t.Helper()
	h, err := libp2p.New(libp2p.Identity(key), libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

// R2-GROUP-5 (S5 not closed for a removed member). A member that is not
// connected to a node when it is removed stays in that node's list of
// peers "yet to be sent the roster that removes them" (Group.departed)
// until some later change of a group. closeStranger leaves such a peer
// alone and rosterPeer lets its roster streams in. So the removed member
// connects while an invite is open, is not closed when the time of a join
// request is over, and its roster streams are read and answered. In a
// group above 32 members most members are not connected to the owner.
func TestSecurityReview2_P2P_RemovedMemberThatWasAwayIsNotClosed(t *testing.T) {
	const strangerClose = 3 * time.Second
	a := newNode(t, "alice", 0, func(_ *config.Config, o *Options) { o.StrangerClose = strangerClose })
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.GroupInvite(time.Hour, 5) // stays open
	if err != nil {
		t.Fatal(err)
	}
	g := a.Groups.First()
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}
	key, _, err := crypto.GenerateEd25519Key(nil)
	if err != nil {
		t.Fatal(err)
	}
	// The member joins and goes away.
	first := rev2GroupHost(t, key)
	if err := first.Connect(ctxT(t), owner); err != nil {
		t.Fatal(err)
	}
	si, _, err := group.ParseInvite(tok)
	if err != nil {
		t.Fatal(err)
	}
	js, err := first.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "join"))
	if err != nil {
		t.Fatal(err)
	}
	_ = js.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := protodelim.MarshalTo(js, &pb.JoinRequest{Invite: si, Name: "mallory"}); err != nil {
		t.Fatal(err)
	}
	var resp pb.JoinResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(js), &resp); err != nil || !resp.Ok {
		t.Fatalf("join: %v", err)
	}
	if !g.IsMember(first.ID()) {
		t.Fatal("not a member")
	}
	_ = first.Close()
	waitFor(t, "the member is away", func() bool { return a.Host.H.Network().Connectedness(first.ID()) != network.Connected })
	// It is removed while it is away.
	if err := a.Node.GroupRemove(g.ID(), first.ID().String()); err != nil {
		t.Fatal(err)
	}
	if g.IsMember(first.ID()) {
		t.Fatal("still a member")
	}
	time.Sleep(time.Second) // the pass after the removal is over
	// Removing a member revokes the invite it came with. The owner makes
	// a new one for somebody else: strangers are let in again.
	if _, _, err := a.GroupInvite(time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // "an invite is open" is read at most once a second

	// It comes back with the same key. It is in no group.
	back := rev2GroupHost(t, key)
	if err := back.Connect(ctxT(t), owner); err != nil {
		t.Fatalf("connect: %v", err)
	}
	came := time.Now()
	answered, streams := 0, 0
	for a.Host.H.Network().Connectedness(back.ID()) == network.Connected && time.Since(came) < 30*time.Second { // past the regular round of 20 s
		if s, err := back.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster")); err == nil {
			streams++
			_ = s.SetDeadline(time.Now().Add(2 * time.Second))
			if _, err := protodelim.MarshalTo(s, &pb.RosterSync{GroupId: g.ID(), Version: 1}); err == nil {
				var in pb.RosterSync
				if protodelim.UnmarshalFrom(bufio.NewReader(s), &in) == nil {
					answered++
					if in.Roster != nil || in.Delta != nil || in.Version != 0 {
						t.Errorf("the removed member was told something about the group")
					}
				}
			}
			_ = s.Reset()
		}
		time.Sleep(500 * time.Millisecond)
	}
	stayed := time.Since(came)
	t.Logf("a removed member that was away when it was removed stayed connected for %s (a peer in no group has %s); %d of its %d roster streams were read and answered",
		stayed.Round(100*time.Millisecond), strangerClose, answered, streams)
	if stayed > strangerClose+3*time.Second {
		t.Errorf("the removed member was still connected after %s, want about %s", stayed.Round(100*time.Millisecond), strangerClose)
	}
	if answered > 0 {
		t.Errorf("%d roster streams of a peer that is in no group were read and answered", answered)
	}
}
