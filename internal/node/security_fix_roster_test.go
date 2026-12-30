package node

// Tests added while the findings of docs/SECURITY-REVIEW.md about rosters
// were fixed (S3, S5, S9).

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fixRosterSelfSigned is a roster of a group that its signer made up: the
// group ID names the signer as the owner, so the signature is valid. It
// has the owner and one more member whose entry is as many empty
// addresses as fit in a roster: about a million strings once decoded.
func fixRosterSelfSigned(t *testing.T, id *identity.Identity) *pb.RosterSync {
	t.Helper()
	entry := func(peerID string, addrs int) []byte {
		e := protowire.AppendTag(nil, 1, protowire.BytesType)
		e = protowire.AppendString(e, peerID)
		for i := 0; i < addrs; i++ {
			e = protowire.AppendTag(e, 3, protowire.BytesType)
			e = protowire.AppendBytes(e, nil)
		}
		return e
	}
	other, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw := protowire.AppendTag(nil, 1, protowire.BytesType)
	raw = protowire.AppendString(raw, id.ID.String()+".0123456789abcdef")
	raw = protowire.AppendTag(raw, 3, protowire.VarintType)
	raw = protowire.AppendVarint(raw, 7)
	raw = protowire.AppendTag(raw, 4, protowire.BytesType)
	raw = protowire.AppendBytes(raw, entry(id.ID.String(), 0))
	raw = protowire.AppendTag(raw, 4, protowire.BytesType)
	raw = protowire.AppendBytes(raw, entry(other.ID.String(), (group.MaxRosterBytes-len(raw)-256)/2))
	if len(raw) > group.MaxRosterBytes {
		t.Fatalf("the roster has %d bytes", len(raw))
	}
	sig, err := id.Sign(app.Name+"/roster/v1\n", raw)
	if err != nil {
		t.Fatal(err)
	}
	return &pb.RosterSync{Roster: &pb.SignedRoster{Roster: raw, Signature: sig}}
}

// fixRosterPush sends msg on times roster streams from h to a node, one
// after the other, and returns the bytes sent, the streams that were
// answered, and what this process allocated meanwhile.
func fixRosterPush(t *testing.T, h host.Host, to *testNode, msg *pb.RosterSync, times int) (sent, answered int, allocated uint64) {
	t.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < times; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		s, err := h.NewStream(ctx, to.ID.ID, reviewP2PPID(to, "roster"))
		cancel()
		if err != nil {
			t.Logf("stream %d refused: %v", i, err)
			break
		}
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		n, err := protodelim.MarshalTo(s, msg)
		sent += n
		if err == nil {
			var in pb.RosterSync
			if (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(bufio.NewReader(s), &in) == nil {
				answered++
			}
		}
		_ = s.Close()
	}
	time.Sleep(time.Second) // the node acts on a roster after it answered
	runtime.ReadMemStats(&after)
	return sent, answered, after.TotalAlloc - before.TotalAlloc
}

// S3, a roster signed by its sender. The owner's key is named by the group
// ID inside the roster, so anyone can make a key, call a group its own and
// sign 2 MiB for it: the signature is valid. Such a roster is refused
// because this node has nothing to do with that group, before the
// signature is checked and before anything is decoded. Sent by a stranger
// while an invite is open, and by a member.
func TestSecurityReview_Group_SelfSignedRosterOfAMadeUpGroup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	if _, _, err := a.GroupInvite(time.Hour, 1); err != nil { // the stranger never sees this token
		t.Fatal(err)
	}
	sid, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stranger, err := libp2p.New(libp2p.Identity(sid.Priv), libp2p.NoListenAddrs, libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stranger.Close() })
	if err := stranger.Connect(ctxT(t), peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}); err != nil {
		t.Fatal(err)
	}
	const times = 6
	for _, c := range []struct {
		who        string
		h          host.Host
		id         *identity.Identity
		mustAnswer bool
	}{
		{"a stranger", stranger, sid, false},
		{"a member", b.Host.H, b.ID, true},
	} {
		sent, answered, got := fixRosterPush(t, c.h, a, fixRosterSelfSigned(t, c.id), times)
		t.Logf("%s sent %d bytes on %d roster streams (%d answered); this process allocated %d bytes meanwhile, %.1f times as much",
			c.who, sent, times, answered, got, float64(got)/float64(max(sent, 1)))
		if c.mustAnswer && answered != times {
			t.Fatalf("%s: %d of %d roster streams were answered, nothing was measured", c.who, answered, times)
		}
		// The bound of TestSecurityReview_Group_StrangerSendsUnsignedRosters.
		if !c.mustAnswer && answered != 0 {
			// A stream of a peer that is in no group is reset unread (S5).
			t.Fatalf("%d roster streams of %s were answered", answered, c.who)
		}
		if limit := uint64(16 * max(sent, 1<<20)); got > limit {
			t.Fatalf("%d bytes from %s cost %d bytes of memory allocations, more than %d", sent, c.who, got, limit)
		}
	}
	if n := len(a.Groups.All()); n != 1 {
		t.Fatalf("alice is in %d groups", n)
	}
	if n := len(a.Groups.Peers()); n != 1 {
		t.Fatalf("the group has %d other members", n)
	}
}

// fixRosterStreamsOn counts the streams of one protocol that a libp2p
// host holds with a peer.
func fixRosterStreamsOn(h host.Host, p peer.ID, pid protocol.ID) (n int) {
	for _, c := range h.Network().ConnsToPeer(p) {
		for _, s := range c.GetStreams() {
			if s.Protocol() == pid {
				n++
			}
		}
	}
	return n
}

// S4, the second half: one peer holds only so many streams of each
// protocol open towards a node, and two relay-auth streams towards a
// relay. The peer here has no limits of its own; it opens 100 streams of
// each protocol, says on each that a long message follows, and waits.
func TestSecurityReview_P2P_StreamsOfOnePeerAreLimited(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	for name, limit := range map[string]int{"roster": 16, "infer": 64, "caps": 64, "manifest": 16, "weights": 32, "notes": 8, "notes-sync": 8} {
		pid := reviewP2PPID(a, name)
		open, _ := reviewP2PClaim(t, b.Host.H, a.ID.ID, pid, 60<<10, 1024, 100)
		time.Sleep(500 * time.Millisecond)
		got := fixRosterStreamsOn(a.Host.H, b.ID.ID, pid)
		t.Logf("%-10s: the member opened %d streams, the node holds %d (limit %d)", name, len(open), got, limit)
		if got > limit {
			t.Errorf("%s: the node holds %d streams of one member, more than %d", name, got, limit)
		}
		if got < limit/2 {
			t.Errorf("%s: the node holds %d streams of one member; %d are allowed", name, got, limit)
		}
		for _, s := range open {
			_ = s.Reset()
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !a.Host.Connected(b.ID.ID) {
		t.Fatal("the member was disconnected")
	}
	// The member is still served.
	if err := a.Host.SyncRoster(ctxT(t), b.ID.ID); err != nil {
		t.Fatalf("a roster exchange after the streams were closed: %v", err)
	}

	relay, relayAddrs := startRelayIn(t, t.TempDir(), a.ID.ID.String())
	stranger, relayID := reviewRelayStranger(t, relayAddrs)
	pid := protocol.ID("/" + config.Default().ProtocolPrefix + "/relay-auth/" + p2p.ProtocolVersion)
	open, _ := reviewP2PClaim(t, stranger, relayID, pid, 60<<10, 1024, 100)
	time.Sleep(500 * time.Millisecond)
	got := fixRosterStreamsOn(relay.H, stranger.ID(), pid)
	t.Logf("relay-auth: a stranger opened %d streams, the relay holds %d (limit 2)", len(open), got)
	if got > 2 || got == 0 {
		t.Errorf("the relay holds %d relay-auth streams of one peer, want 1 or 2", got)
	}
}

// S3, a delta. A member that says it holds a newer roster is read a
// delta from. Its entries were counted only after the message was
// decoded: 2 MiB of empty entries became a million objects (132 MB). They
// are counted before, and the stream ends.
func TestSecurityReview_Group_DeltaEntriesAreCountedBeforeDecoding(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	g := a.Groups.First()
	var d []byte
	for len(d) < group.MaxRosterBytes-64 {
		d = protowire.AppendTag(d, 5, protowire.BytesType) // RosterDelta.added
		d = protowire.AppendBytes(d, nil)
	}
	msg := protowire.AppendBytes(protowire.AppendTag(nil, 6, protowire.BytesType), d) // RosterSync.delta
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
		if err := protodelim.UnmarshalFrom(rd, &in); err == nil {
			t.Fatalf("a delta of %d entries was answered: %v", len(d)/2, &in)
		}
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

// S5 must not cut joins: 20 peers that join at the same moment, with the
// timing of a real node, are all members afterwards. Every join changes
// the group and starts a pass over the connections, and each peer is a
// stranger with its own timer until its request is accepted.
func TestSecurityReview_P2P_TwentyJoinsAtOnce(t *testing.T) {
	a := newNode(t, "alice", 0) // production timing: StrangerClose = 0
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	const joiners = 20
	tok, _, err := a.GroupInvite(time.Hour, joiners)
	if err != nil {
		t.Fatal(err)
	}
	nodes := make([]*testNode, joiners)
	for i := range nodes {
		nodes[i] = newNode(t, fmt.Sprintf("n%02d", i), 0)
	}
	errs := make([]error, joiners)
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = n.GroupJoin(ctxT(t), tok)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("join %d: %v", i, err)
		}
	}
	g := a.Groups.First()
	if g.Size() != joiners+1 {
		t.Fatalf("the group has %d members, want %d", g.Size(), joiners+1)
	}
	// Every joiner ends up with the roster that names all of them, and
	// stays connected to the owner.
	waitFor(t, "every member holds the last roster", func() bool {
		for _, n := range nodes {
			if mg := n.Groups.Get(g.ID()); mg == nil || mg.Version() != g.Version() {
				return false
			}
		}
		return true
	})
	for i, n := range nodes {
		if !a.Host.Connected(n.ID.ID) {
			t.Errorf("member %d is not connected to the owner", i)
		}
	}
}

// S5: a peer that was closed because it did not ask to join and comes
// back has seconds, not the time of a join request again; with a join
// request it is still let in.
func TestSecurityReview_P2P_StrangerThatComesBack(t *testing.T) {
	a := newNode(t, "alice", 0, func(_ *config.Config, o *Options) { o.StrangerClose = 6 * time.Second })
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.GroupInvite(time.Hour, 5)
	if err != nil {
		t.Fatal(err)
	}
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}
	stay := func(h host.Host) time.Duration {
		t.Helper()
		if err := h.Connect(ctxT(t), owner); err != nil {
			t.Fatalf("connect: %v", err)
		}
		came := time.Now()
		for a.Host.H.Network().Connectedness(h.ID()) == network.Connected {
			if time.Since(came) > 30*time.Second {
				t.Fatal("the peer was not closed")
			}
			time.Sleep(50 * time.Millisecond)
		}
		return time.Since(came)
	}
	s := reviewP2PStranger(t)
	first := stay(s)
	time.Sleep(300 * time.Millisecond) // the stranger's side notices the close
	second := stay(s)
	t.Logf("a peer that never asks to join stayed %s, and %s when it came back", first.Round(100*time.Millisecond), second.Round(100*time.Millisecond))
	if first < 5*time.Second || first > 8*time.Second {
		t.Errorf("the first stay was %s, want about 6 s", first)
	}
	if second > 4*time.Second {
		t.Errorf("the peer that came back stayed %s, want about 3 s", second)
	}
	// A node that was closed the same way can still join.
	b := newNode(t, "bob", 0)
	if err := b.Host.H.Connect(ctxT(t), owner); err == nil {
		t.Log("bob connected without asking to join")
	}
	waitFor(t, "bob is closed", func() bool { return a.Host.H.Network().Connectedness(b.ID.ID) != network.Connected })
	if err := b.GroupJoin(ctxT(t), tok); err != nil {
		t.Fatalf("a peer that was closed before could not join: %v", err)
	}
}

// S9, first part. In a large group a roster reaches a member through its
// links only, and whoever holds one invite with enough uses can become
// every link of a member it chose. Here every link of a member is silent:
// none of them passes a roster on. The owner removes a member. The member
// with the silent links is not connected to the owner, and still learns
// of the removal within one interval of its exchange outside the links.
func TestSecurityReview_Group_SilentLinksDoNotHideARemoval(t *testing.T) {
	const every = 2 * time.Second
	large := func(_ *config.Config, o *Options) {
		o.ConnectAll = 4 // a group above 4 members counts as large
		o.IdleClose = time.Second
		o.RosterAsk = every
	}
	a := newNode(t, "alice", 0, large)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	const silent = 34
	tok, _, err := a.GroupInvite(time.Hour, silent)
	if err != nil {
		t.Fatal(err)
	}
	// Members that answer the roster protocol and never pass anything on.
	var links []*fixRosterLink
	for i := 0; i < silent; i++ {
		links = append(links, fixRosterNewLink(t, a, tok))
	}
	g := a.Groups.First()
	// A member that is not one of the owner's links: the owner would keep
	// a connection to it and tell it directly.
	var x *testNode
	for try := 0; try < 10 && x == nil; try++ {
		c := newNode(t, fmt.Sprintf("x%d", try), 0, large)
		// An invite of its own: removing a member revokes the invite it
		// came with.
		own, _, err := a.GroupInvite(time.Hour, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.GroupJoin(ctxT(t), own); err != nil {
			t.Fatal(err)
		}
		if g.Linked(a.ID.ID, c.ID.ID, 4) {
			if err := a.Node.GroupRemove(g.ID(), c.ID.ID.String()); err != nil {
				t.Fatal(err)
			}
			continue
		}
		x = c
	}
	if x == nil {
		t.Fatal("ten members in a row were links of the owner")
	}
	xg := x.Groups.Get(g.ID())
	if xg == nil || x.Host.AllLinked(xg) {
		t.Fatal("the group is not a large one for the member")
	}
	waitFor(t, "the member and the owner are no longer connected", func() bool {
		x.Host.ConnectMembers() // closes the connection of the join once it is idle
		return !a.Host.Connected(x.ID.ID) && !x.Host.Connected(a.ID.ID)
	})

	asks := x.Host.RosterAsks()
	removed := links[0].h.ID()
	if err := a.Node.GroupRemove(g.ID(), removed.String()); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	v := g.Version()
	for xg.Version() < v || xg.IsMember(removed) {
		// One interval is at most five quarters of the setting; the rest
		// is for the exchange itself on a busy machine.
		if time.Since(at) > every*5/4+3*time.Second {
			t.Fatalf("after %s the member still holds version %d (the owner: %d) and takes the removed member for a member: %v; it asked outside its links %d times",
				time.Since(at).Round(100*time.Millisecond), xg.Version(), v, xg.IsMember(removed), x.Host.RosterAsks()-asks)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("the member learned of the removal %s after it (interval %s), having asked outside its links %d times meanwhile",
		time.Since(at).Round(100*time.Millisecond), every, x.Host.RosterAsks()-asks)
	if x.Host.RosterAsks() == asks {
		t.Fatal("the member learned of the removal without asking outside its links: its links were not silent, the test did not test what it is for")
	}
}

// fixRosterFlood sends raw, the bytes of one message, on times streams of
// a protocol from one node to another and returns the bytes sent and what
// this process allocated meanwhile.
func fixRosterFlood(t *testing.T, from, to *testNode, name string, raw []byte, times int) (sent int, allocated uint64) {
	t.Helper()
	wire := append(protowire.AppendVarint(nil, uint64(len(raw))), raw...)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < times; i++ {
		s, err := from.Host.H.NewStream(ctxT(t), to.ID.ID, reviewP2PPID(to, name))
		if err != nil {
			t.Fatal(err)
		}
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		n, _ := s.Write(wire)
		sent += n
		if b, _ := io.ReadAll(io.LimitReader(s, 1<<20)); len(b) > 0 {
			t.Fatalf("%s: %d bytes were answered to a message that is not valid", name, len(b))
		}
		_ = s.Reset()
	}
	time.Sleep(300 * time.Millisecond)
	runtime.ReadMemStats(&after)
	return sent, after.TotalAlloc - before.TotalAlloc
}

// The messages about notes are counted before they are decoded. A member
// fills a sync request and a push with empty entries of their repeated
// fields, two bytes each, up to the size limit of each message. Decoded,
// such an entry is 24 to 190 bytes: before the fix a sync request of
// 1 MiB cost 65 MB and a push of 288 kB 20 MB (60 to 72 times), and the
// count was looked at after that.
func TestSecurityReview_Notes_EntriesAreCountedBeforeDecoding(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	flood := func(max int, path ...protowire.Number) []byte {
		var raw []byte
		for len(raw)+2 <= max-16 {
			raw = protowire.AppendBytes(protowire.AppendTag(raw, path[len(path)-1], protowire.BytesType), nil)
		}
		for i := len(path) - 2; i >= 0; i-- {
			raw = protowire.AppendBytes(protowire.AppendTag(nil, path[i], protowire.BytesType), raw)
		}
		return raw
	}
	const pushMax = p2p.MaxNotesPerPush*(p2p.MaxNoteBytes+64) + p2p.MaxNoteOffers*(p2p.NoteIDLen+2) + 4096
	const syncMax = p2p.MaxNoteHaves*(p2p.NoteIDLen+2) + 1024
	for _, c := range []struct {
		name, what string
		raw        []byte
	}{
		{"notes-sync", "NoteSyncRequest.have", flood(syncMax, 1)},
		{"notes-sync", "NoteSyncRequest.want", flood(syncMax, 8)},
		{"notes", "NotePush.notes", flood(pushMax, 1)},
		{"notes", "NotePush.offers", flood(pushMax, 2)},
		{"notes", "NotePush.offers.ids", flood(pushMax, 2, 2)},
	} {
		const times = 6
		sent, got := fixRosterFlood(t, b, a, c.name, c.raw, times)
		t.Logf("%s: a member sent %d bytes on %d streams; this process allocated %d bytes meanwhile, %.1f times as much",
			c.what, sent, times, got, float64(got)/float64(max(sent, 1)))
		if limit := uint64(16 * sent); sent < times*len(c.raw) || got > limit {
			t.Errorf("%s: %d bytes cost %d bytes of memory allocations, more than %d", c.what, sent, got, limit)
		}
	}
}
