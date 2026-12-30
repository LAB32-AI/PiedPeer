package node

import (
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/util"
	"github.com/multiformats/go-varint"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// rev2RelaySlowConnect asks the relay for a connection to dest the slow
// way: the first byte of the request (its length) at once, the rest after
// wait. It returns the stream when the relay answered OK.
func rev2RelaySlowConnect(t *testing.T, s network.Stream, dest []byte, wait time.Duration) (ok bool, st pbv2.Status) {
	t.Helper()
	body, err := proto.Marshal(&pbv2.HopMessage{Type: pbv2.HopMessage_CONNECT.Enum(), Peer: &pbv2.Peer{Id: dest}})
	if err != nil {
		t.Error(err)
		return false, 0
	}
	raw := append(varint.ToUvarint(uint64(len(body))), body...)
	if _, err := s.Write(raw[:1]); err != nil {
		return false, pbv2.Status_CONNECTION_FAILED
	}
	time.Sleep(wait)
	if _, err := s.Write(raw[1:]); err != nil {
		return false, pbv2.Status_CONNECTION_FAILED
	}
	_ = s.SetReadDeadline(time.Now().Add(30 * time.Second))
	var resp pbv2.HopMessage
	rd := util.NewDelimitedReader(s, 4096)
	defer rd.Close()
	if err := rd.ReadMsg(&resp); err != nil {
		return false, pbv2.Status_CONNECTION_FAILED
	}
	_ = s.SetReadDeadline(time.Time{})
	return resp.GetStatus() == pbv2.Status_OK, resp.GetStatus()
}

// Finding S6 after its fix: sources on no member list share 8 relayed
// connections to one destination, 2 for one address (relaybudget.go).
//
// The relay reads the stranger's request itself, with a deadline of one
// minute, and counts it when it is a CONNECT. When that read fails it hands
// the stream to the library uncounted ("the library answers it; nothing to
// count"). But the library starts a new minute, and reads what the relay
// has read plus what comes next. A stranger that sends the first byte of
// its request, waits until the relay's own read has timed out and then
// sends the rest gets a relayed connection that is counted nowhere: not
// against the 8, not against the 2 of its address, and it is never the one
// that is ended to make room.
func TestSecurityReview2_Relay_SlowRequestIsNotCounted(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	rs, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the relay to serve alice", func() bool { return rs.Serves(alice.ID.ID) })
	// Until alice holds her slot the relay answers NO_RESERVATION.
	probe, probeRelay := reviewRelayStranger(t, relayAddrs)
	waitLong(t, "alice to hold her slot on the relay", func() bool {
		s, _ := reviewRelayHopConnect(ctxT(t), probe, probeRelay, alice.ID.ID)
		if s != nil {
			_ = s.Reset()
		}
		return s != nil
	})
	_ = probe.Close()
	waitFor(t, "the probe to be forgotten", func() bool { return rs.UnlistedTo(alice.ID.ID) == 0 })

	// One stranger, one connection to the relay: one source address.
	stranger, relayID := reviewRelayStranger(t, relayAddrs)
	// More than the relay lets one peer have at all (max_circuits_per_peer,
	// 128): what is not refused by the budget is refused by that limit.
	const n = 160
	var got atomic.Int64
	var mu sync.Mutex
	var held []network.Stream
	seen := map[pbv2.Status]int{}
	var wg sync.WaitGroup
	for range n {
		s, err := stranger.NewStream(ctxT(t), relayID, circuitproto.ProtoIDv2Hop)
		if err != nil {
			t.Fatalf("stranger could not open a stream to the relay: %v", err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, st := rev2RelaySlowConnect(t, s, []byte(alice.ID.ID), relay.StreamTimeout+3*time.Second)
			mu.Lock()
			defer mu.Unlock()
			seen[st]++
			if ok {
				got.Add(1)
				held = append(held, s)
			} else {
				_ = s.Reset()
			}
		}()
	}
	wg.Wait()
	counted := rs.UnlistedTo(alice.ID.ID)
	// What finding S6 was about: somebody else on no list (a person with
	// an invite) asks for a connection to alice now.
	invited, invitedRelay := reviewRelayStranger(t, relayAddrs)
	is, ist := reviewRelayHopConnect(ctxT(t), invited, invitedRelay, alice.ID.ID)
	if is != nil {
		_ = is.Reset()
	}
	for _, s := range held {
		_ = s.Reset()
	}
	if got.Load() > p2p.UnlistedPerAddr {
		t.Fatalf("one stranger under one address got %d relayed connections to alice at the same moment by sending each request in two parts, %v apart (answers: %v); the relay counted %d of them. One address may hold %d, all sources on no list together %d. Another source on no list that then asked for a connection to alice was answered %v",
			got.Load(), relay.StreamTimeout+3*time.Second, seen, counted, p2p.UnlistedPerAddr, p2p.UnlistedPerDest, ist)
	}
}

// Section 4 of the first review, "a member list never outlasts a later one
// assumes the owner's clock never goes back" (relayserver.go, dropExpired).
//
// The owner's clock is 9 days ahead when version 5 is signed (a list may
// expire up to 40 days ahead, so the relay took it when this was written;
// now it refuses a list signed ahead of its clock). The clock is set
// right, the owner removes a member and signs version 6, which expires 30
// days from the right time: 9 days before version 5. The owner's node is
// then away (nobody else can sign a fresh list). One hour after version 6
// expired the relay forgets the group, and the removed member shows
// version 5, which is still current and names it.
func TestSecurityReview2_Relay_OlderListOutlastsANewerOne(t *testing.T) {
	dir := t.TempDir()
	owner, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	removed, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gid, err := group.NewID(owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	rid, _ := identity.LoadOrCreate(t.TempDir())
	rs, err := p2p.NewRelay(rid, p2p.RelayOptions{Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{owner.ID.String()}, Now: func() time.Time { return now }, MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 16 << 20}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rs.Close() })
	list := func(version uint64, signedAt time.Time, members ...string) *pb.SignedMemberList {
		raw, _ := proto.Marshal(&pb.MemberList{GroupId: gid, Version: version, MemberIds: members,
			IssuedUnix: signedAt.Unix(), ExpiresUnix: signedAt.Add(group.MemberListValid).Unix()})
		sig, err := owner.Sign(app.Name+"/member-list/v1\n", raw)
		if err != nil {
			t.Fatal(err)
		}
		return &pb.SignedMemberList{List: raw, Signature: sig}
	}
	v5 := list(5, now.Add(9*24*time.Hour), owner.ID.String(), removed.ID.String()) // the owner's clock is 9 days ahead
	// Until 2026-12-28 this test expected the relay to take version 5
	// here. A relay no longer takes a list signed ahead of its own clock
	// (group.MemberListCurrent), so the member is not served by it even
	// now. What the test is about is unchanged below: version 5 is not
	// taken after version 6 has expired either.
	if err := rs.Present(removed.ID, v5); err == nil || rs.Serves(removed.ID) {
		t.Fatalf("a list signed 9 days ahead of the relay's clock was taken (err=%v)", err)
	}
	v6 := list(6, now, owner.ID.String()) // the clock is right again; the member is removed
	if err := rs.Present(owner.ID, v6); err != nil || rs.Serves(removed.ID) {
		t.Fatalf("version 6: err=%v, removed member still served=%v", err, rs.Serves(removed.ID))
	}
	if rs.Present(removed.ID, v5) == nil || rs.Serves(removed.ID) {
		t.Fatal("version 5 was taken after version 6")
	}
	// The owner's node is away. Version 6 expires; an hour and a bit later:
	now = now.Add(group.MemberListValid + 2*time.Hour)
	if err := rs.Present(removed.ID, v5); err == nil || rs.Serves(removed.ID) {
		t.Fatalf("a removed member showed the list of version 5 after the list of version 6 (which removed it) had expired, and the relay serves it again (err=%v, served=%v); version 5 stays good for 9 more days",
			err, rs.Serves(removed.ID))
	}
}
