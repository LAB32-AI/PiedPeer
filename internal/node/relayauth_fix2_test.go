package node

import (
	"bufio"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// A relay limited to listed groups lets one peer have two streams open for
// showing member lists (relayAuthStreams). A node shows its lists from
// several places: when it connects to the relay, and after every change
// of any group. In several groups that name the same relay those run at
// the same moment, and a list whose stream is refused is not shown again
// before the next change.
//
// Here the owner of six groups removes the same member from all of them
// at once. The relay must have all six new lists soon after: while it
// holds one old list it gives the removed member a slot.
func TestRelayGetsEveryListOfANodeInSeveralGroups(t *testing.T) {
	const groups, rounds = 6, 3
	alice := newNode(t, "alice", 0)
	rs, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	var gs []*group.Group
	for i := range groups {
		g, err := alice.Node.GroupCreate(fmt.Sprintf("group-%d", i), true)
		if err != nil {
			t.Fatal(err)
		}
		if err := alice.Node.GroupRelayAdd(g.ID(), relayAddrs); err != nil {
			t.Fatal(err)
		}
		gs = append(gs, g)
	}
	waitLong(t, "the relay to serve alice", func() bool { return rs.Serves(alice.ID.ID) })
	for round := range rounds {
		bob := newNode(t, fmt.Sprintf("bob-%d", round), 0)
		for _, g := range gs {
			joinGroup(t, alice, g, bob, true)
		}
		waitLong(t, "the relay to serve bob", func() bool { return rs.Serves(bob.ID.ID) })
		var wg sync.WaitGroup
		for _, g := range gs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := alice.Node.GroupRemove(g.ID(), bob.ID.ID.String()); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		waitLong(t, fmt.Sprintf("the relay to have the %d lists without the removed member (round %d)", groups, round),
			func() bool { return !rs.Serves(bob.ID.ID) })
	}
}

// fix2RelayAuthPeer stands in for a relay limited to listed groups: it
// takes member lists the way such a relay does, slowly (as over a real
// line), and refuses a third stream of one peer at a time like the
// relay's limit (relayAuthStreams).
type fix2RelayAuthPeer struct {
	h        host.Host
	from     peer.ID
	mu       sync.Mutex
	inFlight int
	most     int
	refused  int
	versions map[string]uint64 // the highest list version taken of each group
}

func fix2RelayNewAuthPeer(t *testing.T, from peer.ID) *fix2RelayAuthPeer {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	f := &fix2RelayAuthPeer{h: h, from: from, versions: map[string]uint64{}}
	h.SetStreamHandler(protocol.ID("/"+config.Default().ProtocolPrefix+"/relay-auth/"+p2p.ProtocolVersion), func(s network.Stream) {
		defer s.Close()
		if s.Conn().RemotePeer() != f.from {
			_ = s.Reset()
			return
		}
		f.mu.Lock()
		f.inFlight++
		f.most = max(f.most, f.inFlight)
		over := f.inFlight > 2
		if over {
			f.refused++
		}
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			f.inFlight--
			f.mu.Unlock()
		}()
		if over {
			_ = s.Reset()
			return
		}
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		var req pb.RelayAuthRequest
		if err := protodelim.UnmarshalFrom(bufio.NewReader(s), &req); err != nil {
			_ = s.Reset()
			return
		}
		time.Sleep(150 * time.Millisecond)
		if ml, err := group.VerifyMemberList(req.MemberList); err == nil {
			f.mu.Lock()
			f.versions[ml.GroupId] = max(f.versions[ml.GroupId], ml.Version)
			f.mu.Unlock()
		}
		_, _ = protodelim.MarshalTo(s, &pb.RelayAuthResponse{Ok: true})
	})
	return f
}

func (f *fix2RelayAuthPeer) busy() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inFlight > 0
}

// The node shows a relay its lists from three places: when it connects to
// the relay, after a change of a group, and when a group is closed. The
// relay lets a peer have two such streams. So the three must not run at
// the same moment for one relay: the third is refused, and a list that
// was refused is not shown again before the next change (the relay would
// go on serving a removed member).
//
// Each round here makes the three happen together: the relay connects to
// the node again, a member is removed from one group and another group is
// closed.
func TestRelayIsShownOneListAtATime(t *testing.T) {
	const rounds = 3
	alice := newNode(t, "alice", 0)
	bob := newNode(t, "bob", 0)
	relay := fix2RelayNewAuthPeer(t, alice.ID.ID)
	addrs := []string{relay.h.Addrs()[0].String() + "/p2p/" + relay.h.ID().String()}
	var kept, closed []*group.Group
	for i := range 2 * rounds {
		g, err := alice.Node.GroupCreate(fmt.Sprintf("group-%d", i), true)
		if err != nil {
			t.Fatal(err)
		}
		if err := alice.Node.GroupRelayAdd(g.ID(), addrs); err != nil {
			t.Fatal(err)
		}
		if i < rounds {
			joinGroup(t, alice, g, bob, true)
			kept = append(kept, g)
		} else {
			closed = append(closed, g)
		}
	}
	current := func(g *group.Group) uint64 {
		ml, err := group.VerifyMemberList(g.MemberListForRelays())
		if err != nil {
			t.Fatal(err)
		}
		return ml.Version
	}
	has := func(g *group.Group) bool {
		relay.mu.Lock()
		defer relay.mu.Unlock()
		return relay.versions[g.ID()] == current(g)
	}
	for _, g := range kept {
		waitLong(t, "the relay to have the list of every group", func() bool { return has(g) })
	}
	aliceInfo := peer.AddrInfo{ID: alice.ID.ID, Addrs: alice.Host.H.Addrs()}
	for round := range rounds {
		waitLong(t, "the relay to be idle", func() bool { return !relay.busy() })
		// The relay was away: the node shows it every list again.
		for _, c := range relay.h.Network().ConnsToPeer(alice.ID.ID) {
			_ = c.Close()
		}
		// The node dials its relay again as well; when both dial at the
		// same moment one of the two dials fails.
		waitLong(t, "the relay and the node to be connected again", func() bool {
			_ = relay.h.Connect(ctxT(t), aliceInfo)
			return relay.h.Network().Connectedness(alice.ID.ID) == network.Connected
		})
		waitLong(t, "the node to show its lists after connecting", relay.busy)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := alice.Node.GroupRemove(kept[round].ID(), bob.ID.ID.String()); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := alice.Node.GroupLeave(closed[round].ID(), true); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()
	}
	// Nothing changes any more. A list that the relay does not have a few
	// seconds from now, it will not get.
	deadline := time.Now().Add(8 * time.Second)
	missing := func() (n int) {
		for _, g := range kept {
			if !has(g) {
				n++
			}
		}
		return n
	}
	for missing() > 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	relay.mu.Lock()
	most, refused := relay.most, relay.refused
	relay.mu.Unlock()
	if n := missing(); n > 0 || most > 1 {
		t.Fatalf("the node had %d streams open at once to show the relay member lists, want 1 (the relay allows 2 and refused %d); "+
			"%d of %d groups whose member was removed are still known to the relay with the old list", most, refused, n, len(kept))
	}
}
