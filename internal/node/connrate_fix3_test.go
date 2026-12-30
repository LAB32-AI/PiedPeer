package node

import (
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

// A relay whose clock is behind refuses the owner's lists as signed
// ahead. The owner's node does not count such a list as shown, and the
// relay not as told: the owner closes the group, the relay refuses the
// closing list, and the group is kept and its relay is tried again (as
// for a relay that cannot be reached) instead of being forgotten with a
// relay that never took the closing list. When the relay's clock is
// right, it takes the list and the group is forgotten.
func TestNodeShowsAListAgainThatARelayRefusedForItsClock(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	var behind atomic.Int64
	behind.Store(int64(time.Hour))
	id, _ := identity.LoadOrCreate(t.TempDir())
	relay, err := p2p.NewRelay(id, p2p.RelayOptions{Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{alice.ID.ID.String()}, Now: func() time.Time { return time.Now().Add(-time.Duration(behind.Load())) },
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 16 << 20}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })
	_, relayAddrs := relay.Addrs()
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "alice to be connected to the relay", func() bool {
		return alice.Host.H.Network().Connectedness(relay.H.ID()) == network.Connected
	})
	time.Sleep(3 * time.Second) // the list has been shown by now, and refused
	if relay.Serves(alice.ID.ID) {
		t.Fatal("a relay whose clock is an hour behind took the list")
	}
	g := alice.Groups.All()[0]
	if err := alice.Node.GroupLeave(g.ID(), false); err != nil {
		t.Fatal(err)
	}
	closing := alice.Groups.ClosingGroup(g.ID())
	if closing == nil {
		t.Fatal("the owner forgot the closed group although its relay refused the closing list")
	}
	if alice.Host.RelayClose(closing) {
		t.Fatal("a relay that refused the closing list for its clock counts as told")
	}
	behind.Store(0)
	if !alice.Host.RelayClose(closing) {
		t.Fatal("the relay did not take the closing list when it was shown again with its clock right")
	}
	alice.Node.finishClose(closing, false) // what the loop does every minute
	if len(alice.Groups.Closing()) != 0 {
		t.Fatal("the closed group is still kept although its relay has the closing list")
	}
}

// Requests to be connected to a node that is at the relay but holds no
// slot on it yet are answered NO_RESERVATION and not counted: when the
// node has its slot, the source that kept asking is connected at once (a
// source on no member list that asks for a member: somebody with an invite
// who asks for the owner). Until 2026-12-29 this also looked at an "open"
// relay; that mode is gone, and its part of the test with it.
// What an address may open to a node that has its slot is as before.
// Before, the source had used up what it may open and waited for the rest
// of p2p.UnlistedWindow: in the simulation with every node behind the
// relay, joining took 10 s instead of 5.5 s.
func TestRelayDoesNotCountRequestsForANodeWithoutASlot(t *testing.T) {
	// A relay for listed groups: a source on no member list asks for the
	// owner from the moment her node starts. It is refused because she is
	// not on a list at the relay yet, then because she has no slot yet,
	// and never because of what its address opened; then it is connected.
	// (How long she is on the list without a slot depends on her node: a
	// run in which that is no time at all shows nothing here.)
	t.Run("groups", func(t *testing.T) {
		alice := newNode(t, "alice", 0, natted)
		_, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
		src, relayID := reviewRelayStranger(t, relayAddrs)
		if err := alice.GroupCreate("friends"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := alice.GroupInvite(time.Hour, 1); err != nil {
			t.Fatal(err)
		}
		if err := alice.GroupRelayAdd(relayAddrs); err != nil {
			t.Fatal(err)
		}
		asked, deadline := 0, time.Now().Add(45*time.Second)
		for {
			s, st := reviewRelayHopConnect(ctxT(t), src, relayID, alice.ID.ID)
			asked++
			if s != nil {
				_ = s.Reset()
				break
			}
			if st != pbv2.Status_NO_RESERVATION && st != pbv2.Status_PERMISSION_DENIED {
				t.Fatalf("request %d for alice: answer %v, want PERMISSION_DENIED or NO_RESERVATION until she has her slot", asked, st)
			}
			if time.Now().After(deadline) {
				t.Fatalf("alice was not reached through the relay after %d requests", asked)
			}
			time.Sleep(20 * time.Millisecond)
		}
		// What is counted is unchanged: p2p.UnlistedOpens in the window.
		if s, _ := reviewRelayHopConnect(ctxT(t), src, relayID, alice.ID.ID); s == nil {
			t.Fatalf("the second connection of the window was refused, want %d", p2p.UnlistedOpens)
		} else {
			_ = s.Reset()
		}
		if s, st := reviewRelayHopConnect(ctxT(t), src, relayID, alice.ID.ID); s != nil || st != pbv2.Status_RESOURCE_LIMIT_EXCEEDED {
			t.Fatalf("a third connection in the window: answer %v, want RESOURCE_LIMIT_EXCEEDED", st)
		}
	})
}
