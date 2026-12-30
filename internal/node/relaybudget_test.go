package node

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"

	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

// The budget of finding S6 counts what is open now. A count that stayed
// after its connection ended would lock people with an invite out of a
// member for good, so every way a counted connection ends is checked here.
func TestRelayUnlistedBudgetIsGivenBack(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	relay, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the relay to serve alice", func() bool { return relay.Serves(alice.ID.ID) })
	// An invite of alice's is open, which is the case the budget is for.
	// Since the fix of R2-P2P-2 her node ends a relayed connection of a
	// source in no group at once when no invite is open, and nothing would
	// be held or counted below. (Added on 2026-12-28; until then her node
	// kept every such connection for 15 s.)
	if _, _, err := alice.GroupInvite(time.Hour, 1); err != nil {
		t.Fatal(err)
	}
	aliceID := alice.ID.ID
	none := func(what string) {
		t.Helper()
		waitFor(t, "the budget to be given back after "+what, func() bool { return relay.UnlistedTo(aliceID) == 0 })
	}
	var stranger host.Host
	var relayID peer.ID
	fill := func() []network.Stream {
		t.Helper()
		// A new source every time: an address may open only
		// p2p.UnlistedOpens connections to alice in p2p.UnlistedWindow.
		stranger, relayID = reviewRelayStranger(t, relayAddrs)
		var held []network.Stream
		deadline := time.Now().Add(45 * time.Second)
		for len(held) < p2p.UnlistedPerAddr {
			// Until alice holds her slot the relay answers NO_RESERVATION.
			s, st := reviewRelayHopConnect(context.Background(), stranger, relayID, aliceID)
			if s != nil {
				held = append(held, s)
				continue
			}
			if time.Now().After(deadline) {
				t.Fatalf("the stranger got %d relayed connections to alice, then: %v", len(held), st)
			}
			time.Sleep(100 * time.Millisecond)
		}
		if s, st := reviewRelayHopConnect(context.Background(), stranger, relayID, aliceID); s != nil || st != pbv2.Status_RESOURCE_LIMIT_EXCEEDED {
			t.Fatalf("one more than %d from one address: status %v, want RESOURCE_LIMIT_EXCEEDED", p2p.UnlistedPerAddr, st)
		}
		if n := relay.UnlistedTo(aliceID); n != p2p.UnlistedPerAddr {
			t.Fatalf("%d counted, want %d", n, p2p.UnlistedPerAddr)
		}
		return held
	}

	// 1. The source ends its connections.
	for _, s := range fill() {
		_ = s.Reset()
	}
	none("the source ended its connections")

	// 2. The source says nothing and the destination gives up (15 s).
	held := fill()
	waitLong(t, "alice to close the silent connections", func() bool { return relay.UnlistedTo(aliceID) == 0 })
	for _, s := range held {
		_ = s.Reset()
	}

	// 3. The source's connection to the relay is closed.
	fill()
	for _, c := range stranger.Network().ConnsToPeer(relayID) {
		_ = c.Close()
	}
	none("the source's connection to the relay closed")

	// 4. A request to somebody the relay does not serve is not counted,
	// however many there are.
	stranger, relayID = reviewRelayStranger(t, relayAddrs)
	other, _ := reviewRelayStranger(t, relayAddrs)
	for range 3 * p2p.UnlistedPerDest {
		if s, st := reviewRelayHopConnect(context.Background(), stranger, relayID, other.ID()); s != nil || st != pbv2.Status_PERMISSION_DENIED {
			t.Fatalf("a connection to a peer the relay does not serve: status %v, want PERMISSION_DENIED", st)
		}
	}
	waitFor(t, "refused requests to be forgotten", func() bool { return relay.UnlistedTo(other.ID()) == 0 })

	// 5. Somebody who joins through the relay is counted only until the
	// relay has the member list that names them.
	tok, _, err := alice.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	waitLong(t, "the relay to serve bob", func() bool { return relay.Serves(bob.ID.ID) })
	waitLong(t, "bob to reach alice through the relay", func() bool { return reachable(bob, alice) })
	if n := relay.UnlistedTo(aliceID); n != 0 {
		t.Fatalf("bob is a member now and connected to alice through the relay; %d connections are still counted against the budget", n)
	}
}

// Finding S6 with more than one source: strangers under five source
// addresses hold all 8 connections that sources on no list may have to the
// owner, and open new ones as fast as the relay lets them. An invited node
// is on no list either. It still joins: the relay ends a stranger's
// connection for it.
//
// Tested here with real nodes: on loopback a source is an address and a
// port, so five programs are five sources. What an attacker with several
// IP addresses can and cannot do is tested on the budget itself, with
// made-up addresses, in internal/p2p (TestUnlistedBudget...).
func TestRelayInvitedNodeJoinsWhileStrangersHoldTheBudget(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	relay, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the relay to serve alice", func() bool { return relay.Serves(alice.ID.ID) })

	ctx, cancel := context.WithCancel(context.Background())
	var opened atomic.Int64
	var wg sync.WaitGroup
	for range 5 {
		stranger, relayID := reviewRelayStranger(t, relayAddrs)
		wg.Add(1)
		go func() {
			defer wg.Done()
			var held []network.Stream
			defer func() {
				for _, s := range held {
					_ = s.Reset()
				}
			}()
			for ctx.Err() == nil {
				if s, _ := reviewRelayHopConnect(ctx, stranger, relayID, alice.ID.ID); s != nil {
					opened.Add(1)
					held = append(held, s)
					continue
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	defer wg.Wait()
	defer cancel()
	waitLong(t, "the strangers to hold the whole budget", func() bool { return relay.UnlistedTo(alice.ID.ID) == p2p.UnlistedPerDest })

	for _, name := range []string{"bob", "carol"} {
		n := newNode(t, name, 0, natted)
		deadline := time.Now().Add(40 * time.Second)
		for {
			jctx, jcancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := n.GroupJoin(jctx, tok)
			jcancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s could not join in 40 s while strangers under five addresses held the budget (they opened %d connections): %v", name, opened.Load(), err)
			}
			time.Sleep(500 * time.Millisecond)
		}
		if n := relay.UnlistedTo(alice.ID.ID); n > p2p.UnlistedPerDest {
			t.Fatalf("%d connections to alice from sources on no list, more than %d", n, p2p.UnlistedPerDest)
		}
	}
	t.Logf("two invited nodes joined; the strangers opened %d connections meanwhile", opened.Load())
}
