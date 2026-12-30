package node

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

// Relays are always private (the owner's decision of 2026-12-29, ADR 0005):
// a relay serves the members of the groups its operator listed, and nobody
// because they know its address.

// privAsksRelay makes a node that asks its relays for a slot although it
// can be dialled on loopback: two such nodes join each other directly, and
// what a relay gives them is then looked at alone.
func privAsksRelay(_ *config.Config, o *Options) { o.ForcePrivate = true }

// privReserve asks the relay for a slot, as the library's client does.
func privReserve(t *testing.T, h host.Host, relayAddrs []string) error {
	t.Helper()
	infos, err := group.ParseRelays(relayAddrs)
	if err != nil || len(infos) == 0 {
		t.Fatalf("relay addresses: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := h.Connect(ctx, infos[0]); err != nil {
		t.Fatalf("could not connect to the relay: %v", err)
	}
	_, err = client.Reserve(ctx, h, infos[0])
	return err
}

// privNoSlot watches for d: the relay serves none of the nodes, and none
// of them says it holds a slot.
func privNoSlot(t *testing.T, relay *p2p.RelayServer, d time.Duration, nodes ...*testNode) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		for _, n := range nodes {
			if relay.Serves(n.ID.ID) {
				t.Fatalf("the relay serves %s, whose group is not on its list", n.Cfg.NodeName)
			}
			for _, rs := range n.Host.RelayStates() {
				if rs.Reserved {
					t.Fatalf("%s holds a slot on a relay that does not list its group", n.Cfg.NodeName)
				}
			}
		}
	}
}

func privConnectedToRelay(t *testing.T, relay *p2p.RelayServer, nodes ...*testNode) {
	t.Helper()
	for _, n := range nodes {
		waitLong(t, n.Cfg.NodeName+" to be connected to the relay", func() bool {
			return n.Host.H.Network().Connectedness(relay.H.ID()) == network.Connected
		})
	}
}

// A relay with nothing on its list runs and serves nobody: no slot for a
// group's owner who named it, none for a stranger, and no relayed
// connection to anybody.
func TestRelayWithNothingListedServesNobody(t *testing.T) {
	relay, relayAddrs := startRelay(t)
	if got := relay.Allowed(); len(got) != 0 {
		t.Fatalf("a relay that was told nothing lists %v", got)
	}
	alice := newNode(t, "alice", 0, natted)
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	if _, _, err := alice.GroupInvite(time.Hour, 1); err != nil {
		t.Fatal(err)
	}
	privConnectedToRelay(t, relay, alice)
	stranger, relayID := reviewRelayStranger(t, relayAddrs)
	if err := privReserve(t, stranger, relayAddrs); err == nil {
		t.Fatal("a relay with nothing on its list gave a stranger a slot")
	}
	if err := privReserve(t, alice.Host.H, relayAddrs); err == nil {
		t.Fatal("a relay with nothing on its list gave the owner of a group a slot")
	}
	if err := relay.Present(alice.ID.ID, alice.Group.MemberListForRelays()); err == nil || !strings.Contains(err.Error(), "does not serve") {
		t.Fatalf("a relay with nothing on its list took a member list: %v", err)
	}
	// Longer than a node waits before it asks for its slot again.
	privNoSlot(t, relay, 7*time.Second, alice)
	if s, st := reviewRelayHopConnect(ctxT(t), stranger, relayID, alice.ID.ID); s != nil || st != pbv2.Status_PERMISSION_DENIED {
		t.Fatalf("a connection through a relay with nothing on its list: answer %v, want PERMISSION_DENIED", st)
	}
}

// The point of the change: somebody who knows a relay's address and is in
// no listed group gets nothing from it. mallory owns a group that the
// relay's operator never listed, names the relay in it, and eve is its
// member. Neither gets a slot, the relay does not take their member list,
// and it connects neither to the other. alice's group is listed: she is
// served, and bob, who holds her invite and is on no list yet, reaches her
// through the relay and joins.
func TestRelayGivesAnUnlistedGroupNothing(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	relay, relayAddrs := startRelay(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}

	mallory := newNode(t, "mallory", 0, privAsksRelay)
	eve := newNode(t, "eve", 0, privAsksRelay)
	join(t, mallory, eve)
	if err := mallory.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "eve to learn the relay of mallory's group", func() bool { return len(eve.Group.Relays()) == len(relayAddrs) })
	privConnectedToRelay(t, relay, mallory, eve)
	relayID := relay.H.ID()

	for _, n := range []*testNode{mallory, eve} {
		if err := privReserve(t, n.Host.H, relayAddrs); err == nil {
			t.Fatalf("the relay gave %s a slot; its group is not on the relay's list", n.Cfg.NodeName)
		}
		if err := relay.Present(n.ID.ID, n.Group.MemberListForRelays()); err == nil || !strings.Contains(err.Error(), "does not serve") {
			t.Fatalf("the relay took the member list of a group that is not on its list, from %s: %v", n.Cfg.NodeName, err)
		}
	}
	privNoSlot(t, relay, 7*time.Second, mallory, eve)
	for _, c := range []struct{ from, to *testNode }{{eve, mallory}, {mallory, eve}} {
		for range 3 {
			if s, st := reviewRelayHopConnect(ctxT(t), c.from.Host.H, relayID, c.to.ID.ID); s != nil || st != pbv2.Status_PERMISSION_DENIED {
				if s != nil {
					_ = s.Reset()
				}
				t.Fatalf("a connection from %s to %s through a relay that lists neither: answer %v, want PERMISSION_DENIED",
					c.from.Cfg.NodeName, c.to.Cfg.NodeName, st)
			}
		}
	}
	// A stranger with no group at all.
	stranger, _ := reviewRelayStranger(t, relayAddrs)
	if err := privReserve(t, stranger, relayAddrs); err == nil {
		t.Fatal("the relay gave a stranger a slot")
	}
	if s, st := reviewRelayHopConnect(ctxT(t), stranger, relayID, mallory.ID.ID); s != nil || st != pbv2.Status_PERMISSION_DENIED {
		t.Fatalf("a stranger's connection to a node of an unlisted group: answer %v, want PERMISSION_DENIED", st)
	}

	// The listed group works, also for somebody who is only invited.
	waitLong(t, "the relay to serve alice", func() bool { return relay.Serves(alice.ID.ID) })
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	if !bob.Host.IsRelayed(alice.ID.ID) {
		t.Fatal("bob should reach alice only through the relay")
	}
	waitLong(t, "the relay to serve bob", func() bool { return relay.Serves(bob.ID.ID) })
	if relay.Serves(mallory.ID.ID) || relay.Serves(eve.ID.ID) {
		t.Fatal("the relay serves a node of the unlisted group")
	}
}

// The operator lists an owner while the relay runs ("relay allow" writes
// the list file, the relay reads it every few seconds), and takes the owner
// off again ("relay remove"). The owner had named the relay before it was
// listed: her node shows its member list again and gets its slot. After the
// removal nobody of the group is served, and what went through the relay
// has ended.
func TestRelayAllowAndRemoveWhileItRuns(t *testing.T) {
	dir := t.TempDir()
	rid, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	const reread = 200 * time.Millisecond
	list := filepath.Join(dir, p2p.RelayAllowFile)
	relay, err := p2p.NewRelay(rid, p2p.RelayOptions{
		Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		AllowPath: list, AllowEvery: reread, StatePath: filepath.Join(dir, "relay-groups.state"),
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 16 << 20,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })
	_, relayAddrs := relay.Addrs()

	alice := newNode(t, "alice", 0, natted)
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	mallory := newNode(t, "mallory", 0, natted)
	if err := mallory.GroupCreate("other"); err != nil {
		t.Fatal(err)
	}
	if err := mallory.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	privConnectedToRelay(t, relay, alice, mallory)
	privNoSlot(t, relay, 2*time.Second, alice, mallory)

	// "relay allow <alice>".
	if err := p2p.WriteRelayAllow(list, []string{alice.ID.ID.String()}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waitFor(t, "the running relay to take the new list", func() bool { return len(relay.Allowed()) == 1 })
	if took := time.Since(start); took > 10*reread {
		t.Fatalf("the relay took the new list after %s; it reads the file every %s", took, reread)
	}
	waitLong(t, "the relay to serve alice once her owner ID is listed", func() bool { return relay.Serves(alice.ID.ID) })
	t.Logf("the owner's node had its member list taken %s after the relay listed her", time.Since(start).Round(100*time.Millisecond))
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	t.Logf("somebody invited joined through the relay %s after the relay listed the owner", time.Since(start).Round(100*time.Millisecond))
	waitLong(t, "the relay to serve bob", func() bool { return relay.Serves(bob.ID.ID) })
	waitLong(t, "bob to reach alice through the relay", func() bool { return reachable(bob, alice) && bob.Host.IsRelayed(alice.ID.ID) })
	if relay.Serves(mallory.ID.ID) {
		t.Fatal("listing alice made the relay serve mallory's group")
	}

	// "relay remove <alice>".
	if err := p2p.WriteRelayAllow(list, nil); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	waitFor(t, "the running relay to stop serving alice's group", func() bool {
		return !relay.Serves(alice.ID.ID) && !relay.Serves(bob.ID.ID)
	})
	if took := time.Since(start); took > 10*reread {
		t.Fatalf("the relay served the group for %s after it was taken off the list; it reads the file every %s", took, reread)
	}
	waitLong(t, "the relayed connection between bob and alice to end", func() bool {
		return bob.Host.H.Network().Connectedness(alice.ID.ID) == network.NotConnected &&
			alice.Host.H.Network().Connectedness(bob.ID.ID) == network.NotConnected
	})
	// They come back to the relay and get nothing.
	privNoSlot(t, relay, 7*time.Second, alice, bob, mallory)
	stranger, relayID := reviewRelayStranger(t, relayAddrs)
	for _, to := range []peer.ID{alice.ID.ID, bob.ID.ID} {
		if s, st := reviewRelayHopConnect(ctxT(t), stranger, relayID, to); s != nil || st != pbv2.Status_PERMISSION_DENIED {
			t.Fatalf("a connection to a member of the group that was taken off the list: answer %v, want PERMISSION_DENIED", st)
		}
	}
	if reachable(bob, alice) {
		t.Fatal("bob reached alice again through the relay that no longer lists their group")
	}
	// A restart with the same files does not bring the group back.
	relay.Close()
	again, _ := startRelayIn(t, dir)
	if again.Serves(alice.ID.ID) || again.Serves(bob.ID.ID) {
		t.Fatal("after a restart the relay serves the group that was taken off its list")
	}
}

// Taking a group off a relay's list and putting it back must not let an
// old member list in again. The owner removed a member (version 2); the
// operator runs "relay remove" and "relay allow" for the owner; the
// removed member shows version 1, which still names them and has not
// expired. It is refused: the relay keeps the highest version it has seen
// of a group while the group is off its list, in memory and in the state
// file, also when the relay is restarted while the group is off the list
// or after it is back.
func TestRelayRemembersVersionsOfAGroupTakenOffItsList(t *testing.T) {
	for _, restart := range []string{"no restart", "restart while off the list", "restart after it is back"} {
		t.Run(restart, func(t *testing.T) {
			f := fix2RelayNewFloor(t)
			own, mem := f.owner.ID.String(), f.member.ID.String()
			v1 := f.list(f.gid, 1, f.now, own, mem)
			v2 := f.list(f.gid, 2, f.now, own)
			listed := []string{own}
			start := func() *p2p.RelayServer {
				rs, err := p2p.NewRelay(f.id, p2p.RelayOptions{Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
					Groups: listed, Now: func() time.Time { return f.now }, StatePath: f.state,
					MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
					ConnDuration: time.Hour, ConnData: 16 << 20}, slog.New(slog.NewTextHandler(io.Discard, nil)))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { rs.Close() })
				return rs
			}
			rs := start()
			if err := rs.Present(f.member.ID, v1); err != nil || !rs.Serves(f.member.ID) {
				t.Fatalf("version 1: %v", err)
			}
			if err := rs.Present(f.owner.ID, v2); err != nil || rs.Serves(f.member.ID) {
				t.Fatalf("version 2, without the member: %v, member served: %v", err, rs.Serves(f.member.ID))
			}
			// "relay remove": off the list.
			listed = nil
			if err := rs.SetAllowed(nil); err != nil {
				t.Fatal(err)
			}
			if rs.Serves(f.owner.ID) {
				t.Fatal("the owner is served by a relay that no longer lists them")
			}
			if restart == "restart while off the list" {
				rs.Close()
				rs = start()
			}
			if err := rs.Present(f.member.ID, v1); err == nil || rs.Serves(f.member.ID) {
				t.Fatalf("a group that is off the list had a member list taken (err=%v)", err)
			}
			// "relay allow": back on the list.
			listed = []string{own}
			if err := rs.SetAllowed(listed); err != nil {
				t.Fatal(err)
			}
			if restart == "restart after it is back" {
				rs.Close()
				rs = start()
			}
			if err := rs.Present(f.member.ID, v1); err == nil || rs.Serves(f.member.ID) {
				t.Fatalf("after the group was taken off the list and put back, the relay took version 1, which names a member that version 2 had removed (err=%v, served=%v)",
					err, rs.Serves(f.member.ID))
			}
			// The current list is taken as before.
			if err := rs.Present(f.owner.ID, v2); err != nil || !rs.Serves(f.owner.ID) || rs.Serves(f.member.ID) {
				t.Fatalf("version 2 after the group is back: %v", err)
			}
		})
	}
}
