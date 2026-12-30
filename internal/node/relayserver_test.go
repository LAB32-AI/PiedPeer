package node

import (
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

// startRelay runs a standalone relay server on loopback and returns it with
// the addresses a group owner would be given. groups is who it serves:
// group IDs and owners' peer IDs.
func startRelay(t *testing.T, groups ...string) (*p2p.RelayServer, []string) {
	t.Helper()
	return startRelayIn(t, t.TempDir(), groups...)
}

// startRelayIn uses a given data directory, so a test can restart a relay.
func startRelayIn(t *testing.T, dir string, groups ...string) (*p2p.RelayServer, []string) {
	t.Helper()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	r, err := p2p.NewRelay(id, p2p.RelayOptions{
		Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: groups, StatePath: filepath.Join(dir, "relay-groups.state"),
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 16 << 20,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	_, loopback := r.Addrs()
	return r, loopback
}

// natted makes a node that cannot be dialled at all, like one behind a
// strict NAT, and that has no relay in its own config.
func natted(c *config.Config, o *Options) {
	c.P2P.Listen = nil
	o.ForcePrivate = true
}

func waitLong(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// joinRetry joins with an invite, retrying while the owner has no slot on
// the relay yet (the relay then answers that the owner is not reachable).
// On loopback this is the only way to see that the owner holds a slot:
// libp2p does not advertise relay addresses that are not public.
func joinRetry(t *testing.T, n *testNode, tok string) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for {
		err := n.GroupJoin(ctxT(t), tok)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("join through the relay: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func protocolStrings(ps []protocol.ID) []string {
	var out []string
	for _, p := range ps {
		out = append(out, string(p))
	}
	return out
}

func reachable(a, b *testNode) bool {
	a.Host.ConnectMembers()
	c := a.Host.H.Network().Connectedness(b.ID.ID)
	return c == network.Connected || c == network.Limited
}

// The case this exists for: the owner is behind a home router, a friend is
// on a mobile network, and somebody runs a relay on a server. The owner
// names the relay once; the invite and the member list carry it to
// everyone else, who configure nothing.
func TestGroupWorksThroughStandaloneRelay(t *testing.T) {
	alice := newNode(t, "alice", 2*time.Millisecond, natted)
	_, relayAddrs := startRelay(t, alice.ID.ID.String())
	importModel(t, alice, "tiny", 64<<10, true)
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	t.Logf("a second node joined through the relay %s after the owner named it", time.Since(start).Round(100*time.Millisecond))
	if !bob.Host.IsRelayed(alice.ID.ID) {
		t.Fatal("bob should reach alice only through the relay")
	}
	res, out, err := chat(t, bob, "tiny", []byte(`{"model":"tiny","stream":true,"max_tokens":50,"messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if res.ServedBy != alice.ID.ID.String() || !strings.Contains(out, "[DONE]") {
		t.Fatalf("served by %s, %d bytes", res.ServedBy, len(out))
	}

	// Bob learned the relay from the member list and now waits on it too,
	// so a third member who is not the owner can reach him.
	carol := newNode(t, "carol", 0, natted)
	joinRetry(t, carol, tok)
	waitLong(t, "carol to reach bob through the relay", func() bool { return reachable(carol, bob) })
	if !carol.Host.IsRelayed(bob.ID.ID) {
		t.Fatal("carol should reach bob only through the relay")
	}
	if st := bob.Status(); len(st.Relays) != 1 || !st.Relays[0].Connected {
		t.Fatalf("bob's status should show the group's relay, connected: %+v", st.Relays)
	}
}

// A relay in "groups" mode gives slots only to members of the groups its
// operator listed, and follows the group's member list.
func TestRestrictedRelayServesOnlyListedGroups(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	relayDir := t.TempDir()
	relay, relayAddrs := startRelayIn(t, relayDir, alice.ID.ID.String())

	// Mallory runs her own group and names the same relay.
	mallory := newNode(t, "mallory", 0, natted)
	if err := mallory.GroupCreate("others"); err != nil {
		t.Fatal(err)
	}
	if err := mallory.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	malloryAsked := time.Now()

	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}

	// A person with an invite is not a member yet, but must reach the owner.
	tok, _, err := alice.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	waitLong(t, "the relay to serve bob after he joined", func() bool { return relay.Serves(bob.ID.ID) })

	// Mallory has had several retry rounds by now.
	if d := 12*time.Second - time.Since(malloryAsked); d > 0 {
		time.Sleep(d)
	}
	if relay.Serves(mallory.ID.ID) {
		t.Fatal("the relay gave a slot to a group it does not serve")
	}
	// The visible effect: nobody can reach Mallory through this relay.
	mtok, _, err := mallory.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	dave := newNode(t, "dave", 0, natted)
	if err := dave.GroupJoin(ctxT(t), mtok); err == nil {
		t.Fatal("a node joined a group through a relay that does not serve that group")
	}

	// What a relay is shown has member IDs only: no names, no addresses.
	oldList := bob.Group.MemberListForRelays()
	if oldList == nil || strings.Contains(string(oldList.List), "bob") || strings.Contains(string(oldList.List), "127.0.0.1") {
		t.Fatal("the list for relays is missing or contains names or addresses")
	}

	// When the owner removes Bob, the relay stops serving him.
	if err := alice.GroupRemove(bob.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the relay to stop serving a removed member", func() bool { return !relay.Serves(bob.ID.ID) })
	if !relay.Serves(alice.ID.ID) {
		t.Fatal("the relay must keep serving the owner")
	}

	// The relay restarts. Bob shows it the old list that still names him,
	// before any current member has connected. It must not work.
	relay.Close()
	relay2, _ := startRelayIn(t, relayDir, alice.ID.ID.String())
	if err := relay2.Present(bob.ID.ID, oldList); err == nil || relay2.Serves(bob.ID.ID) {
		t.Fatalf("a restarted relay accepted an old member list from a removed member (err=%v)", err)
	}
	if !relay2.Serves(alice.ID.ID) {
		t.Fatal("a restarted relay should still know the current members")
	}

	// Every relay asks for member lists. (Until 2026-12-29 this looked at
	// an "open" relay, which did not offer the protocol; that mode is gone.)
	if protos := relay2.H.Mux().Protocols(); !strings.Contains(strings.Join(protocolStrings(protos), " "), "relay-auth") {
		t.Fatal("a relay does not offer the relay-auth protocol")
	}
}

func TestOnlyOwnerManagesGroupRelays(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	_, relayAddrs := startRelay(t, a.ID.ID.String())
	if err := b.GroupRelayAdd(relayAddrs); err == nil || !strings.Contains(err.Error(), "owner") {
		t.Fatalf("a member changed the group's relays: %v", err)
	}
	for _, bad := range []string{"not an address", "/ip4/203.0.113.7/tcp/4801", a.Host.Addrs()[0],
		"/dns4/evil\x1b[31m.example/tcp/4801/p2p/" + b.ID.ID.String()} {
		if err := a.GroupRelayAdd([]string{bad}); err == nil {
			t.Fatalf("accepted relay address %q", bad)
		}
	}
	if err := a.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob to receive the relay list", func() bool { return len(b.Group.Relays()) == len(relayAddrs) })
	id := relayAddrs[0][strings.LastIndex(relayAddrs[0], "/")+1:]
	if err := a.GroupRelayRemove(id); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob to see the relay removed", func() bool { return len(b.Group.Relays()) == 0 })
	if err := a.GroupRelayRemove(id); err == nil {
		t.Fatal("removing an unknown relay should fail")
	}
}
