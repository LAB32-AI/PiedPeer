package p2p

import (
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func rev2RelayNever(peer.ID) bool { return false }

// The table behind "2 opens in 10 s for one address and destination"
// holds 8,192 entries, one for each pair of address and destination, and
// when it is full of fresh entries every source on no list is refused
// (relaybudget.go, opened). An entry costs one request; it stays 10 s also
// when the connection it stands for ended at once.
//
// So a stranger does not need many addresses when the relay serves many
// members: it asks for one connection to each member from each of its
// addresses and ends it. Here: 32 addresses (the /64 networks of the 32
// connections the relay's limits give one IPv6 /56 network, limits.go
// connsPerAddress) and 256 members connected to the relay. While it
// repeats that every 10 s, a person with an invite, from an address the
// relay has never seen, is refused for every destination.
//
// Made-up addresses, as in relaybudget_test.go: on loopback a second IP
// address cannot be had. Not tested on a real network.
func TestSecurityReview2_Relay_FullTableLocksOutInvitedNodes(t *testing.T) {
	var b relayBudget
	now := time.Unix(1_800_000_000, 0)
	const addrs, members = 32, 256
	keys := map[string]bool{}
	for a := range addrs {
		keys[sourceKey(ma.StringCast(fmt.Sprintf("/ip6/2001:db8:0:%x::1/tcp/4001", a)))] = true
	}
	if len(keys) != addrs {
		t.Fatalf("%d addresses of one /56 network are %d sources, want %d", addrs, len(keys), addrs)
	}
	requests := 0
	for k := range keys {
		for m := range members {
			dest := peer.ID(fmt.Sprintf("member-%d", m))
			c := &unlistedConn{src: "stranger", addr: k}
			if _, ok := b.take(rev2RelayNever, dest, c, now); ok {
				b.done(dest, c) // ended at once: the stranger holds nothing
				requests++
			}
		}
	}
	now = now.Add(time.Second)
	owner := peer.ID("member-0")
	invited := &unlistedConn{src: "invited", addr: sourceKey(ma.StringCast("/ip4/198.51.100.7/tcp/4001"))}
	if _, ok := b.take(rev2RelayNever, owner, invited, now); !ok {
		t.Fatalf("a stranger with %d addresses made %d requests (one to each of %d members from each address) and holds no connection; "+
			"a second later an invited node from an address the relay never saw is refused: %d connections to the owner are counted, the table of recent opens holds %d entries",
			addrs, requests, members, len(b.counted(rev2RelayNever, owner)), len(b.recent))
	}
}

// Sound: one address cannot fill the table against one destination, and
// entries run out after UnlistedWindow.
func TestSecurityReview2_Relay_TableEmptiesAfterTheWindow(t *testing.T) {
	var b relayBudget
	now := time.Unix(1_800_000_000, 0)
	for i := range 2 * maxRecentOpens {
		c := &unlistedConn{addr: fmt.Sprintf("addr-%d", i)}
		if _, ok := b.take(rev2RelayNever, "dest", c, now); ok {
			b.done("dest", c)
		}
	}
	if len(b.recent) > maxRecentOpens {
		t.Fatalf("%d entries, want at most %d", len(b.recent), maxRecentOpens)
	}
	now = now.Add(UnlistedWindow)
	if _, ok := b.take(rev2RelayNever, "dest", &unlistedConn{addr: "new"}, now); !ok {
		t.Fatal("refused after the window passed")
	}
	if len(b.recent) != 1 {
		t.Fatalf("%d entries after the window passed, want 1", len(b.recent))
	}
}
