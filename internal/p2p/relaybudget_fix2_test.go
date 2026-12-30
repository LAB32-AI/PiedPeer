package p2p

import (
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// fix2RelayOpen asks for one connection that ends at once.
func fix2RelayOpen(b *relayBudget, addr string, dest peer.ID, now time.Time) bool {
	c := &unlistedConn{addr: addr}
	_, ok := b.take(func(peer.ID) bool { return false }, dest, c, now)
	if ok {
		b.done(dest, c)
	}
	return ok
}

// fix2RelayCheck compares the two indexes of the table with the table.
func fix2RelayCheck(t *testing.T, b *relayBudget) {
	t.Helper()
	n := 0
	for addr, dests := range b.byAddr {
		n += len(dests)
		if len(dests) == 0 || len(dests) > maxRecentPerAddr {
			t.Fatalf("an address with %d entries, want 1 to %d", len(dests), maxRecentPerAddr)
		}
		for _, d := range dests {
			if _, ok := b.recent[openKey{d, addr}]; !ok {
				t.Fatal("an address is listed with a destination that is not in the table")
			}
		}
		if _, ok := b.bySize[len(dests)][addr]; !ok {
			t.Fatalf("an address with %d entries is not listed under that number", len(dests))
		}
	}
	sized := 0
	for _, m := range b.bySize {
		sized += len(m)
	}
	if n != len(b.recent) || sized != len(b.byAddr) || len(b.recent) > maxRecentOpens {
		t.Fatalf("the table has %d entries (at most %d), its addresses %d; %d addresses, %d listed by size",
			len(b.recent), maxRecentOpens, n, len(b.byAddr), sized)
	}
}

// R2-RELAY-3: one address has a bounded share of the table of recent
// opens, and a full table refuses the addresses that are in it, not one
// that is new.
func TestUnlistedBudgetFullTableTakesNewAddresses(t *testing.T) {
	var b relayBudget
	now := time.Unix(1_800_000_000, 0)
	dest := func(i int) peer.ID { return peer.ID(fmt.Sprintf("member-%d", i)) }

	// One address: maxRecentPerAddr destinations, then none.
	for i := range maxRecentPerAddr {
		if !fix2RelayOpen(&b, "addr-0", dest(i), now) {
			t.Fatalf("destination %d of one address was refused", i)
		}
	}
	if fix2RelayOpen(&b, "addr-0", dest(maxRecentPerAddr), now) {
		t.Fatalf("one address got an entry for more than %d destinations", maxRecentPerAddr)
	}
	// A destination it has an entry for is still under UnlistedOpens only.
	if !fix2RelayOpen(&b, "addr-0", dest(0), now) || fix2RelayOpen(&b, "addr-0", dest(0), now) {
		t.Fatalf("want %d opens to one destination in the window", UnlistedOpens)
	}
	fix2RelayCheck(t, &b)

	// As many addresses as it takes fill the table; one more of them has
	// a single entry.
	full := maxRecentOpens / maxRecentPerAddr
	for a := 1; a < full; a++ {
		for i := range maxRecentPerAddr {
			if !fix2RelayOpen(&b, fmt.Sprintf("addr-%d", a), dest(i), now) {
				t.Fatalf("address %d, destination %d was refused before the table was full", a, i)
			}
		}
	}
	if len(b.recent) != maxRecentOpens {
		t.Fatalf("%d entries, want a full table of %d", len(b.recent), maxRecentOpens)
	}
	now = now.Add(time.Second)
	if !fix2RelayOpen(&b, "small", dest(0), now) {
		t.Fatal("an address that is not in the full table was refused")
	}
	fix2RelayCheck(t, &b)
	// An address that is in the table gets no further entry...
	if fix2RelayOpen(&b, "small", dest(1), now) {
		t.Fatal("an address that is in the full table got one more entry")
	}
	// ...but may still use the one it has.
	if !fix2RelayOpen(&b, "small", dest(0), now) {
		t.Fatalf("the second open to the same destination was refused, want %d in the window", UnlistedOpens)
	}
	// Every new address gets in, and the room is taken from the addresses
	// that hold the most, not from the small one while others have more.
	for i := range maxRecentOpens / 2 {
		if !fix2RelayOpen(&b, fmt.Sprintf("new-%d", i), dest(i%7), now) {
			t.Fatalf("new address %d was refused by a full table", i)
		}
	}
	fix2RelayCheck(t, &b)
	if _, ok := b.recent[openKey{dest(0), "small"}]; !ok {
		t.Fatal("the entry of an address with one entry was given up while others had more")
	}
	// Also when no address has more than one entry.
	for i := range 2 * maxRecentOpens {
		if !fix2RelayOpen(&b, fmt.Sprintf("newer-%d", i), dest(i%7), now) {
			t.Fatalf("new address %d was refused by a table full of addresses with one entry", i)
		}
	}
	fix2RelayCheck(t, &b)
	// When the window has passed everything is forgotten.
	now = now.Add(UnlistedWindow)
	if !fix2RelayOpen(&b, "addr-0", dest(maxRecentPerAddr), now) {
		t.Fatal("refused after the window passed")
	}
	fix2RelayCheck(t, &b)
	if len(b.recent) != 1 || len(b.byAddr) != 1 {
		t.Fatalf("%d entries of %d addresses after the window passed, want 1 of 1", len(b.recent), len(b.byAddr))
	}
}
