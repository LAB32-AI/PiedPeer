package p2p

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	ma "github.com/multiformats/go-multiaddr"
)

func TestSourceKey(t *testing.T) {
	for _, c := range []struct {
		a, b string
		same bool
	}{
		// One IPv4 address is one source, whatever the port or transport.
		{"/ip4/203.0.113.7/tcp/4001", "/ip4/203.0.113.7/udp/9/quic-v1", true},
		{"/ip4/203.0.113.7/tcp/4001", "/ip4/203.0.113.8/tcp/4001", false},
		// IPv6: one /64 network.
		{"/ip6/2001:db8:1:100::1/tcp/1", "/ip6/2001:db8:1:100:ff::9/tcp/2", true},
		{"/ip6/2001:db8:1:100::1/tcp/1", "/ip6/2001:db8:1:101::1/tcp/1", false},
		// An IPv4 address written as IPv6 is that IPv4 address.
		{"/ip6/::ffff:203.0.113.7/tcp/1", "/ip4/203.0.113.7/tcp/2", true},
		// Loopback: the port tells programs apart.
		{"/ip4/127.0.0.1/tcp/1000", "/ip4/127.0.0.1/tcp/1001", false},
		{"/ip4/127.0.0.1/tcp/1000", "/ip4/127.0.0.1/tcp/1000", true},
		{"/ip6/::1/tcp/1000", "/ip6/::1/tcp/1001", false},
	} {
		ka, kb := sourceKey(ma.StringCast(c.a)), sourceKey(ma.StringCast(c.b))
		if (ka == kb) != c.same {
			t.Errorf("%s -> %q, %s -> %q: same=%v, want %v", c.a, ka, c.b, kb, ka == kb, c.same)
		}
	}
}

// The tests below use the budget itself with made-up addresses: on
// loopback a second IP address cannot be had. Real nodes are in
// internal/node (TestRelay...Budget..., TestSecurityReview_Relay_StrangerFillsMemberCircuits).

type fixRelayBudget struct {
	b      relayBudget
	dest   peer.ID
	now    time.Time
	listed map[peer.ID]bool
}

func fixRelayNewBudget() *fixRelayBudget {
	return &fixRelayBudget{dest: "dest", now: time.Unix(1_800_000_000, 0), listed: map[peer.ID]bool{}}
}

// open asks for a connection from addr. It returns the connection (nil when
// refused) and the one that was ended for it.
func (f *fixRelayBudget) open(addr string) (c, out *unlistedConn) {
	c = &unlistedConn{src: peer.ID("peer-of-" + addr), addr: addr}
	out, ok := f.b.take(func(p peer.ID) bool { return f.listed[p] }, f.dest, c, f.now)
	if !ok {
		return nil, nil
	}
	return c, out
}

func (f *fixRelayBudget) count() int {
	return len(f.b.counted(func(p peer.ID) bool { return f.listed[p] }, f.dest))
}

func TestUnlistedBudgetOneAddress(t *testing.T) {
	f := fixRelayNewBudget()
	a, _ := f.open("203.0.113.1")
	b, _ := f.open("203.0.113.1")
	if a == nil || b == nil {
		t.Fatal("the first two connections of an address were refused")
	}
	if c, _ := f.open("203.0.113.1"); c != nil {
		t.Fatalf("a third connection of one address was taken, want at most %d", UnlistedPerAddr)
	}
	// Ending one does not let the address open another at once ...
	f.b.done(f.dest, a)
	f.now = f.now.Add(UnlistedWindow - time.Second)
	if c, _ := f.open("203.0.113.1"); c != nil {
		t.Fatalf("an address opened 3 connections in less than %v, want at most %d", UnlistedWindow, UnlistedOpens)
	}
	// ... only when the time has passed.
	f.now = f.now.Add(time.Second)
	if c, _ := f.open("203.0.113.1"); c == nil {
		t.Fatalf("an address holding 1 connection was refused %v after it opened its last two", UnlistedWindow)
	}
	// Another destination has its own count.
	if _, ok := f.b.take(func(peer.ID) bool { return false }, "other", &unlistedConn{addr: "203.0.113.1"}, f.now); !ok {
		t.Fatal("the count of one destination refused a connection to another")
	}
}

func TestUnlistedBudgetFullEndsTheWorst(t *testing.T) {
	f := fixRelayNewBudget()
	var first *unlistedConn
	// 203.0.113.1 to .3 hold two each, .4 and .5 one each: 8.
	for i, addr := range []string{"203.0.113.1", "203.0.113.4", "203.0.113.2", "203.0.113.1", "203.0.113.2", "203.0.113.3", "203.0.113.3", "203.0.113.5"} {
		f.now = f.now.Add(time.Millisecond)
		c, out := f.open(addr)
		if c == nil || out != nil {
			t.Fatalf("connection %d: taken=%v ended=%v, want taken and none ended", i, c != nil, out != nil)
		}
		if i == 0 {
			first = c
		}
	}
	// A newcomer is taken. The connection that ends is the oldest one of
	// an address that holds the most (two), not the oldest of all, which
	// 203.0.113.4 opened second.
	f.now = f.now.Add(time.Millisecond)
	c, out := f.open("198.51.100.1")
	if c == nil {
		t.Fatal("a newcomer was refused when the budget was full")
	}
	if out != first {
		t.Fatalf("ended the connection of %v, want the first one of 203.0.113.1", out)
	}
	if n := f.count(); n != UnlistedPerDest {
		t.Fatalf("%d counted, want %d", n, UnlistedPerDest)
	}
	// A source that a member list names by now is not counted and is
	// never the one that ends.
	f.listed[c.src] = true
	if n := f.count(); n != UnlistedPerDest-1 {
		t.Fatalf("%d counted after one source became a member, want %d", n, UnlistedPerDest-1)
	}
}

// fixRelayAttack runs an attacker with k addresses against one invited
// node for a minute and returns how long the invited node's connection
// stayed open. Before the invited node comes, the attacker fills what it
// can and waits until all its addresses may open again. Then, every 50 ms:
//
//   - renew false: each address opens whatever the relay lets it.
//   - renew true: what pushes the invited node out. The relay ends the
//     oldest connection of the address that holds the most, so the attacker
//     holds one connection for each address, ends those that are older
//     than the invited node's itself and opens them again, and then opens
//     one more.
func fixRelayAttack(k int, renew bool) time.Duration {
	f := fixRelayNewBudget()
	held := map[string][]*unlistedConn{}
	var invited *unlistedConn
	gone := false
	open := func(addr string) bool {
		c, out := f.open(addr)
		if c == nil {
			return false
		}
		held[addr] = append(held[addr], c)
		if out != nil {
			gone = gone || out == invited
			held[out.addr] = slices.DeleteFunc(held[out.addr], func(c *unlistedConn) bool { return c == out })
		}
		return true
	}
	addrs := make([]string, k)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("203.0.113.%d", i+1)
	}
	round := func() {
		older := 0
		for _, addr := range addrs {
			if !renew {
				for len(held[addr]) < UnlistedPerAddr && open(addr) {
				}
				continue
			}
			if len(held[addr]) == 1 && invited != nil && held[addr][0].at.Before(invited.at) {
				f.b.done(f.dest, held[addr][0])
				held[addr] = nil
			}
			if len(held[addr]) == 0 {
				open(addr)
			}
			if len(held[addr]) != 1 || invited != nil && !held[addr][0].at.After(invited.at) {
				older++
			}
		}
		if renew && invited != nil && older == 0 {
			open(addrs[0])
		}
	}
	round()
	f.now = f.now.Add(UnlistedWindow)
	start := f.now
	invited, _ = f.open("invited")
	for f.now.Sub(start) < time.Minute && !gone {
		f.now = f.now.Add(50 * time.Millisecond)
		round()
	}
	return f.now.Sub(start)
}

// What the budget holds against, and what it does not. A joining node
// needs its connection for one exchange with the owner.
func TestUnlistedBudgetAgainstSeveralAddresses(t *testing.T) {
	// Up to 6 addresses: the invited node's connection is never ended. To
	// end it, 8 connections of 8 different addresses must be open and the
	// invited node's must be the oldest of them.
	for k := 1; k <= 6; k++ {
		for _, renew := range []bool{false, true} {
			if d := fixRelayAttack(k, renew); d < time.Minute {
				t.Errorf("%d addresses (renew=%v): the invited node's connection was ended after %v", k, renew, d)
			}
		}
	}
	// Not closed, stated: with 7 addresses or more the attacker ends the
	// invited node's connection as fast as it can send 8 requests. Each
	// time costs it 8 opens, and an address has 2 in 10 s.
	for _, k := range []int{7, 8, 16, 256} {
		d := fixRelayAttack(k, true)
		t.Logf("%d addresses: the invited node's connection was ended after %v", k, d)
		if d > time.Second {
			t.Errorf("%d addresses: the invited node's connection stayed %v; the comment above says it is ended at once: correct what is written about finding S6", k, d)
		}
	}
}

func TestUnlistedBudgetTablesAreBounded(t *testing.T) {
	f := fixRelayNewBudget()
	never := func(peer.ID) bool { return false }
	for i := range 3 * maxRecentOpens {
		c := &unlistedConn{addr: fmt.Sprintf("addr-%d", i)}
		dest := peer.ID(fmt.Sprintf("dest-%d", i%100))
		if _, ok := f.b.take(never, dest, c, f.now); ok {
			f.b.done(dest, c) // the connection ends at once
		} else if i < maxRecentOpens {
			t.Fatalf("open %d was refused before the table was full", i)
		}
	}
	if n := len(f.b.recent); n > maxRecentOpens {
		t.Fatalf("%d addresses remembered, want at most %d", n, maxRecentOpens)
	}
	if n := len(f.b.open); n != 0 {
		t.Fatalf("%d destinations still have connections counted, want 0", n)
	}
	// When the time has passed the table empties and sources are taken again.
	f.now = f.now.Add(UnlistedWindow)
	if c, _ := f.open("203.0.113.1"); c == nil {
		t.Fatal("refused after the remembered opens ran out")
	}
	if n := len(f.b.recent); n != 1 {
		t.Fatalf("%d addresses remembered after the time passed, want 1", n)
	}
}
