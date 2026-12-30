package p2p

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	circuit "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	ma "github.com/multiformats/go-multiaddr"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// Finding R2-P2P-2. The limits on new connections are those of the
// library's resource manager, which sees an address and nothing else, and
// it does not count loopback. A test with real connections would have to
// come from many addresses that are not loopback, so these tests ask the
// resource manager a relay and a node really build, the way the library's
// listeners ask it (OpenConnection with the remote address).

// fix3RelaysManager returns the resource manager of a relay server with
// room for a group of 4,096 (NewRelay with max_reservations = 4096 and the
// default 128 connections for one peer).
func fix3RelaysManager(t *testing.T) network.ResourceManager {
	t.Helper()
	const reservations, circuits = 4096, 128
	opt, err := streamLimits(2*circuits+32, min(reservations*circuits+256, 1<<17), reservations*2+512, nil)
	if err != nil {
		t.Fatal(err)
	}
	var cfg libp2p.Config
	if err := opt(&cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cfg.ResourceManager.Close() })
	return cfg.ResourceManager
}

// fix3RelaysOpen asks for n new connections from addr, each ended at
// once, and returns how many were given.
func fix3RelaysOpen(mgr network.ResourceManager, addr string, n int) (given int) {
	a := ma.StringCast(addr)
	for i := 0; i < n; i++ {
		if sc, err := mgr.OpenConnection(network.DirInbound, true, a); err == nil {
			given++
			sc.Done()
		}
	}
	return given
}

// One address that asks for connections all the time gets its own 64 and
// one every 2 s. While it goes on, every member of a group of 4,096 that
// comes back after the relay was started again, each from an address of
// its own and with two attempts (TCP and QUIC), is taken at once: the
// limiter makes none of them wait. The same for a node.
func TestConnRate_OneAddressDoesNotDelayOthers(t *testing.T) {
	for name, mgr := range map[string]network.ResourceManager{
		"relay": fix3RelaysManager(t),
		"node":  rev2P2PNodeLimits(t, netip.MustParseAddr("198.51.100.9")),
	} {
		t.Run(name, func(t *testing.T) {
			const attacker = "/ip4/203.0.113.66/tcp/4801"
			if n := fix3RelaysOpen(mgr, attacker, 10000); n != connBurstPerAddress {
				t.Fatalf("one address got %d of 10,000 connections, want %d", n, connBurstPerAddress)
			}
			stop, done := make(chan struct{}), make(chan int)
			go func() { // the address goes on while the members connect
				n := 0
				for {
					select {
					case <-stop:
						done <- n
						return
					default:
						n += fix3RelaysOpen(mgr, attacker, 100)
					}
				}
			}()
			start := time.Now()
			refused := 0
			for i := 0; i < 4096; i++ {
				addr := fmt.Sprintf("/ip4/10.%d.%d.7/tcp/4801", i/256, i%256)
				if i%2 == 1 { // half of them with IPv6, each in a /48 of its own
					addr = fmt.Sprintf("/ip6/2001:db8:%x::7/udp/4801/quic-v1", i)
				}
				refused += 2 - fix3RelaysOpen(mgr, addr, 2)
			}
			took := time.Since(start)
			close(stop)
			more := <-done
			t.Logf("4,096 members, two attempts each: %d refused, %v; the other address got %d more meanwhile", refused, took, more)
			if refused != 0 {
				t.Errorf("%d attempts of members at other addresses were refused while one address asked for connections", refused)
			}
			// No member waits for a bucket; the bound is what 8,192 calls
			// take on this machine, far below a second each.
			if took > 20*time.Second {
				t.Errorf("4,096 members were taken in %v", took)
			}
			if more > 1+int(took.Seconds()*connRatePerAddress)+1 {
				t.Errorf("the address got %d more connections in %v, want one every 2 s", more, took)
			}
		})
	}
}

// 64 members at 64 addresses come back in one moment: all are taken at
// once. 32 members behind one address (as many as may be connected from
// one address), two attempts each: taken at once as well; what comes after
// waits 2 s for each connection.
func TestConnRate_MembersComeBackAtOnce(t *testing.T) {
	mgr := fix3RelaysManager(t)
	start := time.Now()
	for i := 0; i < 64; i++ {
		if n := fix3RelaysOpen(mgr, fmt.Sprintf("/ip4/192.0.2.%d/tcp/4801", i+1), 2); n != 2 {
			t.Fatalf("member %d at an address of its own: %d of 2 attempts taken", i, n)
		}
	}
	const office = "/ip4/198.51.100.77/tcp/4801"
	if n := fix3RelaysOpen(mgr, office, 2*connsPerAddress+10); n != 2*connsPerAddress {
		t.Fatalf("32 members behind one address, two attempts each, and 10 more: %d taken, want %d", n, 2*connsPerAddress)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("took %v", took)
	}
	time.Sleep(time.Duration(float64(time.Second)/connRatePerAddress) + 200*time.Millisecond)
	if n := fix3RelaysOpen(mgr, office, 10); n != 1 {
		t.Fatalf("2 s later the address got %d connections, want 1", n)
	}
}

// IPv6: an address is a /64 network. One /64 that asks all the time does
// not use up what its /48 gets, so another /64 of the same /48 is taken;
// many /64s of one /48 together get what the /48 gets, and another /48
// loses nothing by that.
func TestConnRate_IPv6Networks(t *testing.T) {
	mgr := fix3RelaysManager(t)
	if n := fix3RelaysOpen(mgr, "/ip6/2001:db8:1:1::1/tcp/4801", 10000); n != connBurstPerAddress {
		t.Fatalf("one /64 got %d connections, want %d", n, connBurstPerAddress)
	}
	if n := fix3RelaysOpen(mgr, "/ip6/2001:db8:1:1:ffff::2/tcp/4801", 10); n != 0 {
		t.Fatalf("another address of the same /64 got %d connections, want none", n)
	}
	if n := fix3RelaysOpen(mgr, "/ip6/2001:db8:1:2::1/tcp/4801", 2); n != 2 {
		t.Fatalf("a member in the next /64 of the same /48: %d of 2 attempts taken", n)
	}
	// Somebody who has the whole /48: 65,536 networks of 64 each.
	all := connBurstPerAddress + 2
	for i := 3; i < 3+1000; i++ {
		all += fix3RelaysOpen(mgr, fmt.Sprintf("/ip6/2001:db8:1:%x::1/tcp/4801", i), connBurstPerAddress)
	}
	if all < connBurstPerIPv6Net48 || all > connBurstPerIPv6Net48+4 { // a few come back while the loop runs
		t.Fatalf("1,002 /64 networks of one /48 got %d connections, want %d", all, connBurstPerIPv6Net48)
	}
	if n := fix3RelaysOpen(mgr, "/ip6/2001:db8:2:1::1/tcp/4801", 2); n != 2 {
		t.Fatalf("a member in another /48: %d of 2 attempts taken", n)
	}
}

// fix3RelaysConn is an incoming relayed connection as the library hands it
// to InterceptAccept: the address of the relay, and the source as the
// relay named it.
type fix3RelaysConn struct {
	relayAddr string
	relay     peer.ID
	src       peer.ID
}

func (c fix3RelaysConn) LocalMultiaddr() ma.Multiaddr { return ma.StringCast("/ip4/192.0.2.1/tcp/1") }
func (c fix3RelaysConn) RemoteMultiaddr() ma.Multiaddr {
	return ma.StringCast(fmt.Sprintf("%s/p2p/%s/p2p-circuit", c.relayAddr, c.relay))
}
func (c fix3RelaysConn) RemoteAddr() net.Addr {
	return &circuit.NetAddr{Relay: c.relay.String(), Remote: c.src.String()}
}

// fix3RelaysHost is a Host that is not started, with what acceptRelayed
// looks at: its groups, a relay from its config file, and one peer it may
// talk to (as the owner is for a node that joins).
func fix3RelaysHost(t *testing.T, relay, known peer.ID) *Host {
	t.Helper()
	dir := t.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	set, err := group.Load(id, st, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &Host{groups: set, self: id.ID, relays: map[peer.ID]peer.AddrInfo{relay: {ID: relay}},
		joinTarget: known, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	h.ready.Store(true)
	return h
}

// A node decides about a connection through a relay before the handshake
// and before the resource manager counts it. Somebody who is in no group
// spends nothing of what the relay's address gets; a known peer spends a
// bucket of its own; while an invite is open, those in no group share one
// bucket and take nothing from a known peer.
func TestConnRate_RelayedSourcesAreCountedApart(t *testing.T) {
	relayID, known := reviewP2PPeer(t), reviewP2PPeer(t)
	h := fix3RelaysHost(t, relayID, known)
	const relayAddr = "/ip4/198.51.100.9/tcp/4801"
	mgr := rev2P2PNodeLimits(t, netip.MustParseAddr("198.51.100.9"))
	// As gatedMaListener.Accept does: the gater, then the resource manager.
	accept := func(src peer.ID) bool {
		c := fix3RelaysConn{relayAddr, relayID, src}
		if !h.acceptRelayed(c) {
			return false
		}
		sc, err := mgr.OpenConnection(network.DirInbound, false, c.RemoteMultiaddr())
		if err != nil {
			return false
		}
		sc.Done()
		return true
	}
	// No invite is open: 10,000 connections of strangers, none taken.
	for i := 0; i < 10000; i++ {
		if accept(reviewP2PPeer(t)) { // an ID costs nothing
			t.Fatalf("connection %d of a peer in no group was taken", i)
		}
	}
	// The known peer: its 16, then refused.
	taken := 0
	for i := 0; i < 100; i++ {
		if accept(known) {
			taken++
		}
	}
	if taken != relayedBurst {
		t.Fatalf("a known peer got %d connections through the relay in one moment, want %d", taken, relayedBurst)
	}
	// An invite is open: strangers share 32.
	g, err := h.groups.Create("g", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := g.CreateInvite(time.Hour, 1, nil); err != nil {
		t.Fatal(err)
	}
	taken = 0
	for i := 0; i < 2000; i++ {
		if accept(reviewP2PPeer(t)) {
			taken++
		}
	}
	if taken < relayedOthersBurst || taken > relayedOthersBurst+2 { // 2 a second come back while the loop runs
		t.Fatalf("peers in no group got %d connections through the relay while an invite was open, want %d together", taken, relayedOthersBurst)
	}
	// Another known peer has lost nothing, and the node's own dials
	// through the relay neither: the relay's address has 256, of which 48
	// are spent.
	other := reviewP2PPeer(t)
	h.mu.Lock()
	h.joinTarget = other
	h.mu.Unlock()
	if !accept(other) {
		t.Fatal("a known peer was refused after strangers had used up their bucket")
	}
	via := fix3RelaysConn{relayAddr, relayID, other}.RemoteMultiaddr()
	for i := 0; i < connsPerRelayAddress; i++ {
		sc, err := mgr.OpenConnection(network.DirOutbound, false, via)
		if err != nil {
			t.Fatalf("the node's dial %d through its relay: %v", i, err)
		}
		sc.Done()
	}
	// A relay on a loopback address is not counted, as in the library.
	for i := 0; i < 200; i++ {
		if !h.acceptRelayed(fix3RelaysConn{"/ip4/127.0.0.1/tcp/4801", relayID, other}) {
			t.Fatalf("connection %d through a relay on loopback was refused", i)
		}
	}
	// A direct connection is not looked at here.
	if !h.acceptRelayed(fix3RelaysDirect{}) {
		t.Fatal("a direct connection was refused")
	}
}

type fix3RelaysDirect struct{}

func (fix3RelaysDirect) LocalMultiaddr() ma.Multiaddr { return ma.StringCast("/ip4/192.0.2.1/tcp/1") }
func (fix3RelaysDirect) RemoteMultiaddr() ma.Multiaddr {
	return ma.StringCast("/ip4/203.0.113.5/tcp/2")
}

// The bucket of a source gets one connection back every 5 s, and the
// table of sources does not grow without bound.
func TestConnRate_RelayedBucketAndTable(t *testing.T) {
	var g relayedGate
	now := time.Unix(1_800_000_000, 0)
	r, p := peer.ID("relay"), peer.ID("member")
	for i := 0; i < relayedBurst; i++ {
		if !g.take(r, p, true, now) {
			t.Fatalf("connection %d refused", i)
		}
	}
	if g.take(r, p, true, now.Add(relayedEvery-time.Second)) {
		t.Fatal("a connection was given before one had come back")
	}
	if !g.take(r, p, true, now.Add(relayedEvery+time.Second)) || g.take(r, p, true, now.Add(relayedEvery+time.Second)) {
		t.Fatal("want one connection after 5 s, and one only")
	}
	// 100,000 sources, one connection each, 1 s apart (all sources
	// together get 4 a second): an entry is forgotten when its bucket is
	// full again (5 s).
	for i := 0; i < 100000; i++ {
		now = now.Add(time.Second)
		if !g.take(r, peer.ID(fmt.Sprintf("m%d", i)), true, now) {
			t.Fatalf("source %d refused", i)
		}
		if len(g.relays[r].members) > 2*relayedSources+2 {
			t.Fatalf("the table holds %d sources after %d", len(g.relays[r].members), i)
		}
	}
	// Relays that left are forgotten as well.
	for i := 0; i < 1000; i++ {
		now = now.Add(time.Minute)
		g.take(peer.ID(fmt.Sprintf("r%d", i)), p, true, now)
	}
	if len(g.relays) > 2 {
		t.Fatalf("%d relays remembered, want the last ones only", len(g.relays))
	}
}

// The source of a relayed connection is what the relay says, before
// anybody has proven it. A member M that plays relay and names member V
// as the source, as often as it likes, takes nothing from V: M is not
// one of the node's relays, so every such connection is refused. And
// when M is one of the node's relays (a member's node can be one), it
// spends what belongs to connections through M: V is still taken through
// the other relay, and so is everybody else.
func TestConnRate_NamingAnotherMemberDoesNotLockItOut(t *testing.T) {
	relayID, v := reviewP2PPeer(t), reviewP2PPeer(t)
	h := fix3RelaysHost(t, relayID, v) // V is the peer the node talks to
	m := reviewP2PPeer(t)
	for i := 0; i < 10000; i++ {
		if h.acceptRelayed(fix3RelaysConn{"/ip4/203.0.113.80/tcp/4801", m, v}) {
			t.Fatalf("connection %d through a peer that is not a relay of this node was taken", i)
		}
	}
	if len(h.relayed.relays) != 0 {
		t.Fatal("something was counted for a peer that is not a relay of this node")
	}
	// M is a relay of this node too.
	h.relays[m] = peer.AddrInfo{ID: m}
	lied := 0
	for i := 0; i < 10000; i++ {
		if h.acceptRelayed(fix3RelaysConn{"/ip4/203.0.113.80/tcp/4801", m, v}) {
			lied++
		}
	}
	if lied != relayedBurst {
		t.Fatalf("relay M got %d connections taken in V's name, want V's %d through M", lied, relayedBurst)
	}
	for i := 0; i < relayedBurst; i++ {
		if !h.acceptRelayed(fix3RelaysConn{"/ip4/198.51.100.9/tcp/4801", relayID, v}) {
			t.Fatalf("V's connection %d through the other relay was refused after M had named V %d times", i, 10000)
		}
	}
}

// Somebody in no group asks for connections to a node whose invite is
// open, through relay 1, all the time, from one address. A relay lets one
// address open 2 connections in 10 s to one destination (UnlistedOpens),
// and peers in no group together have 32 and 2 a second at the node: the
// bucket never runs empty, so a node that holds the invite and joins
// through the same relay is taken at its first attempt, whenever it comes.
// This runs an hour of that, at 8 connections in 10 s: what an "open"
// relay let one address open until that mode was removed on 2026-12-29,
// four times what a relay lets it open now. The number is kept so that
// the test asks no less than it did.
//
// When the relay does not bound the address (it is not ours, or the
// source has many addresses), joining through that relay waits; joining
// through relay 2, and every member through relay 1, lose nothing.
func TestConnRate_OneStrangerDoesNotKeepOthersFromJoining(t *testing.T) {
	var g relayedGate
	r1, r2 := peer.ID("relay 1"), peer.ID("relay 2")
	now := time.Unix(1_800_000_000, 0)
	perSecond := 8 / UnlistedWindow.Seconds()
	step := time.Duration(float64(time.Second) / perSecond)
	for i := 0; i < int(3600*perSecond); i++ {
		now = now.Add(step)
		g.take(r1, "stranger", false, now)
		if i%7 == 0 { // somebody with the invite, at any moment
			if !g.take(r1, "invited", false, now) {
				t.Fatalf("after %v of one address asking as fast as a relay lets it, a peer that joins was refused", time.Duration(i)*step)
			}
		}
	}
	// A relay that bounds nothing: 1,000 a second for a minute.
	taken := 0
	for i := 0; i < 60000; i++ {
		now = now.Add(time.Millisecond)
		if g.take(r1, "stranger", false, now) {
			taken++
		}
	}
	if want := relayedOthersBurst + 60*relayedOthersRate; taken > want {
		t.Fatalf("peers in no group got %d connections through one relay in a minute, want at most %d", taken, want)
	}
	if !g.take(r2, "invited", false, now) {
		t.Fatal("a peer that joins through relay 2 was refused because of what came through relay 1")
	}
	for i := 0; i < relayedBurst; i++ {
		if !g.take(r1, "member", true, now) {
			t.Fatalf("a member's connection %d through relay 1 was refused because of peers in no group", i)
		}
	}
	// All sources of one relay together: 128, then 4 a second.
	taken = 0
	for i := 0; i < 1000; i++ {
		if g.take(r2, peer.ID(fmt.Sprintf("m%d", i)), true, now) {
			taken++
		}
	}
	if taken != relayedAllBurst-1 {
		t.Fatalf("1,000 members got %d connections through one relay in one moment, want %d", taken, relayedAllBurst-1)
	}
}

// fix3RelaysRecorder is a gater that lets everything through and notes
// what relayedSource reads from the connections it is asked about.
type fix3RelaysRecorder struct {
	mu   sync.Mutex
	seen []peer.ID
}

func (r *fix3RelaysRecorder) InterceptPeerDial(peer.ID) bool               { return true }
func (r *fix3RelaysRecorder) InterceptAddrDial(peer.ID, ma.Multiaddr) bool { return true }
func (r *fix3RelaysRecorder) InterceptAccept(c network.ConnMultiaddrs) bool {
	if _, relayed := relayOf(c.RemoteMultiaddr()); relayed {
		p, ok := relayedSource(c)
		if !ok {
			p = "not named"
		}
		r.mu.Lock()
		r.seen = append(r.seen, p)
		r.mu.Unlock()
	}
	return true
}
func (r *fix3RelaysRecorder) InterceptSecured(network.Direction, peer.ID, network.ConnMultiaddrs) bool {
	return true
}
func (r *fix3RelaysRecorder) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) {
	return true, 0
}

// What acceptRelayed relies on, with the library itself: for a connection
// that comes in through a relay, the gater is handed a connection that
// names the source, before the handshake.
func TestConnRate_LibraryNamesTheSourceOfARelayedConnection(t *testing.T) {
	rh, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay(), libp2p.ForceReachabilityPublic())
	if err != nil {
		t.Fatal(err)
	}
	defer rh.Close()
	if _, err := relay.New(rh); err != nil {
		t.Fatal(err)
	}
	rec := &fix3RelaysRecorder{}
	dest, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.ConnectionGater(rec), libp2p.EnableRelay())
	if err != nil {
		t.Fatal(err)
	}
	defer dest.Close()
	src, err := libp2p.New(libp2p.NoListenAddrs, libp2p.EnableRelay())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	relayInfo := peer.AddrInfo{ID: rh.ID(), Addrs: rh.Addrs()}
	if err := dest.Connect(ctx, relayInfo); err != nil {
		t.Fatal(err)
	}
	if _, err := circuit.Reserve(ctx, dest, relayInfo); err != nil {
		t.Fatal(err)
	}
	if err := src.Connect(ctx, relayInfo); err != nil {
		t.Fatal(err)
	}
	via := ma.StringCast(fmt.Sprintf("%s/p2p/%s/p2p-circuit", rh.Addrs()[0], rh.ID()))
	if err := src.Connect(ctx, peer.AddrInfo{ID: dest.ID(), Addrs: []ma.Multiaddr{via}}); err != nil {
		t.Fatal(err)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.seen) == 0 {
		t.Fatal("the gater was not asked about the relayed connection")
	}
	for _, p := range rec.seen {
		if p != src.ID() {
			t.Fatalf("the gater read the source %q, want %s", p, src.ID())
		}
	}
}

// A relay that is dialled by a DNS name has no IP address for the resource
// manager. The library counts all such dials as one network: 64 at once,
// then one every 2 s, for the node's own dials through such relays.
func TestConnRate_RelayNamedByDNS(t *testing.T) {
	mgr := rev2P2PNodeLimits(t, netip.MustParseAddr("198.51.100.9"))
	via := ma.StringCast(fmt.Sprintf("/dns4/relay.example/tcp/4801/p2p/%s/p2p-circuit", reviewP2PPeer(t)))
	given := 0
	for i := 0; i < 100; i++ {
		if sc, err := mgr.OpenConnection(network.DirOutbound, false, via); err == nil {
			given++
			sc.Done()
		}
	}
	if given != connBurstPerAddress {
		t.Fatalf("%d of 100 dials through a relay named by DNS were given, want %d", given, connBurstPerAddress)
	}
}

// A relay lets one address open 2 relayed connections to one destination
// in 10 s when the address belongs to nobody on a member list. (Until
// 2026-12-29 this test was about the "open" mode's 8 for everybody; the
// mode is gone and the rule that is left is looked at in the same way.)
func TestConnRate_RelayBoundsAnAddress(t *testing.T) {
	b := &relayBudget{}
	now := time.Unix(1_800_000_000, 0)
	dest := peer.ID("owner")
	open := func(addr string, d peer.ID) bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.opened(openKey{d, addr}, now)
	}
	n := 0
	for i := 0; i < 100; i++ {
		if open("203.0.113.5", dest) {
			n++
		}
	}
	if n != UnlistedOpens {
		t.Fatalf("one address opened %d connections to one destination, want %d", n, UnlistedOpens)
	}
	if !open("203.0.113.6", dest) || !open("203.0.113.5", "another member") {
		t.Fatal("another address, or another destination, was refused")
	}
	now = now.Add(UnlistedWindow + time.Second)
	if !open("203.0.113.5", dest) {
		t.Fatal("refused after the window had passed")
	}
}
