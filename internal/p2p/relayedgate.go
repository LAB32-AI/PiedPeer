package p2p

import (
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	circuit "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	manet "github.com/multiformats/go-multiaddr/net"
)

// A connection that comes in through a relay is known to the library's
// limits only by the relay's address: everybody who reaches this node
// through one relay spends the same bucket of new connections (finding
// R2-P2P-2). So the node decides about such a connection itself, in the
// gater, which is asked before the handshake and before the limits are
// (go-libp2p v0.55.0: net/upgrader gatedMaListener.Accept).
//
// What is known at that point:
//
//   - The relay: the peer at the other end of the connection the request
//     came over. That one is proven (it had its own handshake).
//   - The source: what the relay says (circuitv2/client Conn.RemoteAddr).
//     Nobody has proven it yet. The library takes such a request from
//     any connected peer, whether this node waits on it or not
//     (circuitv2/client handleStreamV2), so any connected peer could play
//     relay and name whom it likes.
//
// So:
//
//   - The relay must be one of this node's relays (relaySet): its own,
//     a group's, an invite's. A connection "through" anybody else is
//     refused. A real one cannot come that way: this node asks only its
//     relays for a slot (relaySource), and a relay connects nobody to a
//     node that has no slot on it.
//   - A source that would be refused after the handshake anyway (in no
//     group of ours and no invite open, or through a relay that is not its
//     group's) is refused now.
//   - Everything is counted for each relay apart. Through one relay a
//     member has a bucket of its own (relayedBurst, one back every
//     relayedEvery); sources in no group, while an invite is open, share
//     one (relayedOthersBurst, relayedOthersRate: peer IDs cost nothing,
//     so they are not told apart here; the relay bounds each of their
//     addresses, relaybudget.go); and all sources together have one
//     (relayedAllBurst, relayedAllRate).
//
// A peer can therefore spend only what belongs to connections through
// itself. A relay that names a member falsely spends that member's bucket
// for connections through this relay and no other; a relay can refuse or
// delay what goes through it anyway. A connection through a relay on a
// loopback address is not counted, as the library does not count loopback.
//
// The numbers fit into each other, so that a narrower bucket cannot use
// up a wider one alone: the relay's address has 256 and 8 a second from
// the resource manager (connRates), for both directions; of that, what
// comes in through the relay has 128 and 4 a second; of that, sources in
// no group have 32 and 2 a second, which leaves 2 a second for members,
// each of whom has 16 and one every 5 s.
const (
	// One connecting attempt arrives as one connection for each address
	// of the relay that the source dials through (TCP and QUIC, IPv4 and
	// IPv6: up to 4), so 16 are four attempts in one moment.
	relayedBurst = 16
	relayedEvery = 5 * time.Second
	// Sources in no group, through one relay. A relay lets one address
	// open 2 connections in 10 s to one destination (UnlistedOpens): 0.2
	// a second, so one address cannot keep this bucket empty.
	relayedOthersBurst = 32
	relayedOthersRate  = 2
	// All sources through one relay.
	relayedAllBurst = 2 * connsPerRelayAddress
	relayedAllRate  = 4
	// relayedSources bounds the table of one relay: above it, sources
	// whose bucket is full again are forgotten. Only members get an entry.
	relayedSources = 1024
)

type relayedGate struct {
	mu     sync.Mutex
	relays map[peer.ID]*relayedRelay
}

// relayedRelay is what came in through one relay.
type relayedRelay struct {
	all, others relayedBucket
	members     map[peer.ID]*relayedBucket
	sweepAt     int
}

// relayedBucket holds what was spent; rate comes back every second.
type relayedBucket struct {
	spent float64
	at    time.Time
}

// has reports whether one more fits into a bucket of burst.
func (b *relayedBucket) has(now time.Time, burst int, rate float64) bool {
	if d := now.Sub(b.at); d > 0 {
		b.spent = max(0, b.spent-d.Seconds()*rate)
		b.at = now
	}
	return b.spent+1 <= float64(burst)
}

// take spends one connection through relay r of a member, or of those in
// no group. Nothing is spent when it is refused.
func (g *relayedGate) take(r, p peer.ID, member bool, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	rr := g.relays[r]
	if rr == nil {
		if g.relays == nil {
			g.relays = map[peer.ID]*relayedRelay{}
		}
		// Relays are few (relaySet); those that left are forgotten when
		// nothing is counted for them any more.
		for id, old := range g.relays {
			if old.all.has(now, relayedAllBurst, relayedAllRate); old.all.spent == 0 {
				delete(g.relays, id)
			}
		}
		rr = &relayedRelay{members: map[peer.ID]*relayedBucket{}}
		g.relays[r] = rr
	}
	if !rr.all.has(now, relayedAllBurst, relayedAllRate) {
		return false
	}
	b, burst, rate := &rr.others, relayedOthersBurst, float64(relayedOthersRate)
	if member {
		burst, rate = relayedBurst, 1/relayedEvery.Seconds()
		if b = rr.members[p]; b == nil {
			if len(rr.members) >= max(rr.sweepAt, relayedSources) {
				for id, old := range rr.members {
					if old.has(now, burst, rate); old.spent == 0 {
						delete(rr.members, id)
					}
				}
				rr.sweepAt = 2 * len(rr.members)
			}
			b = &relayedBucket{}
			rr.members[p] = b
		}
	}
	if !b.has(now, burst, rate) {
		return false
	}
	b.spent++
	rr.all.spent++
	return true
}

// relayedSource returns who asked for an incoming relayed connection, as
// the relay named it. c is what the library hands to InterceptAccept.
func relayedSource(c network.ConnMultiaddrs) (peer.ID, bool) {
	rc, ok := c.(interface{ RemoteAddr() net.Addr })
	if !ok {
		return "", false
	}
	na, ok := rc.RemoteAddr().(*circuit.NetAddr)
	if !ok {
		return "", false
	}
	p, err := peer.Decode(na.Remote)
	return p, err == nil
}

// acceptRelayed decides about an incoming connection before the handshake
// and before the resource manager counts it. A connection that does not
// come through a relay passes.
func (h *Host) acceptRelayed(c network.ConnMultiaddrs) bool {
	remote := c.RemoteMultiaddr()
	r, relayed := relayOf(remote)
	if !relayed || !h.ready.Load() {
		return true
	}
	if !h.isRelay(r) {
		return false
	}
	src, named := relayedSource(c)
	member := named && h.allowed(src)
	if named {
		// What InterceptSecured decides after the handshake.
		if !member && !h.groups.HasOpenInvites() || !h.RelayOK(r, src) {
			return false
		}
	}
	if ip, err := manet.ToIP(remote); err == nil {
		if a, ok := netip.AddrFromSlice(ip); ok && a.Unmap().IsLoopback() {
			return true
		}
	}
	return h.relayed.take(r, src, member, time.Now())
}
