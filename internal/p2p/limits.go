package p2p

import (
	"log/slog"
	"net/netip"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/x/rate"
	manet "github.com/multiformats/go-multiaddr/net"
)

// What a node asks of circuitLimits. A relay server computes its numbers
// from its own settings (NewRelay).
const (
	// nodeCircuitStreamsPerPeer: relay streams with one peer.
	nodeCircuitStreamsPerPeer = 1024
	// nodeCircuitStreams: relay streams altogether.
	nodeCircuitStreams = 4096
	// nodeConns: connections the node may hold.
	nodeConns = 2304
)

// transientConns is how many of conns connections may be open at once
// without the other side having said who it is.
func transientConns(conns int) int { return conns / 4 }

// Connections of one address, open at once, incoming and outgoing together.
// The library's own numbers are 8 for an IPv4 address, 8 for an IPv6 /56
// network and 64 for an IPv6 /48 network; they do not fit a group: members
// behind one address (a home, an office, a VPN exit) are separate peers,
// and every connection through a relay counts as a connection of the
// relay's address (finding S7). Loopback has no limit, as in the library.
const (
	// connsPerAddress: any IPv4 address, any IPv6 /56 network.
	connsPerAddress = 32
	// connsPerIPv6Net48: an IPv6 /48 network, 8 times the above as in the library.
	connsPerIPv6Net48 = 8 * connsPerAddress
	// connsPerRelayAddress: an address of one of the node's own relays.
	connsPerRelayAddress = 64
)

// relayIPs returns the IP addresses of relays, each once. A relay named by
// a DNS name has none here and gets the limit of any other address.
func relayIPs(relays map[peer.ID]peer.AddrInfo) []netip.Addr {
	seen := map[netip.Addr]bool{}
	var out []netip.Addr
	for _, ai := range relays {
		for _, a := range ai.Addrs {
			ip, err := manet.ToIP(a)
			if err != nil {
				continue
			}
			addr, ok := netip.AddrFromSlice(ip)
			if !ok {
				continue
			}
			if addr = addr.Unmap(); !seen[addr] {
				seen[addr] = true
				out = append(out, addr)
			}
		}
	}
	return out
}

// How fast new connections are taken, incoming and outgoing together
// (finding R2-P2P-2; the owner's decision D2 was changed on 2026-12-28).
// Every limit is a bucket: it holds "burst" connections and gets one back
// every 1/rate seconds. A connection that is refused by a narrower bucket
// takes nothing from a wider one (x/rate.Limiter.Allow), and there is no
// bucket for everybody: what one address does costs another address
// nothing. What an address cannot be told apart from is the others behind
// it (a home, an office, a VPN exit) and, with IPv6, its network.
//
// The library's own numbers were 16 and one every 5 s for an IPv4 address
// and an IPv6 /56 network, also for the address of a relay, which stands
// for every connection through that relay.
//
// The burst of a bucket is twice what may be open at once (as in the
// library): members behind one address that all come back after a relay
// was started again, each with a TCP and a QUIC attempt, are taken in the
// first moment. The rates grow with the network, so that one /64 cannot
// take all that its /48 gets.
const (
	// An IPv4 address, an IPv6 /64 network: 64, then one every 2 s.
	connBurstPerAddress = 2 * connsPerAddress
	connRatePerAddress  = 0.5
	// An IPv6 /48 network: 512, then two a second.
	connBurstPerIPv6Net48 = 2 * connsPerIPv6Net48
	connRatePerIPv6Net48  = 2
	// An address of one of the node's own relays, known at start. All
	// connections through that relay, both ways, and the connection to
	// the relay count here: 256, then 8 a second. Who may spend it from
	// outside is bounded for each source before (relayedGate).
	connBurstPerRelayAddress = 4 * connsPerRelayAddress
	connRatePerRelayAddress  = 8
)

// connRates returns the limiter of new connections for the numbers above.
// Loopback has no limit, as in the library. An address that is not an IP
// address (a relay dialled by a DNS name) is counted by the library as one
// IPv6 network of its own.
func connRates(relays []netip.Addr) *rate.Limiter {
	prefixes := []rate.PrefixLimit{
		{Prefix: netip.MustParsePrefix("127.0.0.0/8")},
		{Prefix: netip.MustParsePrefix("::1/128")},
	}
	for _, ip := range relays {
		if ip.IsLoopback() {
			continue
		}
		prefixes = append(prefixes, rate.PrefixLimit{Prefix: netip.PrefixFrom(ip, ip.BitLen()),
			Limit: rate.Limit{RPS: connRatePerRelayAddress, Burst: connBurstPerRelayAddress}})
	}
	one := rate.Limit{RPS: connRatePerAddress, Burst: connBurstPerAddress}
	return &rate.Limiter{
		NetworkPrefixLimits: prefixes,
		SubnetRateLimiter: rate.SubnetLimiter{
			IPv4SubnetLimits: []rate.SubnetLimit{{PrefixLength: 32, Limit: one}},
			IPv6SubnetLimits: []rate.SubnetLimit{
				{PrefixLength: 64, Limit: one},
				{PrefixLength: 48, Limit: rate.Limit{RPS: connRatePerIPv6Net48, Burst: connBurstPerIPv6Net48}},
			},
			GracePeriod: time.Minute,
		},
	}
}

// addressLimits returns the library's options for the limits above. The
// library takes them only when the resource manager is built: a relay that
// the node learns of later (a roster, an invite) has the limits of any
// other address until the node is started again.
func addressLimits(relays []netip.Addr) []rcmgr.Option {
	return append(countLimits(relays), rcmgr.WithConnRateLimiters(connRates(relays)))
}

// countLimits are the limits on how many connections of one address are
// open at once.
func countLimits(relays []netip.Addr) []rcmgr.Option {
	// The lists of the library, which leave loopback without a limit, and
	// one entry for each relay address.
	v4 := append([]rcmgr.NetworkPrefixLimit{}, rcmgr.DefaultNetworkPrefixLimitV4...)
	v6 := append([]rcmgr.NetworkPrefixLimit{}, rcmgr.DefaultNetworkPrefixLimitV6...)
	for _, ip := range relays {
		if ip.IsLoopback() {
			continue // an entry of its own would put a limit where there is none
		}
		l := rcmgr.NetworkPrefixLimit{Network: netip.PrefixFrom(ip, ip.BitLen()), ConnCount: connsPerRelayAddress}
		if ip.Is4() {
			v4 = append(v4, l)
		} else {
			v6 = append(v6, l)
		}
	}
	return []rcmgr.Option{
		rcmgr.WithLimitPerSubnet(
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 32, ConnCount: connsPerAddress}},
			[]rcmgr.ConnLimitPerSubnet{{PrefixLength: 56, ConnCount: connsPerAddress}, {PrefixLength: 48, ConnCount: connsPerIPv6Net48}}),
		rcmgr.WithNetworkPrefixLimit(v4, v6),
	}
}

// logLimits writes the numbers given to circuitLimits once, at start.
func logLimits(log *slog.Logger, perPeer, total, conns, relays int) {
	log.Info("connection limits", "relay_streams_per_peer", perPeer, "relay_streams", total,
		"connections", conns, "connections_not_yet_identified", transientConns(conns),
		"connections_per_address", connsPerAddress, "connections_per_relay_address", connsPerRelayAddress,
		"relay_addresses_with_that_limit", relays,
		"new_connections_per_address", connBurstPerAddress, "then_per_second", connRatePerAddress,
		"new_connections_per_relay_address", connBurstPerRelayAddress, "then_per_second_for_a_relay", connRatePerRelayAddress)
}

// circuitLimits returns the resource manager of a node or a relay server:
// resourceManager with the limits for each address. relays are the IP
// addresses of the node's relays, as known at start.
func circuitLimits(perPeer, total, conns int, relays ...netip.Addr) (libp2p.Option, error) {
	return streamLimits(perPeer, total, conns, nil, relays...)
}

// streamLimits is circuitLimits with the limits of streams for each of
// our protocols (resourceManagerWith).
func streamLimits(perPeer, total, conns int, streams map[protocol.ID]int, relays ...netip.Addr) (libp2p.Option, error) {
	mgr, err := resourceManagerWith(perPeer, total, conns, streams, addressLimits(relays)...)
	if err != nil {
		return nil, err
	}
	return libp2p.ResourceManager(mgr), nil
}

// resourceManager returns libp2p's resource limits with room for relayed
// connections: perPeer of them with one peer, total of them altogether.
//
// libp2p's own defaults allow 64 relay streams with one peer and 128 on
// one side of a relayed connection. A member who cannot be dialled holds
// one relayed connection to every other such member (two, when both dial
// at the same moment), so with those defaults a group of about 40 such
// members no longer connects completely. Found by the simulation of 50
// nodes behind one relay (2026-12-26).
//
// conns is how many connections the node may hold. The library's default
// follows the machine's memory: 576 incoming connections with 64 GB, about
// 130 with 4 GB. A relay for a group of 1,000, or the owner of such a
// group while members join, needs more than that, whatever the machine.
// Found by the simulation of 1,000 nodes (2026-12-26): 424 nodes could
// not connect to the relay.
func resourceManager(perPeer, total, conns int, opts ...rcmgr.Option) (network.ResourceManager, error) {
	return resourceManagerWith(perPeer, total, conns, nil, opts...)
}

// resourceManagerWith is resourceManager with a limit of our own on how
// many streams one peer may have open towards this node for each protocol
// of ours (see nodeStreams). The library's default is the same for every
// protocol, 64 and more with the machine's memory (96 were measured,
// docs/SECURITY-REVIEW.md S4). Streams this node opens itself keep the
// library's default.
func resourceManagerWith(perPeer, total, conns int, streams map[protocol.ID]int, opts ...rcmgr.Option) (network.ResourceManager, error) {
	cfg := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&cfg)
	none := rcmgr.BaseLimitIncrease{}
	one := func(n int) rcmgr.BaseLimit {
		return rcmgr.BaseLimit{StreamsInbound: n, StreamsOutbound: n, Streams: 2 * n, Memory: int64(n) << 17}
	}
	cfg.AddServiceLimit(relay.ServiceName, one(total), none)
	cfg.AddServicePeerLimit(relay.ServiceName, one(perPeer), none)
	for _, p := range [...]protocol.ID{circuitproto.ProtoIDv2Hop, circuitproto.ProtoIDv2Stop} {
		cfg.AddProtocolLimit(p, one(total), none)
		cfg.AddProtocolPeerLimit(p, one(perPeer), none)
	}
	for p, n := range streams {
		out := cfg.ProtocolPeerBaseLimit.StreamsOutbound
		cfg.AddProtocolPeerLimit(p, rcmgr.BaseLimit{StreamsInbound: n, StreamsOutbound: out, Streams: n + out,
			Memory: cfg.ProtocolPeerBaseLimit.Memory}, none)
	}
	// The limits for one peer and for the whole node must not sit below
	// what the relay parts were just given.
	raise := func(b *rcmgr.BaseLimit, n int) {
		b.StreamsInbound = max(b.StreamsInbound, n)
		b.StreamsOutbound = max(b.StreamsOutbound, n)
		b.Streams = max(b.Streams, 2*n)
	}
	raise(&cfg.PeerBaseLimit, perPeer+64)
	raise(&cfg.SystemBaseLimit, total+1024)
	scaled := cfg.AutoScale()
	part := scaled.ToPartialLimitConfig()
	more := func(l *rcmgr.ResourceLimits, n int) {
		l.Conns = max(l.Conns, rcmgr.LimitVal(n))
		l.ConnsInbound = max(l.ConnsInbound, rcmgr.LimitVal(n))
		l.ConnsOutbound = max(l.ConnsOutbound, rcmgr.LimitVal(n))
		l.FD = max(l.FD, rcmgr.LimitVal(n))
	}
	more(&part.System, conns)
	// A connection is counted here until the other side has said who it is.
	more(&part.Transient, transientConns(conns))
	return rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(part.Build(scaled)), opts...)
}

// nodeStreams is how many streams one peer may have open towards a node
// at the same time, for each of the node's protocols. Each number is what
// an honest member opens at most, as read from the code that opens the
// streams, with room above it. A message is read as its bytes arrive
// (readMsg), so a stream that is open and silent costs its reader's 4 kB
// and a goroutine; these numbers bound how many of those one peer holds.
var nodeStreams = map[string]int{
	// One request; a second one from a retry.
	"join": 4,
	// One exchange at a time from the pass after a change (enforceMu),
	// one for each connection that comes up (TCP, QUIC and a relayed one,
	// from either side: about four), one from the regular round and one
	// from the exchange outside the links. A pushed roster keeps its
	// stream up to 2 s after the answer.
	"roster": 16,
	// One question for each request of the member's own user that is
	// being routed, in each group shared with it (queryPeers asks again
	// for every request), and one from the round of "what have you
	// heard". 64 was the library's lowest default.
	"caps": 64,
	// One stream for each request of the member's user. What is over the
	// limits is told so on its stream (BUSY, a place in the queue), so
	// this stays at the library's lowest default.
	"infer": 64,
	// One at a time for each download (FetchManifest, source after source).
	"manifest": 16,
	// One for each download in progress: a download has one worker for
	// each source, and a worker one stream.
	"weights": 32,
	// Pushes to one member happen one at a time (notePeer.work), and one
	// more from the queue of messages passed on.
	"notes": 8,
	// One room sync at a time for each member (notePeer.work) and one
	// request for offered messages (wantBusy).
	"notes-sync": 8,
}

// relayAuthStreams is how many relay-auth streams one peer may have open
// towards a relay. A node shows a relay its lists one after the other.
const relayAuthStreams = 2
