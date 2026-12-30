package p2p

import (
	"bytes"
	"io"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/util"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// A relay serves listed groups only, and still connects a source that is on
// no member list: a person holding an invite is not a member yet and must
// reach the owner. Such sources share a small part of what one destination
// may hold, so that they cannot use up all of it and keep a member
// unreachable (the destination waits 15 s for a relayed connection that
// says nothing). Members of a listed group are not counted here; for them
// the limit is RelayOptions.MaxCircuitsPerPeer.
//
// A source is counted by its address (sourceKey), not by its peer ID: IDs
// cost nothing. When a destination's budget is full the newcomer is not
// refused: the relay ends the worst counted connection instead, the oldest
// one of the address that holds the most. Somebody who joins needs a
// connection for one exchange and is on a list afterwards; a source that
// holds connections open loses them. How fast one address may open such
// connections to one destination is limited as well, so that it cannot
// push others out as fast as it likes.
//
// What this does not stop: a source with many addresses. See ADR 0005 and
// docs/SECURITY-REVIEW.md, finding S6.
const (
	// UnlistedPerDest is how many relayed connections to one destination
	// may be open at once from sources that are on no current member list.
	UnlistedPerDest = 8
	// UnlistedPerAddr is how many of those may come from one address.
	UnlistedPerAddr = 2
	// UnlistedOpens is how many such connections one address may open to
	// one destination in UnlistedWindow.
	UnlistedOpens  = 2
	UnlistedWindow = 10 * time.Second
	// maxRecentOpens bounds the table behind UnlistedOpens: one entry for
	// each address and destination, kept for UnlistedWindow.
	maxRecentOpens = 8192
	// maxRecentPerAddr is how many of those entries one address may have:
	// the destinations it may ask for in UnlistedWindow. Somebody who joins
	// asks for the owner. With this, filling the table takes
	// maxRecentOpens/maxRecentPerAddr = 128 addresses, and a full table
	// refuses only the addresses that are in it (see opened).
	maxRecentPerAddr = 64
)

// unlistedConn is one relayed connection, open or being made, from a source
// that was on no member list when it asked. It is counted from the request
// until the source's stream ends, which is when the relayed connection ends.
type unlistedConn struct {
	src    peer.ID
	addr   string
	conn   network.Conn   // the source's connection to the relay
	s      network.Stream // the source's stream; resetting it ends the relayed connection
	at     time.Time
	member bool // the source was found on a list later: no longer counted
}

type openKey struct {
	dest peer.ID
	addr string
}

type relayBudget struct {
	mu     sync.Mutex
	open   map[peer.ID][]*unlistedConn          // by destination
	recent map[openKey][UnlistedOpens]time.Time // when an address last opened connections to a destination
	// The destinations of each address in recent, and the addresses by how
	// many they have: who holds the most is found without reading the table.
	byAddr map[string][]peer.ID
	bySize [maxRecentPerAddr + 1]map[string]struct{}
	swept  time.Time
}

// hopHost is the host the library's relay is given. It is the relay's own
// host; only the handler for requests to the relay is wrapped, because the
// library tells its access check (AllowConnect) when a relayed connection
// is asked for and never when it ends.
type hopHost struct {
	host.Host
	r *RelayServer
}

func (h hopHost) SetStreamHandler(pid protocol.ID, f network.StreamHandler) {
	if pid == circuitproto.ProtoIDv2Hop {
		f = h.r.hopHandler(f)
	}
	h.Host.SetStreamHandler(pid, f)
}

// hopStream is a source's stream after the relay has read its request: the
// library reads the request again from head. end runs once, when the
// library closes or resets the stream; it does so on every path.
type hopStream struct {
	network.Stream
	head *bytes.Reader
	once sync.Once
	end  func()
}

func (s *hopStream) Read(p []byte) (int, error) {
	if s.head.Len() > 0 {
		return s.head.Read(p)
	}
	return s.Stream.Read(p)
}

func (s *hopStream) Close() error {
	s.once.Do(s.end)
	return s.Stream.Close()
}

func (s *hopStream) Reset() error {
	s.once.Do(s.end)
	return s.Stream.Reset()
}

func (s *hopStream) ResetWithError(code network.StreamErrorCode) error {
	s.once.Do(s.end)
	return s.Stream.ResetWithError(code)
}

// hopReadTimeout is how long a source on no member list has to send its
// request. The library's own client writes the request as soon as the
// stream is open (client/dial.go, client/reservation.go), so this is the
// time of one message on a slow line, not the library's minute: a stream
// that waits here holds memory and one of the peer's streams.
const hopReadTimeout = 10 * time.Second

// hopRefuse answers a request the way the library does (handleError) and
// closes the stream, for reading as well: what the source sends after it
// is read by nobody. (A reset straight after the answer would be simpler
// to reason about, but it takes the answer with it.)
func hopRefuse(s network.Stream, status pbv2.Status) {
	_ = s.SetWriteDeadline(time.Now().Add(hopReadTimeout))
	err := util.NewDelimitedWriter(s).WriteMsg(&pbv2.HopMessage{
		Type: pbv2.HopMessage_STATUS.Enum(), Status: status.Enum()})
	if err != nil {
		_ = s.Reset()
		return
	}
	_ = s.Close()
}

// hopHandler stands in front of the library's handler. A
// member of a listed group goes straight to the library. For any other
// source the request is read here first; a request to be connected is
// counted against the budget of its destination and refused when the
// budget is used up.
//
// The library reads the request again, so a stream of a source on no list
// is handed on only when the whole request was read here: then the library
// reads the same bytes and nothing else. Of such streams it gets
//   - a request that is not CONNECT: the same bytes cannot become one;
//   - a CONNECT that was counted.
//
// Everything else is answered here and never reaches the library: a
// request that did not arrive whole in hopReadTimeout or is too large (the
// library would wait another minute for the rest and connect, counted
// nowhere), and a CONNECT to a destination that cannot be read, is not
// served or is not there (the library would ask again a moment later, when
// the answer may be another).
func (r *RelayServer) hopHandler(next network.StreamHandler) network.StreamHandler {
	return func(s network.Stream) {
		src := s.Conn().RemotePeer()
		if r.authorized(src) {
			next(s)
			return
		}
		// The same size limit as the library's own read.
		var head bytes.Buffer
		var msg pbv2.HopMessage
		_ = s.SetReadDeadline(time.Now().Add(hopReadTimeout))
		rd := util.NewDelimitedReader(io.TeeReader(s, &head), 4096)
		err := rd.ReadMsg(&msg)
		rd.Close()
		_ = s.SetReadDeadline(time.Time{})
		if err != nil {
			hopRefuse(s, pbv2.Status_MALFORMED_MESSAGE)
			return
		}
		hs := &hopStream{Stream: s, head: bytes.NewReader(head.Bytes()), end: func() {}}
		if msg.GetType() != pbv2.HopMessage_CONNECT {
			next(hs) // the library answers it; nothing to count
			return
		}
		dest, err := peer.IDFromBytes(msg.GetPeer().GetId())
		if err != nil {
			hopRefuse(s, pbv2.Status_MALFORMED_MESSAGE)
			return
		}
		// A destination that is not connected to the relay, or holds no
		// slot on it yet, cannot be connected to, and somebody who asks
		// again until the owner is there must not use up what their
		// address may open. The answers are the library's for these cases.
		if !r.authorized(dest) {
			hopRefuse(s, pbv2.Status_PERMISSION_DENIED)
			return
		}
		if !r.waits(dest) {
			hopRefuse(s, pbv2.Status_NO_RESERVATION)
			return
		}
		c := &unlistedConn{src: src, addr: sourceKey(s.Conn().RemoteMultiaddr()), conn: s.Conn(), s: s}
		out, ok := r.budget.take(r.authorized, dest, c, time.Now())
		if !ok {
			r.log.Debug("refused a relayed connection from a source on no member list: its address holds or opened too many to this destination")
			hopRefuse(s, pbv2.Status_RESOURCE_LIMIT_EXCEEDED)
			return
		}
		if out != nil {
			// Resetting the source's stream ends the relayed connection:
			// the library's copying fails on it and resets both sides.
			r.log.Debug("ended a relayed connection from a source on no member list to make room for a new one",
				"open_seconds", int(time.Since(out.at).Seconds()))
			_ = out.s.Reset()
		}
		hs.end = func() { r.budget.done(dest, c) }
		next(hs)
	}
}

// reservationTag is the name under which the library's relay marks, in the
// connection manager, a peer that holds a slot (go-libp2p v0.55.0,
// circuitv2/relay: handleReserve sets it, gc takes it away when the slot
// runs out, and the connection manager forgets it with the peer's last
// connection). The library keeps the slots themselves to itself.
const reservationTag = "relay-reservation"

// waits reports whether dest is connected to the relay and holds a slot
// on it, that is, whether the library would connect somebody to it. A
// node that has just started is connected for some seconds before it has
// its slot. Until this was looked at, the requests of somebody who asked
// for such a node were counted, and after UnlistedOpens of them the node
// was refused to that address for the rest of UnlistedWindow, although it had its slot by then: in the simulation
// joining a group whose members had all just started took 10 s where it
// had taken 5.5 s. A request that the library refuses for this reason
// connects nobody, so not counting it gives nothing away. Should the
// library stop setting the tag, every request is answered NO_RESERVATION:
// TestRelayDoesNotCountRequestsForANodeWithoutASlot fails then.
func (r *RelayServer) waits(dest peer.ID) bool {
	if r.H.Network().Connectedness(dest) != network.Connected {
		return false
	}
	ti := r.H.ConnManager().GetTagInfo(dest)
	return ti != nil && ti.Tags[reservationTag] > 0
}

// counted returns the connections to dest that count against its budget.
// It forgets entries whose connection to the relay is gone (the library
// closes their streams; this is a second guard against a count that
// stays), and stops counting sources that are on a member list by now:
// somebody who joined through the relay must not hold the budget while the
// connection lasts. Caller holds b.mu.
func (b *relayBudget) counted(listed func(peer.ID) bool, dest peer.ID) []*unlistedConn {
	list := b.open[dest]
	kept := list[:0]
	var out []*unlistedConn
	for _, c := range list {
		if c.conn != nil && c.conn.IsClosed() {
			continue
		}
		kept = append(kept, c)
		if !c.member && listed(c.src) {
			c.member = true
		}
		if !c.member {
			out = append(out, c)
		}
	}
	clear(list[len(kept):])
	if len(kept) == 0 {
		delete(b.open, dest)
	} else {
		b.open[dest] = kept
	}
	return out
}

// note stores an entry of recent. Caller holds b.mu.
func (b *relayBudget) note(k openKey, at [UnlistedOpens]time.Time) {
	if b.recent == nil {
		b.recent = map[openKey][UnlistedOpens]time.Time{}
		b.byAddr = map[string][]peer.ID{}
	}
	if _, known := b.recent[k]; !known {
		b.resize(k.addr, append(b.byAddr[k.addr], k.dest))
	}
	b.recent[k] = at
}

// forget takes an entry out of recent. Caller holds b.mu.
func (b *relayBudget) forget(k openKey) {
	if _, known := b.recent[k]; !known {
		return
	}
	delete(b.recent, k)
	dests := b.byAddr[k.addr]
	if i := slices.Index(dests, k.dest); i >= 0 {
		dests[i] = dests[len(dests)-1]
		b.resize(k.addr, dests[:len(dests)-1])
	}
}

// resize gives addr a new list of destinations. Caller holds b.mu.
func (b *relayBudget) resize(addr string, dests []peer.ID) {
	delete(b.bySize[len(b.byAddr[addr])], addr)
	if len(dests) == 0 {
		delete(b.byAddr, addr)
		return
	}
	b.byAddr[addr] = dests
	if b.bySize[len(dests)] == nil {
		b.bySize[len(dests)] = map[string]struct{}{}
	}
	b.bySize[len(dests)][addr] = struct{}{}
}

// oldestOfLargest returns the entry that was used longest ago, of an
// address that has the most entries. Caller holds b.mu; recent is not empty.
func (b *relayBudget) oldestOfLargest() (out openKey) {
	for n := maxRecentPerAddr; n > 0; n-- {
		for addr := range b.bySize[n] {
			var outAt time.Time
			for i, d := range b.byAddr[addr] {
				k := openKey{d, addr}
				at := b.recent[k]
				last := at[0]
				for _, t := range at[1:] {
					if t.After(last) {
						last = t
					}
				}
				if i == 0 || last.Before(outAt) {
					out, outAt = k, last
				}
			}
			return out
		}
	}
	return out
}

// opened reports whether addr may open one more connection to dest now,
// and notes it. Caller holds b.mu.
//
// One address has at most maxRecentPerAddr entries. When the table is full
// of entries that are still needed, an address that has entries gets no
// further one, and an address that has none gets in: the oldest entry of
// the address with the most is given up for it. So the addresses that
// filled the table are the ones refused, not everybody. An entry that is
// given up lets its address open again to that destination before
// UnlistedWindow is over; each one costs the arrival of an address that
// was not in the table, which may open UnlistedOpens connections itself.
func (b *relayBudget) opened(k openKey, now time.Time) bool {
	fresh := func(t time.Time) bool { return !t.IsZero() && now.Sub(t) < UnlistedWindow }
	const table = maxRecentOpens
	// Entries that have run out are taken away once a minute, and when
	// the table is full (then at most once a second: it reads every entry).
	if full := len(b.recent) >= table; full && now.Sub(b.swept) >= time.Second || now.Sub(b.swept) > time.Minute {
		b.swept = now
		for k, at := range b.recent {
			if !slices.ContainsFunc(at[:], fresh) {
				b.forget(k)
			}
		}
	}
	// This address's own entries that have run out do not count against it.
	for _, d := range slices.Clone(b.byAddr[k.addr]) {
		if at := b.recent[openKey{d, k.addr}]; !slices.ContainsFunc(at[:], fresh) {
			b.forget(openKey{d, k.addr})
		}
	}
	at, known := b.recent[k]
	free := -1
	for i, t := range at {
		if !fresh(t) {
			free = i
		}
	}
	if free < 0 {
		return false
	}
	if !known {
		has := len(b.byAddr[k.addr])
		if has >= maxRecentPerAddr {
			return false
		}
		if len(b.recent) >= table {
			if has > 0 {
				return false
			}
			b.forget(b.oldestOfLargest())
		}
	}
	at[free] = now
	b.note(k, at)
	return true
}

// take counts c against dest's budget. It refuses when c's address holds
// UnlistedPerAddr connections to dest or opened UnlistedOpens in
// UnlistedWindow. When the budget is full it takes out the oldest
// connection of the address that holds the most and returns it: the caller
// ends it.
func (b *relayBudget) take(listed func(peer.ID) bool, dest peer.ID, c *unlistedConn, now time.Time) (out *unlistedConn, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	list := b.counted(listed, dest)
	held := map[string]int{}
	for _, o := range list {
		held[o.addr]++
	}
	if held[c.addr] >= UnlistedPerAddr || !b.opened(openKey{dest, c.addr}, now) {
		return nil, false
	}
	if len(list) >= UnlistedPerDest {
		for _, o := range list {
			if out == nil || held[o.addr] > held[out.addr] || held[o.addr] == held[out.addr] && o.at.Before(out.at) {
				out = o
			}
		}
		b.remove(dest, out)
	}
	c.at = now
	if b.open == nil {
		b.open = map[peer.ID][]*unlistedConn{}
	}
	b.open[dest] = append(b.open[dest], c)
	return out, true
}

// remove takes c out of dest's list, if it is there. Caller holds b.mu.
func (b *relayBudget) remove(dest peer.ID, c *unlistedConn) {
	list := b.open[dest]
	if i := slices.Index(list, c); i >= 0 {
		list = slices.Delete(list, i, i+1)
	}
	if len(list) == 0 {
		delete(b.open, dest)
	} else {
		b.open[dest] = list
	}
}

func (b *relayBudget) done(dest peer.ID, c *unlistedConn) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remove(dest, c)
}

// UnlistedTo returns how many relayed connections to dest are open, or
// being made, from sources that are on no current member list.
func (r *RelayServer) UnlistedTo(dest peer.ID) int {
	r.budget.mu.Lock()
	defer r.budget.mu.Unlock()
	return len(r.budget.counted(r.authorized, dest))
}

// sourceKey names the address a source is counted under: an IPv4 address,
// or the /64 network of an IPv6 address. On loopback every program has the
// same IP address, so there the port is part of the key; the library's
// limits for connections leave loopback out as well.
func sourceKey(a ma.Multiaddr) string {
	ip, err := manet.ToIP(a)
	if err != nil {
		return a.String()
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return a.String()
	}
	addr = addr.Unmap()
	if addr.IsLoopback() {
		if na, err := manet.ToNetAddr(a); err == nil {
			return na.String()
		}
		return a.String()
	}
	if addr.Is6() {
		if p, err := addr.Prefix(64); err == nil {
			return p.String()
		}
	}
	return addr.String()
}
