package p2p

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/net/connmgr"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	quic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"

	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// RelayOptions configures a standalone relay: a server with a public address
// that passes encrypted traffic between group members who cannot reach each
// other directly. It is not a member of any group, runs no model and cannot
// read what it carries.
type RelayOptions struct {
	Prefix   string
	Listen   []string
	Announce []string
	// Groups is who the relay serves: group IDs, and owners' peer IDs
	// (every group of that owner). Only members of these groups get a
	// slot. A relay with nothing listed serves nobody: there is no mode
	// in which anyone who knows the address may use it (the owner's
	// decision of 2026-12-29, ADR 0005).
	Groups []string
	// AllowPath is a file with further entries (relayallow.go), which the
	// operator changes with "relay allow" and "relay remove". The relay
	// reads it at start, every AllowEvery (0 = RelayAllowReread) and when
	// Reload is called, so a change counts without a restart.
	AllowPath  string
	AllowEvery time.Duration
	Now        func() time.Time // the clock; nil means time.Now (tests set it)
	// StatePath is a file where the relay keeps the newest member list of
	// each group, so that a restart does not forget removals.
	StatePath string

	MaxReservations      int           // peers that may wait for connections at once
	MaxReservationsPerIP int           // of those, from one IP address
	MaxCircuitsPerPeer   int           // relayed connections per peer at once
	ConnDuration         time.Duration // a relayed connection is cut after this long
	ConnData             int64         // ... or after this many bytes in each direction
	// DailyData is how many bytes the relay passes on in one day (UTC),
	// all connections together. When it is used up, no new connection is
	// made through the relay until the next day. 0 = no budget.
	DailyData int64
	// SocketBuffer: see Options.SocketBuffer. Simulations set it.
	SocketBuffer int
}

type RelayServer struct {
	H    host.Host
	opts RelayOptions
	log  *slog.Logger

	mu      sync.Mutex
	allowed map[string]bool                 // group IDs and owners we serve
	inFile  string                          // the entries last read from AllowPath, joined
	done    chan struct{}                   // closed by Close: ends the reading of AllowPath
	lists   map[string]*pb.MemberList       // newest member list seen for each of them
	signed  map[string]*pb.SignedMemberList // the same, as received, for the state file
	floors  map[string]*pb.RelayFloor       // the highest version seen of each group, kept longer than its list
	dirty   bool                            // memory is ahead of the state file

	day   int64 // the day (days since 1970, UTC) that used counts
	used  int64 // bytes passed on that day
	saved int64 // the value of used that is in the usage file
	cut   bool  // today's budget ran out and the open connections were cut

	budget relayBudget // connections from sources on no member list (relaybudget.go)
}

// usageEvery is how many bytes may pass between two writes of the usage
// file: what a restart can make the relay forget.
const usageEvery = 16 << 20

// relayMeter counts what the relay passes on, for the daily budget. The
// library reports nothing per connection, so the budget is for the relay
// as a whole.
type relayMeter struct{ r *RelayServer }

func (relayMeter) RelayStatus(bool)                     {}
func (relayMeter) ConnectionOpened()                    {}
func (relayMeter) ConnectionClosed(time.Duration)       {}
func (relayMeter) ConnectionRequestHandled(pbv2.Status) {}
func (relayMeter) ReservationAllowed(bool)              {}
func (relayMeter) ReservationClosed(int)                {}
func (relayMeter) ReservationRequestHandled(pbv2.Status) {
}
func (m relayMeter) BytesTransferred(n int) { m.r.count(int64(n)) }

func (r *RelayServer) count(n int64) {
	day := r.now().Unix() / 86400
	r.mu.Lock()
	if day != r.day {
		r.day, r.used, r.saved, r.cut = day, 0, 0, false
	}
	r.used += n
	if r.used-r.saved >= usageEvery {
		r.saveUsage()
	}
	cut := r.opts.DailyData > 0 && r.used >= r.opts.DailyData && !r.cut
	if cut {
		r.cut = true
		r.saveUsage()
	}
	r.mu.Unlock()
	if cut {
		// The budget is a bound on what is passed on, not only on who
		// is let in: connections that are open end now.
		go r.cutCircuits()
	}
}

// cutCircuits resets every relayed connection. Nodes keep their place on
// the relay; AllowConnect refuses new connections until the next day.
func (r *RelayServer) cutCircuits() {
	n := 0
	for _, c := range r.H.Network().Conns() {
		for _, s := range c.GetStreams() {
			if p := s.Protocol(); p == circuitproto.ProtoIDv2Hop || p == circuitproto.ProtoIDv2Stop {
				_ = s.Reset()
				n++
			}
		}
	}
	r.log.Warn("the relay's data budget for today is used up; relayed connections were cut and none is made until tomorrow (UTC)", "streams_cut", n)
}

func (r *RelayServer) usagePath() string {
	if r.opts.StatePath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(r.opts.StatePath), "relay-usage.state")
}

// saveUsage writes today's count next to the state file, so that a
// restart does not hand out the day's budget again. Caller holds r.mu.
func (r *RelayServer) saveUsage() {
	r.saved = r.used
	p := r.usagePath()
	if p == "" {
		return
	}
	tmp := p + ".tmp"
	if os.WriteFile(tmp, []byte(fmt.Sprintf("%d %d\n", r.day, r.used)), 0o600) == nil {
		_ = os.Rename(tmp, p)
	}
}

func (r *RelayServer) loadUsage() {
	p := r.usagePath()
	if p == "" {
		return
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return
	}
	var day, used int64
	if _, err := fmt.Sscanf(string(raw), "%d %d", &day, &used); err != nil || used < 0 {
		return
	}
	// What passed after the last write is unknown; count the most it can
	// have been, so a restart never adds to the budget.
	if day == r.now().Unix()/86400 {
		r.day, r.used = day, used+usageEvery
		r.saved = r.used
	}
}

// UsedToday returns the bytes passed on today and the daily budget (0 = none).
func (r *RelayServer) UsedToday() (used, budget int64) {
	day := r.now().Unix() / 86400
	r.mu.Lock()
	defer r.mu.Unlock()
	if day != r.day {
		r.day, r.used, r.saved, r.cut = day, 0, 0, false
	}
	return r.used, r.opts.DailyData
}

// spent reports whether today's budget is used up.
func (r *RelayServer) spent() bool {
	used, budget := r.UsedToday()
	return budget > 0 && used >= budget
}

// NewRelay starts a relay.
func NewRelay(id *identity.Identity, opts RelayOptions, log *slog.Logger) (*RelayServer, error) {
	r := &RelayServer{opts: opts, log: log, done: make(chan struct{}),
		lists: map[string]*pb.MemberList{}, signed: map[string]*pb.SignedMemberList{}, floors: map[string]*pb.RelayFloor{}}
	var inFile []string
	if opts.AllowPath != "" {
		var err error
		if inFile, err = ReadRelayAllow(opts.AllowPath); err != nil {
			return nil, err
		}
	}
	r.inFile = strings.Join(inFile, "\n")
	var err error
	if r.allowed, err = relayAllowSet(opts.Groups, inFile); err != nil {
		return nil, err
	}
	if err := r.load(); err != nil {
		return nil, err
	}
	// What load worked out anew (the versions of a file that had lists
	// only) is written now, not with the next list that happens to come.
	r.saveIfDirty()
	r.loadUsage()
	var announce []ma.Multiaddr
	for _, a := range opts.Announce {
		m, err := ma.NewMultiaddr(a)
		if err != nil {
			return nil, fmt.Errorf("relay: bad announce address %q: %w", a, err)
		}
		announce = append(announce, m)
	}
	// Every peer waiting on the relay holds one connection, so the
	// connection limit sits above the reservation limit.
	cm, err := connmgr.NewConnManager(opts.MaxReservations+64, opts.MaxReservations*2+256)
	if err != nil {
		return nil, err
	}
	lopts := []libp2p.Option{
		libp2p.Identity(id.Priv),
		libp2p.ListenAddrStrings(opts.Listen...),
		libp2p.Transport(tcp.NewTCPTransport),
		libp2p.Transport(quic.NewTransport),
		libp2p.ConnectionManager(cm),
		libp2p.ForceReachabilityPublic(),
		libp2p.DisableRelay(), // a relay does not itself connect through relays
		libp2p.UserAgent(opts.Prefix + "-relay"),
	}
	if opts.SocketBuffer > 0 {
		lopts = append(lopts, libp2p.ConnectionGater(socketBuffers(opts.SocketBuffer)))
	}
	if len(announce) > 0 {
		lopts = append(lopts, libp2p.AddrsFactory(func(addrs []ma.Multiaddr) []ma.Multiaddr {
			return append(append([]ma.Multiaddr{}, addrs...), announce...)
		}))
	}
	// Two streams for a connection in each direction, and a pair that
	// dials at the same moment makes two connections.
	perPeer, total, conns := 2*opts.MaxCircuitsPerPeer+32, min(opts.MaxReservations*opts.MaxCircuitsPerPeer+256, 1<<17), opts.MaxReservations*2+512
	limits, err := streamLimits(perPeer, total, conns,
		map[protocol.ID]int{protocol.ID("/" + opts.Prefix + "/relay-auth/" + ProtocolVersion): relayAuthStreams})
	if err != nil {
		return nil, fmt.Errorf("relay: %w", err)
	}
	logLimits(log, perPeer, total, conns, 0)
	lopts = append(lopts, limits)
	lh, err := libp2p.New(lopts...)
	if err != nil {
		return nil, fmt.Errorf("relay: %w", err)
	}
	r.H = lh
	res := relayResources(opts)
	// Requests to be connected from sources on no member list pass a
	// check of ours first (relaybudget.go).
	rh := hopHost{Host: lh, r: r}
	if _, err := relay.New(rh, relay.WithResources(res), relay.WithACL(r), relay.WithMetricsTracer(relayMeter{r})); err != nil {
		lh.Close()
		return nil, fmt.Errorf("relay: %w", err)
	}
	lh.SetStreamHandler(protocol.ID("/"+opts.Prefix+"/relay-auth/"+ProtocolVersion), r.handleAuth)
	if opts.AllowPath != "" {
		go r.watchAllow()
	}
	return r, nil
}

// relayResources are the limits the library's relay is given.
func relayResources(opts RelayOptions) relay.Resources {
	res := relay.DefaultResources()
	res.MaxReservations = opts.MaxReservations
	res.MaxReservationsPerIP = opts.MaxReservationsPerIP
	// The library also bounds the slots of one network operator (for
	// IPv6 addresses only), at 32 unless told otherwise: the members of a
	// group in one country are often customers of one operator, and the
	// 33rd would get no slot however many the relay has. The limit for
	// one IP address stays the guard against one source.
	res.MaxReservationsPerASN = opts.MaxReservations
	res.MaxCircuits = opts.MaxCircuitsPerPeer
	res.Limit = &relay.RelayLimit{Duration: opts.ConnDuration, Data: opts.ConnData}
	return res
}

func (r *RelayServer) Close() error {
	r.mu.Lock()
	select {
	case <-r.done:
	default:
		close(r.done)
	}
	r.saveUsage()
	r.mu.Unlock()
	return r.H.Close()
}

// Addrs returns the relay's addresses in the form users paste into
// "group relay add". Public ones come first.
func (r *RelayServer) Addrs() (public, other []string) {
	for _, a := range r.H.Addrs() {
		s := a.String() + "/p2p/" + r.H.ID().String()
		if manet.IsPublicAddr(a) {
			public = append(public, s)
		} else {
			other = append(other, s)
		}
	}
	return public, other
}

// PeerCount is the number of peers connected right now.
func (r *RelayServer) PeerCount() int { return len(r.H.Network().Peers()) }

// Serves reports whether the relay currently gives this peer a slot.
func (r *RelayServer) Serves(p peer.ID) bool { return r.authorized(p) }

func (r *RelayServer) authorized(p peer.ID) bool {
	id := p.String()
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for _, ml := range r.lists {
		// A list counts only until it expires: the owner must have signed
		// a fresh one by then.
		if group.MemberListCurrent(ml, now) != nil {
			continue
		}
		for _, m := range ml.MemberIds {
			if m == id {
				return true
			}
		}
	}
	return false
}

func (r *RelayServer) now() time.Time {
	if r.opts.Now != nil {
		return r.opts.Now()
	}
	return time.Now()
}

// dropExpired forgets lists that have expired, and the versions that are
// remembered past them (floors) when their time is over. Caller holds r.mu.
func (r *RelayServer) dropExpired() {
	now := r.now()
	for id, ml := range r.lists {
		if now.After(time.Unix(ml.ExpiresUnix, 0).Add(time.Hour)) {
			delete(r.lists, id)
			delete(r.signed, id)
			r.dirty = true
		}
	}
	for id, f := range r.floors {
		if now.Unix() > f.UntilUnix {
			delete(r.floors, id)
			r.dirty = true
		}
	}
}

// A list can outlast a later one: the owner's clock was ahead when the
// earlier one was signed, or the later one is a closing list. So when a
// list is forgotten, the version it had is not: the relay keeps, for each
// group, the highest version it has seen, and takes nothing below it.
//
// It keeps that for MemberListMaxValid after the list was taken, and
// until every list of the group that it has seen has expired, plus an
// hour. No list that the relay would have taken on the day it was signed
// expires later than that. A list signed with a clock further ahead than
// the relay allows, and never shown to the relay until the time is over,
// is not covered.
//
// raiseFloor notes a verified list of a group. taken says that the relay
// stores it now. Caller holds r.mu.
func (r *RelayServer) raiseFloor(ml *pb.MemberList, taken bool) {
	f := r.floors[ml.GroupId]
	if f == nil {
		f = &pb.RelayFloor{GroupId: ml.GroupId}
		r.floors[ml.GroupId] = f
	}
	until := ml.ExpiresUnix
	if taken {
		until = max(until, r.now().Add(group.MemberListMaxValid).Unix())
	}
	until += 3600
	if ml.Version > f.Version || until > f.UntilUnix {
		f.Version, f.UntilUnix = max(f.Version, ml.Version), max(f.UntilUnix, until)
		r.dirty = true
	}
}

// AllowReserve decides who may wait on this relay for incoming connections.
func (r *RelayServer) AllowReserve(p peer.ID, _ ma.Multiaddr) bool { return r.authorized(p) }

// AllowConnect decides who may be connected to whom. The destination must be
// someone we serve; the source may be anyone, because a person holding an
// invite is not a member yet and must still reach the owner. The owner's own
// node decides whether to talk to them. Such a source is counted against a
// small budget of its destination before the request comes here (hopHandler
// in relaybudget.go).
//
// When the day's data budget is used up, nobody is connected until the
// next day, and the connections that were open are cut.
func (r *RelayServer) AllowConnect(_ peer.ID, _ ma.Multiaddr, dest peer.ID) bool {
	return r.authorized(dest) && !r.spent()
}

// A relay that lists an owner serves every group of that owner, so it bounds
// how many it keeps: as many open groups as a node can be in, and a larger
// number of closed ones (kept so that an old list of a closed group cannot
// be shown again). A group whose list was forgotten counts as long as its
// version is remembered (raiseFloor).
const maxClosedGroupsPerOwner = 256

// roomFor reports whether a list may be stored: a list that names only the
// owner (a group that is closed, or has no members yet) always replaces an
// older one of its group; a list with members counts as an open group,
// whether its group is new here or was stored without members before.
// Caller holds r.mu.
func (r *RelayServer) roomFor(ml *pb.MemberList) bool {
	owner, err := group.OwnerOf(ml.GroupId)
	if err != nil {
		return false
	}
	open, all := 0, 0
	for id := range r.floors {
		if id == ml.GroupId {
			continue
		}
		if o, err := group.OwnerOf(id); err != nil || o != owner {
			continue
		}
		all++
		if other := r.lists[id]; other != nil && len(other.MemberIds) > 1 {
			open++
		}
	}
	have := r.lists[ml.GroupId]
	if r.floors[ml.GroupId] == nil && all >= group.MaxGroups+maxClosedGroupsPerOwner {
		return false
	}
	// A newer list of a group that is already open adds nothing to the
	// count and may be the one that removes a member: always taken.
	if have != nil && len(have.MemberIds) > 1 {
		return true
	}
	return len(ml.MemberIds) <= 1 || open < group.MaxGroups
}

// servesGroup reports whether a group is on this relay's list. An entry of
// the list is a group's ID, or the peer ID of an owner: then every group
// that owner creates is served. (A group's ID names its owner, and only the
// owner can sign its member list.) Caller holds r.mu.
func (r *RelayServer) servesGroup(groupID string) bool {
	if r.allowed[groupID] {
		return true
	}
	owner, err := group.OwnerOf(groupID)
	return err == nil && r.allowed[owner.String()]
}

// aheadList notes a verified list that is signed ahead of the clock: its
// version, and what it takes away from the list that is stored. The
// stored list is narrowed in memory only; the file keeps the signed list
// and the higher version, so after a restart the stored list is below the
// remembered version and is not read (load): the group is then served
// again when a list that is current is shown. Caller holds r.mu.
func (r *RelayServer) aheadList(ml *pb.MemberList) {
	have := r.lists[ml.GroupId]
	// A group that is new here counts against what its owner may have (roomFor).
	if r.floors[ml.GroupId] != nil || r.roomFor(ml) {
		r.raiseFloor(ml, false)
	}
	if have == nil || ml.Version <= have.Version {
		return
	}
	var keep []string
	for _, id := range have.MemberIds {
		if slices.Contains(ml.MemberIds, id) {
			keep = append(keep, id)
		}
	}
	if len(keep) < len(have.MemberIds) {
		narrowed := proto.Clone(have).(*pb.MemberList)
		narrowed.MemberIds = keep
		r.lists[ml.GroupId] = narrowed
	}
}

// saveIfDirty writes the state file when something changed. A failed write
// is tried again on every later request, so the file does not stay behind
// what the relay enforces in memory. Caller holds r.mu.
func (r *RelayServer) saveIfDirty() {
	if !r.dirty {
		return
	}
	if err := r.save(); err != nil {
		r.log.Error("could not save the relay's group state; after a restart a removed member could use an old list", "err", err)
	} else {
		r.dirty = false
	}
}

// handleAuth receives a group's signed member list from a peer that wants a slot.
func (r *RelayServer) handleAuth(s network.Stream) {
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(10 * time.Second))
	var req pb.RelayAuthRequest
	if err := readMsg(newReader(s), &req, group.MaxMemberListBytes+1024); err != nil {
		s.Reset()
		return
	}
	err := r.acceptList(s.Conn().RemotePeer(), req.MemberList)
	resp := &pb.RelayAuthResponse{Ok: err == nil}
	if err != nil {
		resp.Error = err.Error()
	}
	_ = writeMsg(s, resp)
}

// Present is what handleAuth does with a list a peer sent.
func (r *RelayServer) Present(remote peer.ID, sml *pb.SignedMemberList) error {
	return r.acceptList(remote, sml)
}

func (r *RelayServer) acceptList(remote peer.ID, sml *pb.SignedMemberList) error {
	ml, err := group.VerifyMemberList(sml)
	if err != nil {
		return errors.New("invalid member list")
	}
	// A list signed ahead of this relay's clock gives nobody anything
	// before its time (group.MemberListCurrent). But it is the owner's,
	// and what it takes away counts at once: a member that a newer list
	// no longer names is no longer served, whatever the clocks say, and
	// a closing list (the owner alone) closes the group. Its version is
	// remembered, so that nothing older is taken afterwards.
	current := group.MemberListCurrent(ml, r.now())
	// The operator's list is looked at under the lock that the list is
	// stored under: a group that is taken off the operator's list at this
	// moment (SetAllowed) is not stored after it.
	r.mu.Lock()
	if !r.servesGroup(ml.GroupId) {
		r.mu.Unlock()
		return errors.New("this relay does not serve your group")
	}
	if current != nil && !errors.Is(current, group.ErrMemberListAhead) {
		r.mu.Unlock()
		return current
	}
	r.dropExpired()
	if current != nil {
		r.aheadList(ml)
		r.saveIfDirty()
		r.mu.Unlock()
		return current
	}
	// Keep only the newest list, so a removed member cannot bring back an
	// old one that still names them. The newest list is also written to
	// disk, so this holds across a restart of the relay.
	have := r.lists[ml.GroupId]
	// Also not one that is older than a list which has expired and was
	// forgotten (raiseFloor).
	floor := r.floors[ml.GroupId]
	below := floor != nil && ml.Version < floor.Version
	// The owner signs the same list again before it expires: the same
	// version with a later expiry replaces the stored one.
	newer := !below && (have == nil || ml.Version > have.Version || ml.Version == have.Version && ml.ExpiresUnix > have.ExpiresUnix)
	if newer && !r.roomFor(ml) {
		r.mu.Unlock()
		return errors.New("this relay holds too many groups of this owner")
	}
	if newer {
		r.lists[ml.GroupId] = ml
		r.signed[ml.GroupId] = sml
		r.dirty = true
	}
	r.raiseFloor(ml, newer)
	r.saveIfDirty()
	r.mu.Unlock()
	if !r.authorized(remote) {
		return errors.New("you are not in the current member list of your group")
	}
	return nil
}

// save writes the newest signed list of every group, and the highest
// version seen of every group. Caller holds r.mu.
func (r *RelayServer) save() error {
	if r.opts.StatePath == "" {
		return nil
	}
	st := &pb.RelayState{}
	for _, sml := range r.signed {
		st.Lists = append(st.Lists, sml)
	}
	for _, f := range r.floors {
		st.Floors = append(st.Floors, f)
	}
	raw, err := proto.Marshal(st)
	if err != nil {
		return err
	}
	tmp := r.opts.StatePath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, r.opts.StatePath); err != nil {
		return err
	}
	if d, err := os.Open(filepath.Dir(r.opts.StatePath)); err == nil {
		_ = d.Sync() // make the rename durable; not supported everywhere
		d.Close()
	}
	return nil
}

// load reads the lists and versions saved by an earlier run. Each list is
// verified again and kept only if its group is still on the operator's
// list. The versions are kept also of groups that are not on it: a group
// that is put back on the list later must not be shown an older list
// (SetAllowed).
func (r *RelayServer) load() error {
	if r.opts.StatePath == "" {
		return nil
	}
	raw, err := os.ReadFile(r.opts.StatePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st pb.RelayState
	if err := proto.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("relay: state file %s is damaged: %w", r.opts.StatePath, err)
	}
	for _, f := range st.Floors {
		if _, err := group.OwnerOf(f.GetGroupId()); err != nil || r.now().Unix() > f.GetUntilUnix() {
			continue
		}
		if have := r.floors[f.GroupId]; have == nil || f.Version > have.Version {
			r.floors[f.GroupId] = f
		}
	}
	for _, sml := range st.Lists {
		ml, err := group.VerifyMemberList(sml)
		if err != nil {
			continue
		}
		if !r.servesGroup(ml.GroupId) {
			// The list was taken while its group was listed (the file
			// holds nothing else): not served now, and its version is
			// remembered, counted from now when the file says nothing
			// about it.
			if now := r.now(); !now.After(time.Unix(ml.ExpiresUnix, 0)) || r.floors[ml.GroupId] != nil {
				r.raiseFloor(ml, r.floors[ml.GroupId] == nil)
			}
			continue
		}
		if err := group.MemberListCurrent(ml, r.now()); err != nil {
			// A list signed ahead of the clock (written by a relay that
			// still took such lists, or the clock went back) is not
			// served, but its version is remembered as if it had been
			// taken now: nothing older is taken after it.
			if errors.Is(err, group.ErrMemberListAhead) {
				r.raiseFloor(ml, true)
			}
			continue
		}
		floor := r.floors[ml.GroupId]
		if floor != nil && ml.Version < floor.Version {
			continue
		}
		// Every verified list is kept, also past the limit that applies to
		// lists from the network: dropping one here would let an older
		// list of that group be shown again.
		if have := r.lists[ml.GroupId]; have == nil || ml.Version > have.Version || ml.Version == have.Version && ml.ExpiresUnix > have.ExpiresUnix {
			r.lists[ml.GroupId] = ml
			r.signed[ml.GroupId] = sml
		}
		// A file written before versions were remembered: when the list
		// was taken is not known, so the time counts from now.
		r.raiseFloor(ml, floor == nil)
	}
	// A list that was read before a higher version of its group was found.
	for id, ml := range r.lists {
		if f := r.floors[id]; f != nil && ml.Version < f.Version {
			delete(r.lists, id)
			delete(r.signed, id)
		}
	}
	r.trimUnlistedFloors()
	return nil
}

// socketBuffers is a gater that lets every connection through and only
// sets its kernel buffers (setSocketBuffer).
type socketBuffers int

func (b socketBuffers) InterceptPeerDial(peer.ID) bool               { return true }
func (b socketBuffers) InterceptAddrDial(peer.ID, ma.Multiaddr) bool { return true }
func (b socketBuffers) InterceptAccept(c network.ConnMultiaddrs) bool {
	setSocketBuffer(c, int(b))
	return true
}
func (b socketBuffers) InterceptSecured(dir network.Direction, _ peer.ID, c network.ConnMultiaddrs) bool {
	if dir == network.DirOutbound {
		setSocketBuffer(c, int(b))
	}
	return true
}
func (b socketBuffers) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) {
	return true, 0
}
