// Package p2p is the peer networking layer: the libp2p host, the connection
// allowlist, relay use, local discovery and the stream protocols.
package p2p

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	"github.com/libp2p/go-libp2p/p2p/net/connmgr"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	quic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// relayRetry is how often we retry to reserve a slot on a configured relay.
const relayRetry = 5 * time.Second

// relayAsk is how often the library asks for this node's relays while it
// holds no slot (relaySource: a look at the relays that are connected,
// nothing is sent). At start the first question comes before the relay
// is connected; with relayRetry here too, a node that had just started
// could not be reached through its relay for 5 s, and in the simulation
// every node that joined in that time was answered NO_RESERVATION until
// then (153 to 272 attempts). A slot that was refused is still asked for
// again only after relayRetry.
const relayAsk = time.Second

type Options struct {
	Prefix   string // protocol ID prefix, e.g. "piedpeer"
	Listen   []string
	Announce []string // extra addresses to advertise
	// Reachability is "auto", "private" (behind a NAT: use relays) or
	// "public" (reachable from the internet). See decideReachability.
	Reachability string
	Relays       []string
	MDNS         bool
	RelayService bool
	// ConnectAll is the largest group in which this node connects to every
	// member; in a larger one it connects to its links (group.Links).
	// 0 = group.ConnectAll.
	ConnectAll int
	// IdleClose is how long a connection that was opened to reach one
	// member, and is not a link, stays open unused. 0 = two minutes.
	IdleClose time.Duration
	// RosterAsk is how often a member of a large group asks for the
	// roster outside its links (askOutside). 0 = five minutes. Tests
	// shorten it; it is not a setting of the config file and never comes
	// from a peer.
	RosterAsk time.Duration
	// StrangerClose is how long a peer that is in none of this node's
	// groups may stay connected (it can only be there to join, and a join
	// request has that long). 0 = requestWait. Tests shorten it.
	StrangerClose time.Duration
	// ForcePrivate makes the host behave as if it were behind a NAT
	// (it then reserves a slot on its relays). Used by tests.
	ForcePrivate bool
	// AllowRelayWeights permits weight transfer over relayed connections.
	AllowRelayWeights bool
	// UploadSlots is how many pieces are sent to members at the same
	// time; a member who asks while all are taken is told "busy". 0 = 8.
	UploadSlots int
	// UploadKBps caps the speed of all piece uploads together, in
	// kilobytes per second. 0 = no cap.
	UploadKBps      int
	MaxRequestBytes int
	// SocketBuffer is the size in bytes of each TCP connection's send and
	// receive buffer in the kernel; 0 = the system's own. A simulation of
	// many nodes in one process sets it: see setSocketBuffer.
	SocketBuffer int
	NodeName     string
	// OnMember is called when a group member connects, after rosters were
	// exchanged. It may run before New returns.
	OnMember func(peer.ID)
	// NoRosterDeltas makes this node send and ask for whole rosters only,
	// as nodes did before ADR 0010. For tests and measurements.
	NoRosterDeltas bool
	// OnPieceSent is called with the bytes of a model's piece that were
	// written to a member of a group, whole piece or not.
	OnPieceSent func(groupID string, n int)
	// OnGroupChange is called after every change of a group (roster
	// changed, group added, group ended), before anything else reacts to it.
	OnGroupChange func(groupID string)
}

// Services is what the node offers to peers. The p2p layer authenticates the
// peer and enforces message sizes and deadlines; the node decides everything else.
type Services interface {
	// For every call that names a group, the p2p layer has checked that
	// the remote peer is in that group's roster right now.
	// With known set the answer also holds what the node has heard
	// about other members of the group.
	// want: model IDs or names the asker looks for (already bounded).
	Caps(groupID string, remote peer.ID, known, again bool, want []string) *pb.CapsResponse
	// Infer runs a request and sends frames until done. ctx is cancelled
	// when the requester goes away or leaves the group. req.GroupId is the
	// checked group.
	Infer(ctx context.Context, remote peer.ID, req *pb.InferRequest, send func(*pb.InferFrame) error)
	Manifest(groupID, modelID string) *pb.ManifestResponse
	PieceTable(groupID, modelID string, file int) ([]byte, pb.ErrorCode)
	// Have says which pieces of a file this node can hand out.
	Have(groupID, modelID string, file int) (bitmap []byte, complete bool, code pb.ErrorCode)
	// PieceLen is the length of a piece, without reading it; Piece reads
	// the piece from the byte offset on (0 = all of it).
	PieceLen(groupID, modelID string, file, piece int) (int, pb.ErrorCode)
	Piece(groupID, modelID string, file, piece, offset int) ([]byte, pb.ErrorCode)
	// Notes takes messages a member pushed and returns the IDs of those
	// this node now holds, or will never take. Each note names its group;
	// the node checks it.
	Notes(remote peer.ID, notes []*pb.SignedNote) ([][]byte, pb.ErrorCode)
	// NotesMissing returns room messages of a group sent after sinceMs that are not in have.
	NotesMissing(groupID string, remote peer.ID, have [][]byte, sinceMs int64) (notes []*pb.SignedNote, more bool, code pb.ErrorCode)
	// NotesSync answers the other forms of a room sync (ADR 0009, and the
	// list from a place in the room on): a
	// summary, the list for the buckets that differ, or a request for
	// exactly some notes. The request's sizes were checked.
	NotesSync(remote peer.ID, req *pb.NoteSyncRequest) *pb.NoteSyncResponse
	// NotesOffered takes the IDs of room notes a member holds and did
	// not send in full.
	NotesOffered(remote peer.ID, offers []*pb.NoteOffer)
}

type Host struct {
	H      host.Host
	opts   Options
	groups *group.Set
	up     *uploads
	st     *store.Store
	svc    Services
	log    *slog.Logger

	self   peer.ID
	ready  atomic.Bool               // set once H is assigned; libp2p calls back into us before that
	relays map[peer.ID]peer.AddrInfo // from the config file; fixed

	mu         sync.Mutex
	joinTarget peer.ID  // the owner we are dialing while joining
	joinRelays []string // relays named by the invite we are using
	enforceMu  sync.Mutex
	joining    map[peer.ID]int         // join requests of peers being handled now
	turned     map[peer.ID]time.Time   // peers in no group that were turned away: no join request in time, an unusable one, or a refused one
	refused    map[peer.ID]refusedJoin // refused joins written to the log, see logRefused
	toldBy     map[peer.ID]time.Time   // peers whose roster took this node out of a group, or closed it (see rosterPeer)
	relayDials chan struct{}           // bounds the dials through a relay that run at once
	relayed    relayedGate             // new connections through a relay, for each source (relayedgate.go)
	used       map[peer.ID]time.Time   // when a connection to a peer was last used by us
	extra      map[peer.ID]bool        // stand-ins for links that are offline
	kept       map[peer.ID]bool        // peers the connection manager must not drop
	round      int
	kick       chan struct{} // wakes connectLoop
	// passes: one pass per group over the connected members is waiting or
	// none is; lastPass is when the last one began.
	passes   map[string]chan struct{} // closed to hurry a waiting pass (a removal)
	lastPass map[string]time.Time
	// shown is what each relay was last shown of each group's member list.
	shown map[string]string
	// again is a list that a relay refused, and when it is shown again
	// (relayAuthOne, relayAgainLoop).
	again map[string]relayAgain
	// relayAuthMu has one *sync.Mutex for each relay (relayAuthOne).
	relayAuthMu sync.Map
	// live holds the cancel functions of running requests, by group and
	// peer, so they can be stopped when that peer leaves that group.
	live    map[liveKey]map[int]func()
	liveSeq int

	ctx         context.Context
	cancel      context.CancelFunc
	mdns        interface{ Close() error }
	pieceStarts atomic.Int64 // see PeerSource.keepStart
	resumed     atomic.Int64 // see PiecesResumed
	rosterStats rosterStats
	savedAddrs  map[peer.ID]string // what PutPeerAddrs last wrote, per member
	slotMu      sync.Mutex
	slots       map[peer.ID]bool // relays this node holds a slot on (see slotTracker)
	stampMu     sync.Mutex
	stamps      map[string]map[peer.ID]rosterStamp // see holds

	// addrMu makes "is it a member, then store its address" and "list the
	// stored addresses, delete those of former members" exclude each other.
	// Held for database work only, never across a network call.
	addrMu sync.Mutex
}

func (h *Host) pid(name string) protocol.ID {
	return protocol.ID("/" + h.opts.Prefix + "/" + name + "/" + ProtocolVersion)
}

// ProtocolVersion is part of every protocol ID. Version 2 added the group
// to every request; nodes of different versions do not talk to each other.
const ProtocolVersion = "2.0.0"

type liveKey struct {
	group string
	peer  peer.ID
}

// track registers a running request so it is cancelled if the peer stops
// being a member of the group. The returned function unregisters it.
func (h *Host) track(groupID string, p peer.ID, cancel func()) func() {
	k := liveKey{groupID, p}
	h.mu.Lock()
	h.liveSeq++
	n := h.liveSeq
	if h.live[k] == nil {
		h.live[k] = map[int]func(){}
	}
	h.live[k][n] = cancel
	h.mu.Unlock()
	return func() {
		h.mu.Lock()
		delete(h.live[k], n)
		if len(h.live[k]) == 0 {
			delete(h.live, k)
		}
		h.mu.Unlock()
	}
}

// cancelGone stops every running request whose peer is no longer in the
// group the request was made in.
func (h *Host) cancelGone() {
	var stop []func()
	h.mu.Lock()
	for k, m := range h.live {
		if h.groups.Member(k.group, k.peer) == nil {
			for _, c := range m {
				stop = append(stop, c)
			}
		}
	}
	h.mu.Unlock()
	for _, c := range stop {
		c()
	}
}

// forgetFormerPeers deletes the stored addresses of every peer that is in
// no group of this node any more: after the node left or closed a group,
// was removed from one, or a member was removed. A member of another group
// of this node keeps its addresses, and so does a member of a closed group
// that is yet to be told.
func (h *Host) forgetFormerPeers() {
	h.addrMu.Lock()
	defer h.addrMu.Unlock()
	ids, err := h.st.PeerIDs()
	if err != nil {
		h.log.Warn("stored addresses could not be read", "err", err)
		return
	}
	var gone []string
	h.mu.Lock()
	for _, s := range ids {
		p, err := peer.Decode(s)
		if err == nil && h.groups.NetPeer(p) {
			continue
		}
		gone = append(gone, s)
		delete(h.savedAddrs, p)
	}
	h.mu.Unlock()
	if err := h.st.DeletePeers(gone); err != nil {
		h.log.Warn("addresses of former members could not be deleted", "count", len(gone), "err", err)
	}
}

func New(id *identity.Identity, opts Options, g *group.Set, st *store.Store, svc Services, log *slog.Logger) (*Host, error) {
	if opts.MaxRequestBytes <= 0 {
		opts.MaxRequestBytes = 4 << 20
	}
	h := &Host{opts: opts, groups: g, st: st, svc: svc, log: log, self: id.ID, up: newUploads(opts.UploadSlots, opts.UploadKBps), relays: map[peer.ID]peer.AddrInfo{}, savedAddrs: map[peer.ID]string{}, live: map[liveKey]map[int]func(){},
		used: map[peer.ID]time.Time{}, kept: map[peer.ID]bool{}, joining: map[peer.ID]int{}, turned: map[peer.ID]time.Time{}, refused: map[peer.ID]refusedJoin{}, toldBy: map[peer.ID]time.Time{}, relayDials: make(chan struct{}, maxRelayDials), kick: make(chan struct{}, 1),
		passes: map[string]chan struct{}{}, lastPass: map[string]time.Time{}, shown: map[string]string{}, again: map[string]relayAgain{}, slots: map[peer.ID]bool{}}
	cfgRelays, err := group.ParseRelays(opts.Relays)
	if err != nil {
		return nil, fmt.Errorf("p2p: %w", err)
	}
	for _, ai := range cfgRelays {
		h.relays[ai.ID] = ai
	}
	var announce []ma.Multiaddr
	for _, a := range opts.Announce {
		m, err := ma.NewMultiaddr(a)
		if err != nil {
			return nil, fmt.Errorf("p2p: bad announce address %q: %w", a, err)
		}
		announce = append(announce, m)
	}
	lopts := []libp2p.Option{
		libp2p.Identity(id.Priv),
		libp2p.ListenAddrStrings(opts.Listen...),
		// Only TCP and QUIC; no WebSocket, WebTransport or WebRTC.
		libp2p.Transport(tcp.NewTCPTransport),
		libp2p.Transport(quic.NewTransport),
		libp2p.ConnectionGater(&gater{h: h}),
		libp2p.NATPortMap(),
		libp2p.EnableHolePunching(),
		libp2p.UserAgent(opts.Prefix),
	}
	// Links are few (group.Links), but many members may connect for one
	// exchange: to the owner of a large group while it fills up, and to
	// the first member that has a new model. Above 2,048 connections
	// those that are not links are closed, down to 1,024.
	cm, err := connmgr.NewConnManager(1024, 2048, connmgr.WithGracePeriod(30*time.Second))
	if err != nil {
		return nil, fmt.Errorf("p2p: %w", err)
	}
	lopts = append(lopts, libp2p.ConnectionManager(&slotTracker{BasicConnMgr: cm, h: h}))
	if len(announce) > 0 {
		lopts = append(lopts, libp2p.AddrsFactory(func(addrs []ma.Multiaddr) []ma.Multiaddr {
			return append(append([]ma.Multiaddr{}, addrs...), announce...)
		}))
	}
	// Relays come from the config file, from the group's signed roster and
	// from an invite, so the set changes while the node runs. They are few
	// and chosen by people, so retry them often: the default backoff after a
	// refused reservation is an hour, and a relay that serves only certain
	// groups refuses us until we have joined.
	// A node behind a relay holds a relayed connection to every one of its
	// links who is behind one too, and to members it reaches for a moment.
	// The relays known now (config file, stored rosters) get the higher
	// limit for connections of one address; see addressLimits.
	relayAddrs := relayIPs(h.relaySet())
	streams := map[protocol.ID]int{}
	for name, n := range nodeStreams {
		streams[h.pid(name)] = n
	}
	limits, err := streamLimits(nodeCircuitStreamsPerPeer, nodeCircuitStreams, nodeConns, streams, relayAddrs...)
	if err != nil {
		return nil, fmt.Errorf("p2p: %w", err)
	}
	logLimits(log, nodeCircuitStreamsPerPeer, nodeCircuitStreams, nodeConns, len(relayAddrs))
	lopts = append(lopts, limits)
	lopts = append(lopts, libp2p.EnableAutoRelayWithPeerSource(h.relaySource,
		autorelay.WithBackoff(relayRetry), autorelay.WithMinInterval(relayAsk),
		autorelay.WithBootDelay(0), autorelay.WithMinCandidates(1)))
	switch decideReachability(opts, len(announce) > 0) {
	case "private":
		lopts = append(lopts, libp2p.ForceReachabilityPrivate())
	case "public":
		lopts = append(lopts, libp2p.ForceReachabilityPublic())
	}
	lh, err := libp2p.New(lopts...)
	if err != nil {
		return nil, fmt.Errorf("p2p: %w", err)
	}
	h.H = lh
	h.ready.Store(true)
	h.ctx, h.cancel = context.WithCancel(context.Background())
	if sub, err := lh.EventBus().Subscribe(new(event.EvtPeerConnectednessChanged)); err != nil {
		log.Warn("relay slots: the status may show a slot on a relay that is gone", "err", err)
	} else {
		go h.dropSlots(sub)
	}

	if opts.RelayService {
		// Relay only between group members. One relayed connection may
		// carry a gigabyte each way, so that model files get through; a
		// download that is cut there connects again and goes on.
		_, err := relay.New(lh,
			relay.WithLimit(&relay.RelayLimit{Duration: 2 * time.Hour, Data: 1 << 30}),
			relay.WithACL(&relayACL{h: h}))
		if err != nil {
			lh.Close()
			return nil, fmt.Errorf("p2p: relay service: %w", err)
		}
		log.Info("relay service enabled for group members")
	}

	lh.SetStreamHandler(h.pid("join"), h.handleJoin)
	lh.SetStreamHandler(h.pid("roster"), h.rosterPeer(h.handleRoster))
	lh.SetStreamHandler(h.pid("caps"), h.memberOnly(h.handleCaps))
	lh.SetStreamHandler(h.pid("infer"), h.memberOnly(h.handleInfer))
	lh.SetStreamHandler(h.pid("manifest"), h.memberOnly(h.handleManifest))
	lh.SetStreamHandler(h.pid("weights"), h.memberOnly(h.handleWeights))
	lh.SetStreamHandler(h.pid("notes"), h.memberOnly(h.handleNotePush))
	lh.SetStreamHandler(h.pid("notes-sync"), h.memberOnly(h.handleNoteSync))

	lh.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, c network.Conn) {
			p := c.RemotePeer()
			// Before any stream of this connection is taken (the library
			// calls this first): a peer that was removed while it was
			// away is told now, and is from here on what it is without
			// that, a member of other groups or a peer in no group.
			h.tellRemoved(p)
			if g.NetPeer(p) { // a member, or one that is yet to learn its group is closed
				go h.onMemberConnected(p)
			} else if !h.allowed(p) {
				// Let in because an invite is open: it has the time of a
				// join request.
				h.watchStranger(p)
			}
			if h.isRelay(p) {
				// A relay that was away may have lost what it was shown.
				h.mu.Lock()
				for k := range h.shown {
					if strings.HasPrefix(k, p.String()+"/") {
						delete(h.shown, k)
					}
				}
				for k := range h.again {
					if strings.HasPrefix(k, p.String()+"/") {
						delete(h.again, k)
					}
				}
				h.mu.Unlock()
				go h.relayAuth(p)
			}
		},
	})
	g.OnChange = func(groupID string) {
		// Stop work for peers that just left the group before anything else.
		h.cancelGone()
		h.forgetFormerPeers()
		if h.opts.OnGroupChange != nil {
			h.opts.OnGroupChange(groupID)
		}
		h.rosterChanged(groupID)
		h.connectRelays()
		h.wake() // the links may be other members now
	}

	if opts.MDNS {
		svc := mdns.NewMdnsService(lh, "_"+opts.Prefix+"._udp", &mdnsNotifee{h: h})
		if err := svc.Start(); err != nil {
			log.Warn("mDNS discovery failed to start", "err", err)
		} else {
			h.mdns = svc
		}
	}
	// Rows from before a crash, a failed delete or an older build.
	h.forgetFormerPeers()
	go h.connectLoop()
	go h.relayAgainLoop()
	go h.askLoop()
	return h, nil
}

func (h *Host) Close() error {
	h.cancel()
	if h.mdns != nil {
		_ = h.mdns.Close()
	}
	return h.H.Close()
}

func (h *Host) ID() peer.ID { return h.H.ID() }

// Addrs returns our dialable addresses, each ending in /p2p/<id>.
func (h *Host) Addrs() []string {
	var out []string
	for _, a := range h.H.Addrs() {
		out = append(out, a.String()+"/p2p/"+h.H.ID().String())
	}
	return out
}

// decideReachability says whether this node should behave as reachable from
// the internet or as sitting behind a NAT. A node behind a NAT reserves a
// slot on its relays and advertises the relay addresses.
//
// libp2p can find this out by itself, but only by asking several public
// peers to dial back, and a private group has none. So "auto" is a simple
// rule: the node is public if the user announced an address or a network
// interface has a public IPv4 address; otherwise it is private. A public
// IPv6 address does not count, because home and mobile networks hand those
// out and still block incoming connections.
func decideReachability(opts Options, announced bool) string {
	switch {
	case opts.ForcePrivate || opts.Reachability == "private":
		return "private"
	case opts.Reachability == "public":
		return "public"
	case announced || hasPublicIPv4():
		return "public"
	}
	return "private"
}

func hasPublicIPv4() bool {
	addrs, err := manet.InterfaceMultiaddrs()
	if err != nil {
		return false
	}
	for _, a := range addrs {
		if _, err := a.ValueForProtocol(ma.P_IP4); err == nil && manet.IsPublicAddr(a) {
			return true
		}
	}
	return false
}

// relaySet returns the relays this node uses right now: its own configured
// ones, those of every group it is in, and those of an invite being used.
func (h *Host) relaySet() map[peer.ID]peer.AddrInfo {
	out := make(map[peer.ID]peer.AddrInfo, len(h.relays))
	for id, ai := range h.relays {
		out[id] = ai
	}
	// Each list is parsed on its own: the limit on relay addresses is per
	// group, and one group's list must not be able to spoil another's.
	add := func(what string, addrs []string) {
		infos, err := group.ParseRelays(addrs) // validated when the roster or invite was accepted
		if err != nil {
			h.log.Warn("a relay list is not usable and is skipped", "of", what, "count", len(addrs))
			return
		}
		for _, ai := range infos {
			if ai.ID == h.self {
				continue
			}
			if have, ok := out[ai.ID]; ok {
				ai.Addrs = append(append([]ma.Multiaddr{}, have.Addrs...), ai.Addrs...)
			}
			out[ai.ID] = ai
		}
	}
	for _, g := range h.groups.NetGroups() {
		add("group "+group.ShortID(g.ID()), g.Relays())
	}
	h.mu.Lock()
	join := append([]string{}, h.joinRelays...)
	h.mu.Unlock()
	add("an invite", join)
	return out
}

// relaySource feeds the current relays to libp2p's relay client.
//
// It offers only relays we already hold a working connection to (see
// connectRelays). libp2p would otherwise dial the relay itself and then wait
// 20 seconds on a connection the other side closed, which is what a group
// member acting as relay does to anyone who has not joined yet.
func (h *Host) relaySource(_ context.Context, num int) <-chan peer.AddrInfo {
	ch := make(chan peer.AddrInfo, num)
	for id, ai := range h.relaySet() {
		if len(ch) == num {
			break
		}
		if !h.ready.Load() || h.H.Network().Connectedness(id) != network.Connected {
			continue
		}
		if hop, _ := h.H.Peerstore().SupportsProtocols(id, circuitproto.ProtoIDv2Hop); len(hop) == 0 {
			continue
		}
		ch <- ai
	}
	close(ch)
	return ch
}

// connectRelays dials every relay we are not connected to.
func (h *Host) connectRelays() {
	for id, ai := range h.relaySet() {
		if h.H.Network().Connectedness(id) == network.Connected {
			continue
		}
		go func(ai peer.AddrInfo) {
			if sw, ok := h.H.Network().(*swarm.Swarm); ok {
				sw.Backoff().Clear(ai.ID)
			}
			ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
			defer cancel()
			if err := h.H.Connect(ctx, ai); err != nil {
				h.log.Debug("could not reach relay", "relay", ai.ID.String(), "err", err)
			}
		}(ai)
	}
}

func (h *Host) isRelay(p peer.ID) bool {
	_, ok := h.relaySet()[p]
	return ok
}

// RelayState describes one relay for the status output.
type RelayState struct {
	ID        string
	Addrs     []string
	Connected bool
	Reserved  bool // we hold a slot: peers can reach us through it
}

func (h *Host) RelayStates() []RelayState {
	var out []RelayState
	for id, ai := range h.relaySet() {
		st := RelayState{ID: id.String(), Connected: h.H.Network().Connectedness(id) == network.Connected}
		for _, a := range ai.Addrs {
			st.Addrs = append(st.Addrs, manifest.CleanText(a.String(), 256))
		}
		h.slotMu.Lock()
		st.Reserved = st.Connected && h.slots[id]
		h.slotMu.Unlock()
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// slotTag is the name under which the library's relay client
// (p2p/host/autorelay, constant autorelayTag) protects the connection to a
// relay that gave this node a slot.
const slotTag = "autorelay"

// slotTracker is the host's connection manager; it notes on which relays
// this node holds a slot. The library has no call that says so. The
// host's own addresses do not say it either: a relay is listed there
// only when its address is a public one, so never with a relay in the
// same network or on 127.0.0.1 (autorelay, cleanupAddressSet). What the
// library does do, in go-libp2p v0.55.0: it protects the relay's
// connection under slotTag right after the relay gave the slot, takes
// the protection away when the relay did not renew the slot, and forgets
// the slot when the relay is no longer connected (dropSlots does the
// same). TestRelayStateSaysWhetherASlotIsHeld fails if a later version
// stops doing that.
type slotTracker struct {
	*connmgr.BasicConnMgr
	h *Host
}

func (t *slotTracker) Protect(id peer.ID, tag string) {
	if tag == slotTag {
		t.h.slotMu.Lock()
		t.h.slots[id] = true
		t.h.slotMu.Unlock()
	}
	t.BasicConnMgr.Protect(id, tag)
}

func (t *slotTracker) Unprotect(id peer.ID, tag string) bool {
	if tag == slotTag {
		t.h.slotMu.Lock()
		delete(t.h.slots, id)
		t.h.slotMu.Unlock()
	}
	return t.BasicConnMgr.Unprotect(id, tag)
}

// dropSlots forgets the slot on a relay that is no longer connected: the
// relay has given it up, and so has the library's relay client, which
// reads the same events. A slot on a relay that came back is noted after
// these events, when the relay has answered.
func (h *Host) dropSlots(sub event.Subscription) {
	defer sub.Close()
	for {
		select {
		case <-h.ctx.Done():
			return
		case e, ok := <-sub.Out():
			if !ok {
				return
			}
			if ev, ok := e.(event.EvtPeerConnectednessChanged); ok && ev.Connectedness == network.NotConnected {
				h.slotMu.Lock()
				delete(h.slots, ev.Peer)
				h.slotMu.Unlock()
			}
		}
	}
}

// relayIDs returns the relays in a list of relay addresses.
func relayIDs(addrs []string) map[peer.ID]bool {
	out := map[peer.ID]bool{}
	infos, _ := group.ParseRelays(addrs) // validated when the roster or invite was accepted
	for _, ai := range infos {
		out[ai.ID] = true
	}
	return out
}

// relayAuth shows a relay the owner-signed list of a group's member IDs (no
// names, no addresses). A relay needs it before it gives us a slot. A
// server that does not speak this protocol (not this software's relay)
// refuses the stream and nothing is sent.
//
// A relay named by a group is shown that group's list only. A relay from
// this node's own config file is the user's choice for everything, so it is
// shown the list of every group.
func (h *Host) relayAuth(p peer.ID) {
	_, own := h.relays[p]
	// A group this node closed keeps its list at the relays while members
	// are still being told; once the relays are told, RelayClose shows
	// them the closing list instead.
	for _, g := range h.groups.NetGroups() {
		if !own && !relayIDs(g.Relays())[p] || g.IsFinal() {
			continue
		}
		if sr := g.MemberListForRelays(); sr != nil {
			h.relayAuthOne(p, sr)
		}
	}
}

// RelayClose shows the relays of a group this node closed the closing
// list: signed by the owner and naming nobody else, so a relay limited to
// listed groups stops serving the former members. It records, in the
// group, each relay that needs nothing more: one that took the list, one
// that does not serve the group, and one that does not keep lists at all
// (it does not speak the protocol). A relay that cannot be reached is tried again by the
// caller. It reports whether every relay is done.
func (h *Host) RelayClose(g *group.Group) bool {
	sml, err := g.ClosingList()
	if err != nil || sml == nil {
		return true
	}
	// The relays of the node's own configuration were shown this group's
	// list as well (see relayAuth), so they are told too.
	to := relayIDs(g.Relays())
	for p := range h.relays {
		to[p] = true
	}
	done := g.RelaysDone()
	var wg sync.WaitGroup
	for p := range to {
		if done[p] {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if h.relayAuthOne(p, sml) {
				g.RelayDone(p)
			}
		}()
	}
	wg.Wait()
	return len(g.RelaysDone()) >= len(to)
}

// relayAuthOne shows a relay one list. It reports whether the relay
// answered, or cannot be asked at all because it does not speak the
// protocol; false means it could not be reached, or that it refused the
// list only because of its clock.
//
// One relay is shown one list at a time. Lists are shown when the relay
// connects, after a change of a group and when a group is closed, and
// those happen together; a relay lets one peer have relayAuthStreams
// streams for this, and a list whose stream it refused would not be shown
// again before the next change. Whoever waited here for another to show
// the same list finds it shown.
func (h *Host) relayAuthOne(p peer.ID, sr *pb.SignedMemberList) (done bool) {
	mu, _ := h.relayAuthMu.LoadOrStore(p, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	defer mu.(*sync.Mutex).Unlock()
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	// refused: the relay answered and did not take the list; before: it
	// had refused this list already.
	refused, before := false, false
	if ml, err := group.VerifyMemberList(sr); err == nil {
		// A relay is shown the same list once, not at every change of
		// anything: in a large group the list is tens of kilobytes.
		key := p.String() + "/" + ml.GroupId
		val := fmt.Sprintf("%d/%d", ml.Version, ml.ExpiresUnix)
		h.mu.Lock()
		same := h.shown[key] == val
		if a, ok := h.again[key]; ok && a.val == val {
			before = true
			if time.Now().Before(a.at) {
				same = true // refused a moment ago: not yet
			}
		}
		h.mu.Unlock()
		if same {
			return true
		}
		defer func() {
			if !done {
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if !refused {
				h.shown[key] = val
				delete(h.again, key)
				return
			}
			// A relay serves only the groups its operator listed, and the
			// operator may list this one after the owner named the relay:
			// a list that was refused is shown again, by the group's owner
			// soon and by every other member seldom. When the relay has
			// taken it from one of them, the others get their slot
			// without showing it (the library asks for a slot again every
			// relayRetry).
			wait := relayAgainMember
			if o, err := group.OwnerOf(ml.GroupId); err == nil && o == h.H.ID() {
				wait = relayAgainOwner
			}
			h.again[key] = relayAgain{val: val, at: time.Now().Add(wait)}
		}()
	}
	s, err := h.H.NewStream(ctx, p, h.pid("relay-auth"))
	if err != nil {
		// A server that does not speak this protocol: nothing to tell it.
		return strings.Contains(err.Error(), "protocols not supported")
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(10 * time.Second))
	if err := writeMsg(s, &pb.RelayAuthRequest{MemberList: sr}); err != nil {
		return false
	}
	var resp pb.RelayAuthResponse
	if err := readMsg(newReader(s), &resp, 4096); err != nil {
		return false
	}
	if !resp.Ok {
		refused = true
		// Said once for a list, not at every time it is shown again.
		if !before {
			h.log.Warn("a relay does not serve this group; if its operator has not listed the group yet, they need the owner's ID (relay allow ID); the list is shown to the relay again",
				"relay", p.String(), "reason", manifest.CleanText(resp.Error, 200))
		}
	}
	// A relay that refuses the list because it is signed ahead of the
	// relay's clock has not taken it: the list is not noted as shown and
	// is shown again at the next occasion (when the relay connects, when
	// the group changes, when the owner signs a fresh one). The relay
	// says so with this text; an answer has no other field for it.
	return resp.Ok || resp.Error != group.ErrMemberListAhead.Error()
}

// relayAgain is a list that a relay refused: which one, and when it is
// shown again.
type relayAgain struct {
	val string
	at  time.Time
}

// How long after a refusal a list is shown to the relay again: by the
// group's owner, who is the one that asks the relay's operator to list the
// group, and by any other member. A list is up to 513 KiB, so members of
// a large group must not all send it every few seconds to a relay that
// does not serve them.
const (
	relayAgainOwner  = 10 * time.Second
	relayAgainMember = 10 * time.Minute
	relayAgainLook   = 5 * time.Second
)

// relayAgainLoop shows relays the lists they refused, when their time has
// come. It does nothing while no relay has refused a list.
func (h *Host) relayAgainLoop() {
	t := time.NewTicker(relayAgainLook)
	defer t.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-t.C:
		}
		now := time.Now()
		due := map[peer.ID]bool{}
		was := map[string]time.Time{}
		h.mu.Lock()
		for k, a := range h.again {
			if now.Before(a.at) {
				continue
			}
			id, _, _ := strings.Cut(k, "/")
			if p, err := peer.Decode(id); err == nil {
				due[p] = true
			}
			was[k] = a.at
		}
		h.mu.Unlock()
		for p := range due {
			if h.isRelay(p) && h.H.Network().Connectedness(p) == network.Connected {
				h.relayAuth(p)
			}
		}
		// What was not shown just now belongs to a group or a relay that
		// is gone, or to a relay that is away (it is shown everything
		// when it connects): the entry does not stay.
		h.mu.Lock()
		for k, at := range was {
			if a, ok := h.again[k]; ok && a.at.Equal(at) {
				delete(h.again, k)
			}
		}
		h.mu.Unlock()
	}
}

// allowed is the connection allowlist: members of any of our groups, our
// relays, and the owner we are joining.
func (h *Host) allowed(p peer.ID) bool {
	if h.groups.NetPeer(p) || h.isRelay(p) {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.joinTarget == p
}

// relayOf returns the relay a relayed connection runs through.
func relayOf(remote ma.Multiaddr) (peer.ID, bool) {
	if remote == nil {
		return "", false
	}
	before, _, relayed := strings.Cut(remote.String(), "/p2p-circuit")
	if !relayed {
		return "", false
	}
	i := strings.LastIndex(before, "/p2p/")
	if i < 0 {
		return "", true
	}
	id, err := peer.Decode(before[i+len("/p2p/"):])
	if err != nil {
		return "", true // relayed through something we cannot name: refused by RelayOK
	}
	return id, true
}

// RelayOK decides whether peer p may talk to us through relay r. A relay
// belongs to the groups that list it. Without this check a member of one
// group, who learns all our addresses once connected, could reach us
// through a relay that another group pays for and trusts.
func (h *Host) RelayOK(r, p peer.ID) bool {
	if r == "" {
		return false
	}
	if _, own := h.relays[r]; own {
		return true // from our own config file: the user's relay for everything
	}
	h.mu.Lock()
	joining := h.joinTarget == p && relayIDs(h.joinRelays)[r]
	h.mu.Unlock()
	if joining {
		return true
	}
	for _, g := range h.groups.All() {
		// The group's relays, and members of the group acting as relay.
		if !relayIDs(g.Relays())[r] && !g.IsMember(r) {
			continue
		}
		if g.IsMember(p) || g.IsOwner() && g.HasOpenInvites() {
			return true
		}
	}
	// A member of a group this node closed, until it has been told.
	for _, g := range h.groups.Closing() {
		if relayIDs(g.Relays())[r] && slices.Contains(g.Untold(), p) {
			return true
		}
	}
	return false
}

// gater enforces the allowlist on every connection, in both directions.
type gater struct{ h *Host }

func (g *gater) InterceptPeerDial(p peer.ID) bool                                { return g.h.allowed(p) }
func (g *gater) InterceptAddrDial(peer.ID, ma.Multiaddr) bool                    { return true }
func (g *gater) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) { return true, 0 }

func (g *gater) InterceptAccept(c network.ConnMultiaddrs) bool {
	setSocketBuffer(c, g.h.opts.SocketBuffer)
	return g.h.acceptRelayed(c)
}

// setSocketBuffer bounds what one TCP connection may hold in the kernel,
// in each direction. The system's own size grows to megabytes for a
// connection that carries a file. That is right for a node on its own
// computer; a thousand simulated nodes in one process share one kernel
// pool, and while they copied a model that pool stayed full (10,900 of
// 10,923 buffers, a million refused requests a minute) and the copy did
// not end (docs/PERF-REVIEW.md, 2026-12-27). c is what libp2p hands to a
// gater; a connection that is not TCP (QUIC, through a relay) is left alone.
func setSocketBuffer(c any, bytes int) {
	if bytes <= 0 {
		return
	}
	if tc, ok := c.(interface {
		SetReadBuffer(int) error
		SetWriteBuffer(int) error
	}); ok {
		_ = tc.SetReadBuffer(bytes)
		_ = tc.SetWriteBuffer(bytes)
	}
}

func (g *gater) InterceptSecured(dir network.Direction, p peer.ID, addrs network.ConnMultiaddrs) bool {
	if dir == network.DirOutbound {
		setSocketBuffer(addrs, g.h.opts.SocketBuffer) // an accepted one has it already
	}
	// An unknown peer may connect only while an owned group has an unused
	// invite, and then it can only use the join protocol.
	if !g.h.allowed(p) && !(dir == network.DirInbound && g.h.groups.HasOpenInvites()) {
		return false
	}
	if r, relayed := relayOf(addrs.RemoteMultiaddr()); relayed && !g.h.RelayOK(r, p) {
		return false
	}
	return true
}

// relayACL lets only members of one of our groups use our relay, and only
// to reach a member of the same group.
type relayACL struct{ h *Host }

func (a *relayACL) AllowReserve(p peer.ID, _ ma.Multiaddr) bool { return a.h.groups.IsMember(p) }
func (a *relayACL) AllowConnect(src peer.ID, _ ma.Multiaddr, dest peer.ID) bool {
	for _, g := range a.h.groups.Shared(src) {
		if g.IsMember(dest) {
			return true
		}
	}
	return false
}

type mdnsNotifee struct{ h *Host }

func (n *mdnsNotifee) HandlePeerFound(ai peer.AddrInfo) {
	if ai.ID == n.h.H.ID() || !n.h.groups.IsMember(ai.ID) {
		return
	}
	if n.h.H.Network().Connectedness(ai.ID) == network.Connected {
		return
	}
	ctx, cancel := context.WithTimeout(n.h.ctx, 10*time.Second)
	defer cancel()
	if err := n.h.H.Connect(ctx, ai); err == nil {
		n.h.log.Info("connected to group member found on the local network", "peer", ai.ID.String())
	}
}

// connectLoop keeps trying to reach every group member.
func (h *Host) connectLoop() {
	t := time.NewTicker(20 * time.Second)
	defer t.Stop()
	for {
		h.ConnectMembers()
		select {
		case <-h.ctx.Done():
			return
		case <-h.kick:
			// Changes come in bursts while a group fills up.
			select {
			case <-h.ctx.Done():
				return
			case <-time.After(time.Second):
			}
		case <-t.C:
		}
	}
}

// rosterAskEvery is how often a member of a large group asks for the
// roster outside its links.
const rosterAskEvery = 5 * time.Minute

// askLoop makes this node ask for the roster of every large group it is
// in, outside its links, about every rosterAskEvery; each round waits
// between three and five quarters of that, so that the members of a group
// do not all ask at the same moment.
func (h *Host) askLoop() {
	every := h.opts.RosterAsk
	if every <= 0 {
		every = rosterAskEvery
	}
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-time.After(every*3/4 + rand.N(every/2+1)):
		}
		for _, g := range h.groups.All() {
			if !g.IsOwner() && !h.AllLinked(g) {
				h.askOutside(g)
			}
		}
	}
}

// askOutside exchanges the roster of a large group with its owner, or, if
// the owner cannot be reached, with a member picked at random that is not
// one of this node's links; the newer roster wins on both sides, as in
// every exchange.
//
// In a large group a roster reaches a node through its links only. A
// member's place among the others follows from its ID, so whoever holds
// one invite with enough uses can make keys until all links of a chosen
// member are its own, and then keep a removal from that member for as
// long as it likes (docs/SECURITY-REVIEW.md, S9). The owner signs the
// roster, so it has the newest; a member picked at random among thousands
// is unlikely to be the same person's.
func (h *Host) askOutside(g *group.Group) {
	ctx, cancel := context.WithTimeout(h.ctx, 20*time.Second)
	defer cancel()
	owner, err := group.OwnerOf(g.ID())
	if err == nil && h.askOne(ctx, g, owner) == nil {
		return
	}
	var others []peer.ID
	for _, p := range g.Members() {
		if p != h.self && p != owner && !h.LinkedIn(g, p) {
			others = append(others, p)
		}
	}
	rand.Shuffle(len(others), func(i, j int) { others[i], others[j] = others[j], others[i] })
	// A few tries: members of a large group are often away.
	for _, p := range others[:min(len(others), 3)] {
		if h.askOne(ctx, g, p) == nil {
			return
		}
	}
	h.log.Debug("nobody outside the links could be asked for the roster", "group", group.ShortID(g.ID()))
}

// askOne exchanges a group's roster with one member, dialling it if
// needed. A connection that was opened only for this, and that neither
// side has used for anything else meanwhile, is closed again: otherwise the owner of a
// group of thousands would hold a connection of every member that asked
// in the last two minutes.
func (h *Host) askOne(ctx context.Context, g *group.Group, p peer.ID) error {
	if !g.IsMember(p) {
		return errors.New("not a member")
	}
	was := h.Connected(p)
	if err := h.Reach(ctx, p); err != nil {
		return err
	}
	mark := time.Now()
	h.rosterStats.asked.Add(1)
	err := h.syncRoster(ctx, p, g)
	if !was && !h.IsLink(p) {
		h.mu.Lock()
		unused := !h.used[p].After(mark)
		h.mu.Unlock()
		// As in closeIdle: only the side that opened a connection closes
		// it, and not while a stream is open on it. The member may have
		// begun to use the connection for something of its own (a
		// request, a file) while the roster was exchanged, and "used"
		// above knows only what this node did with it.
		if unused && mineAndUnused(h.H.Network(), p) {
			_ = h.H.Network().ClosePeer(p)
		}
	}
	return err
}

// mineAndUnused reports whether every connection to a peer was opened by
// this node and none of them has an open stream.
func mineAndUnused(n network.Network, p peer.ID) bool {
	conns := n.ConnsToPeer(p)
	for _, c := range conns {
		if st := c.Stat(); st.Direction != network.DirOutbound || st.NumStreams > 0 {
			return false
		}
	}
	return len(conns) > 0
}

// minLive is how many of its links a member of a large group wants
// connected. Below that it also connects to the members that follow it in
// the group's order, so that a group where many are offline stays in one piece.
const minLive = 6

// wanted returns the members this node keeps a connection to: its links in
// every group (in a small group that is everybody), stand-ins for links
// that are offline, and the members of a group it closed that are yet to
// be told.
func (h *Host) wanted() map[peer.ID]bool {
	out := map[peer.ID]bool{}
	for _, g := range h.groups.All() {
		for _, p := range g.Links(h.self, h.opts.ConnectAll) {
			out[p] = true
		}
	}
	for _, g := range h.groups.Closing() {
		for _, p := range g.Untold() {
			out[p] = true
		}
	}
	h.mu.Lock()
	for p := range h.extra {
		out[p] = true
	}
	h.mu.Unlock()
	return out
}

// standIns finds, for every large group in which fewer than minLive links
// are connected, members to connect to in their place.
func (h *Host) standIns(round int) map[peer.ID]bool {
	extra := map[peer.ID]bool{}
	for _, g := range h.groups.All() {
		links := g.Links(h.self, h.opts.ConnectAll)
		if len(links) >= g.Size()-1 {
			continue // everybody is a link already
		}
		linked := map[peer.ID]bool{}
		live := 0
		for _, p := range links {
			linked[p] = true
			if h.Connected(p) {
				live++
			}
		}
		need := min(minLive, len(links)) - live
		if need <= 0 {
			continue
		}
		// Those that are connected already count first; then a few are
		// tried, other ones every round, since most may be offline.
		near := g.After(h.self, 0, 96)
		for _, p := range near {
			if need > 0 && !linked[p] && !extra[p] && h.Connected(p) {
				extra[p] = true
				need--
			}
		}
		for i := 0; i < len(near) && need > 0; i++ {
			p := near[(i+round*2*minLive)%len(near)]
			if !linked[p] && !extra[p] {
				extra[p] = true
				need--
			}
		}
	}
	return extra
}

// addrsOf returns every address a member may be reached at: from the
// rosters, from earlier sessions, and through the relays of the groups we
// share with it.
func (h *Host) addrsOf(id peer.ID) []string {
	var out []string
	var relays map[peer.ID]peer.AddrInfo
	for _, g := range h.groups.NetGroups() {
		if !g.IsMember(id) || g.IsClosing() && !slices.Contains(g.Untold(), id) {
			continue
		}
		out = append(out, g.MemberAddrs(id)...)
		if relays == nil {
			relays = h.relaySet()
		}
		of := relayIDs(g.Relays())
		for rid, ai := range relays {
			if _, own := h.relays[rid]; !own && !of[rid] {
				continue
			}
			for _, ra := range ai.Addrs {
				out = append(out, ra.String()+"/p2p/"+rid.String()+"/p2p-circuit")
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	if saved, _ := h.st.PeerAddrs(id.String()); len(saved) > 0 {
		out = append(out, saved...)
	}
	return out
}

// dial connects to one member. If it is reached through a relay only, its
// own addresses are tried: which side dialled first decides whether a pair
// starts on the relay, and a pair that can connect directly should not
// stay there, on the relay operator's bandwidth.
func (h *Host) dial(ctx context.Context, id peer.ID) error {
	state := h.H.Network().Connectedness(id)
	if state == network.Connected {
		return nil
	}
	direct := state == network.Limited
	ai := peer.AddrInfo{ID: id}
	var own []ma.Multiaddr // the member's own addresses, no relay in them
	seen := map[string]bool{}
	for _, a := range h.addrsOf(id) {
		a = strings.TrimSuffix(a, "/p2p/"+id.String())
		if seen[a] {
			continue
		}
		seen[a] = true
		if maddr, err := ma.NewMultiaddr(a); err == nil {
			ai.Addrs = append(ai.Addrs, maddr)
			if !strings.Contains(a, "/p2p-circuit") {
				own = append(own, maddr)
			}
		}
	}
	// A member with no address of its own is dialled as before, also
	// when a relayed connection seems to exist: after a relay cut one
	// side can hold a dead one for a while, and dialling again is
	// what brings the pair back quickly.
	if direct = direct && len(own) > 0; direct {
		ai.Addrs = own
	}
	if len(ai.Addrs) == 0 {
		return errors.New("no address is known for this member")
	}
	// libp2p remembers failed dials and skips those addresses for a
	// growing time. We dial known members on a slow timer, so start each
	// round fresh; otherwise a member that just became reachable (for
	// example through a relay) is not found for minutes.
	if sw, ok := h.H.Network().(*swarm.Swarm); ok {
		sw.Backoff().Clear(id)
	}
	if len(own) == 0 {
		// Only through a relay. A relay serves a whole group, and a node
		// that dials many members through it at once (a download that
		// looks for sources does) fills it for everybody: of 17,661 dials
		// under way while 999 simulated nodes copied a model, 12,679
		// waited for the relay (docs/PERF-REVIEW.md, 2026-12-27).
		// The wait for a place has its own limit, and the dial's time
		// starts when it has one: a dial that waited is not cut short.
		wait := time.NewTimer(relayDialWait)
		defer wait.Stop()
		select {
		case h.relayDials <- struct{}{}:
			defer func() { <-h.relayDials }()
		case <-wait.C:
			return errors.New("too many dials through a relay are under way")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if direct {
		// Connect does nothing for a peer it already reaches, so the dial
		// is made on the network itself.
		h.H.Peerstore().AddAddrs(ai.ID, ai.Addrs, time.Minute)
		_, err := h.H.Network().DialPeer(network.WithForceDirectDial(ctx, "leave the relay"), ai.ID)
		if err != nil {
			h.log.Debug("no direct connection to a member reached through a relay", "peer", ai.ID.String(), "err", err)
		}
		return nil // the relayed connection is still there
	}
	return h.H.Connect(ctx, ai)
}

// maxRelayDials is how many dials through a relay one node runs at once.
const maxRelayDials = 4

// relayDialWait is how long a dial through a relay waits for its turn.
const relayDialWait = 10 * time.Second

// Reach makes sure there is a connection to a member, dialling it if there
// is none. In a large group a node is connected to its links only; it
// reaches any other member this way when it has something for exactly that
// member. Such a connection is closed again by the side that opened it,
// once nothing has used it for a while (see closeIdle).
func (h *Host) Reach(ctx context.Context, p peer.ID) error {
	h.touch(p)
	if h.Connected(p) {
		return nil
	}
	if !h.groups.NetPeer(p) {
		return errors.New("not a member of any of this node's groups")
	}
	return h.dial(ctx, p)
}

// touch notes that a connection to a peer is in use.
func (h *Host) touch(p peer.ID) {
	h.mu.Lock()
	h.used[p] = time.Now()
	h.mu.Unlock()
}

// open opens a stream to a member for one of our protocols, connecting to
// it first if needed.
func (h *Host) open(ctx context.Context, p peer.ID, name string) (network.Stream, error) {
	if err := h.Reach(ctx, p); err != nil {
		return nil, err
	}
	return h.H.NewStream(network.WithAllowLimitedConn(ctx, name), p, h.pid(name))
}

// ConnectMembers dials the members this node keeps a connection to and is
// not connected to, and closes connections it opened for one exchange and
// no longer uses.
func (h *Host) ConnectMembers() {
	h.connectRelays()
	h.mu.Lock()
	h.round++
	round := h.round
	h.mu.Unlock()
	extra := h.standIns(round)
	h.mu.Lock()
	h.extra = extra
	h.mu.Unlock()
	want := h.wanted()
	// The connection manager closes connections when there are very many;
	// it must not pick these.
	cm := h.H.ConnManager()
	h.mu.Lock()
	for p := range h.kept {
		if !want[p] {
			cm.Unprotect(p, "member")
			delete(h.kept, p)
		}
	}
	for p := range want {
		if !h.kept[p] {
			cm.Protect(p, "member")
			h.kept[p] = true
		}
	}
	h.mu.Unlock()
	var wg sync.WaitGroup
	for id := range want {
		if h.H.Network().Connectedness(id) == network.Connected {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := h.dial(h.ctx, id); err != nil {
				h.log.Debug("could not reach group member", "peer", id.String(), "err", err)
			}
		}()
	}
	wg.Wait()
	h.closeIdle(want)
}

// closeIdle closes connections to members that are not kept, were opened
// by this node, and have carried nothing for a while. The side that opened
// a connection knows why it did; the other side leaves it alone.
func (h *Host) closeIdle(want map[peer.ID]bool) {
	idle := h.opts.IdleClose
	if idle <= 0 {
		idle = 2 * time.Minute
	}
	now := time.Now()
	h.mu.Lock()
	for p, t := range h.used {
		if now.Sub(t) > 2*idle {
			delete(h.used, p)
		}
	}
	h.mu.Unlock()
	relays := h.relaySet() // read once: the owner of a large group has many connections
	for _, p := range h.H.Network().Peers() {
		if _, relay := relays[p]; want[p] || relay {
			continue
		}
		if !h.groups.NetPeer(p) {
			h.closeStranger(p, now)
			continue
		}
		h.mu.Lock()
		used, joining := h.used[p], h.joinTarget == p
		h.mu.Unlock()
		if joining || now.Sub(used) < idle {
			continue
		}
		mine, busy := false, false
		for _, c := range h.H.Network().ConnsToPeer(p) {
			st := c.Stat()
			mine = mine || st.Direction == network.DirOutbound
			busy = busy || st.NumStreams > 0 || now.Sub(st.Opened) < idle
		}
		if mine && !busy {
			_ = h.H.Network().ClosePeer(p)
			h.log.Debug("closed a connection that is no longer used", "peer", p.String())
		}
	}
}

// closeStranger closes the connections to a peer that is in none of this
// node's groups once it has had the time a join request gets. The gate
// lets such a peer in only while an invite is open, and then it can only
// ask to join. Without this it stayed connected until the group next
// changed, however long that was, and held one of the node's connections.
func (h *Host) closeStranger(p peer.ID, now time.Time) {
	h.mu.Lock()
	spared := h.joinTarget == p || h.joining[p] > 0 // a join in flight ends by itself, see handleJoin
	h.mu.Unlock()
	if spared {
		return
	}
	// A peer that was just removed from a group is sent the roster that
	// removes it by that change's pass (enforceRoster), which then closes
	// the connection. Only a peer that was connected when it was removed
	// is found here, and only until that pass: one that connects later
	// is told as it connects (tellRemoved).
	if h.departed(p) {
		return
	}
	if age := h.strangerAge(p, now); age > 0 && age > h.strangerTime(p, now) {
		if h.allowed(p) {
			return // its join was accepted just now
		}
		_ = h.H.Network().ClosePeer(p)
		h.noteTurned(p, now)
		h.log.Info("closed connections to a peer that did not join in time", "peer", p.String())
	}
}

// noteTurned remembers that a peer in no group was turned away: it did
// not ask to join in time, sent no usable request, or was refused.
func (h *Host) noteTurned(p peer.ID, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.turned) >= 4096 {
		// Peer IDs cost nothing to make: what is remembered is bounded.
		for q, at := range h.turned {
			if now.Sub(at) > strangerBack {
				delete(h.turned, q)
			}
		}
		if len(h.turned) >= 4096 {
			clear(h.turned)
		}
	}
	h.turned[p] = now
}

// A peer that was turned away (it did not ask to join, or its request was
// unusable or refused) and comes back
// within strangerBack has strangerAgain to send a join request, not the
// whole time of one: long enough for the request of somebody who tries
// again with an invite, also through a relay, and no more.
const (
	strangerBack  = time.Minute
	strangerAgain = 3 * time.Second
)

// strangerTime is how long a peer that is in none of this node's groups
// may stay connected without a join request.
func (h *Host) strangerTime(p peer.ID, now time.Time) time.Duration {
	wait := h.opts.StrangerClose
	if wait <= 0 {
		wait = requestWait
	}
	h.mu.Lock()
	at, back := h.turned[p]
	h.mu.Unlock()
	if back && now.Sub(at) < strangerBack {
		wait = min(wait, strangerAgain)
	}
	return wait
}

// watchStranger closes a peer that is in none of this node's groups when
// its time is over. The regular round (ConnectMembers) does the same, but
// only every 20 seconds: a peer that never asked to join stayed for 20 s
// and more instead of the 15 s of a join request
// (docs/SECURITY-REVIEW.md, S5).
func (h *Host) watchStranger(p peer.ID) {
	time.AfterFunc(h.strangerTime(p, time.Now())+100*time.Millisecond, func() {
		if h.ctx.Err() == nil && !h.allowed(p) && h.H.Network().Connectedness(p) == network.Connected {
			h.closeStranger(p, time.Now())
		}
	})
}

// tellRemoved sends a peer that has just connected the roster of every
// group it was removed from while it was not connected, once. A pass
// after a change tells only the peers connected then (enforceRoster), so
// such a peer stayed "yet to be told" until some later change of the
// group, and all that time it was not closed as a peer in no group and
// its roster streams were read (second security review, R2-GROUP-5). It
// is taken off that list here, whether the roster arrives or not: it
// asked for nothing, and a peer that does not take the roster is not
// owed a second one.
func (h *Host) tellRemoved(p peer.ID) {
	var rosters []*pb.SignedRoster
	for _, g := range h.groups.All() {
		// The roster in which it was removed, if this node still has it,
		// never the current one. Without it the peer is told nothing
		// here: it is a peer in no group all the same.
		if sr, _ := g.TakeDeparted(p); sr != nil {
			rosters = append(rosters, sr)
		}
	}
	if len(rosters) == 0 {
		return
	}
	go func() {
		for _, sr := range rosters {
			ctx, cancel := context.WithTimeout(h.ctx, 3*time.Second)
			if err := h.pushRoster(ctx, p, sr); err != nil {
				h.log.Debug("could not send the roster to a peer that was removed while it was away", "peer", p.String(), "err", err)
			}
			cancel()
		}
	}()
}

// departed reports whether a peer left one of this node's groups and has
// not been sent the roster that says so.
func (h *Host) departed(p peer.ID) bool {
	for _, g := range h.groups.All() {
		if g.Departed(p) {
			return true
		}
	}
	return false
}

// rosterPeer refuses a roster stream, before anything is read from it,
// unless the remote peer is a member of one of this node's groups, has yet
// to learn that its group was closed, or has yet to be sent the roster
// that removes it. A peer with no invite, let in while an invite is open,
// could otherwise send rosters of 2 MiB to be checked; a peer that joins
// gets the roster in the answer to its join request.
//
// One more peer is let in, for a minute: the one whose roster has just
// taken this node out of a group or closed it. An owner that closes a
// group sends the last roster on more than one stream (the pass after the
// change, TellClosed, the answer to this node's own exchange) and counts
// a member as told only when a stream of its own was answered. The first
// of them makes this node drop the group, and the owner is then no member
// of anything here; the others must still get their (empty) answer.
func (h *Host) rosterPeer(next network.StreamHandler) network.StreamHandler {
	return func(s network.Stream) {
		if p := s.Conn().RemotePeer(); !h.groups.NetPeer(p) && !h.departed(p) && !h.toldLately(p) {
			_ = s.Reset()
			return
		}
		next(s)
	}
}

func (h *Host) toldLately(p peer.ID) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	at, ok := h.toldBy[p]
	return ok && time.Since(at) < time.Minute
}

// noteToldBy remembers the peer whose roster ended a group for this node.
func (h *Host) noteToldBy(p peer.ID) {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()
	for q, at := range h.toldBy {
		if now.Sub(at) > time.Minute {
			delete(h.toldBy, q)
		}
	}
	if len(h.toldBy) < 64 { // a node is in 16 groups at most
		h.toldBy[p] = now
	}
}

// strangerAge is how long a peer has been connected. The oldest connection
// counts: a new one does not buy more time.
func (h *Host) strangerAge(p peer.ID, now time.Time) (age time.Duration) {
	for _, c := range h.H.Network().ConnsToPeer(p) {
		age = max(age, now.Sub(c.Stat().Opened))
	}
	return age
}

// mayStillJoin reports whether a peer that is in none of this node's
// groups is left connected by a pass over the connections: its join
// request is being handled, or an invite is open and the peer has not yet
// had the time a join request gets.
func (h *Host) mayStillJoin(p peer.ID, now time.Time) bool {
	h.mu.Lock()
	handled := h.joining[p] > 0
	h.mu.Unlock()
	if handled {
		return true
	}
	return h.groups.HasOpenInvites() && h.strangerAge(p, now) <= h.strangerTime(p, now)
}

func (h *Host) onMemberConnected(p peer.ID) {
	var addrs []string
	for _, c := range h.H.Network().ConnsToPeer(p) {
		a := c.RemoteMultiaddr().String()
		if !strings.Contains(a, "/p2p-circuit") && c.Stat().Direction == network.DirOutbound {
			addrs = append(addrs, a)
		}
	}
	if len(addrs) > 0 {
		// Written only when it differs from what was written last: a
		// member reconnects with the same addresses nearly every time, and
		// each write is a transaction.
		slices.Sort(addrs)
		key := strings.Join(addrs, " ")
		// Not for a peer that left meanwhile: its row would stay. A peer
		// that leaves after this is deleted by forgetFormerPeers, which
		// waits for addrMu.
		h.addrMu.Lock()
		if h.groups.NetPeer(p) {
			h.mu.Lock()
			same := h.savedAddrs[p] == key
			if !same {
				if len(h.savedAddrs) >= 8192 {
					clear(h.savedAddrs)
				}
				h.savedAddrs[p] = key
			}
			h.mu.Unlock()
			if !same {
				_ = h.st.PutPeerAddrs(p.String(), addrs)
			}
		}
		h.addrMu.Unlock()
	}
	ctx, cancel := context.WithTimeout(h.ctx, 10*time.Second)
	defer cancel()
	if err := h.SyncRoster(ctx, p); err != nil {
		h.log.Debug("roster sync failed", "peer", p.String(), "err", err)
	}
	if h.opts.OnMember != nil && h.groups.IsMember(p) {
		h.opts.OnMember(p)
	}
}

// enforceRoster runs after every change of a group. It sends the group's
// new roster to every connected member and then closes connections to peers
// that are in none of our groups any more. New requests from a removed peer
// are refused immediately by the membership check on every request,
// independent of this.
func (h *Host) enforceRoster(groupID string) {
	g := h.groups.Get(groupID) // nil if the group ended for us
	closing := h.groups.ClosingGroup(groupID)
	relays := h.relaySet()
	var wg sync.WaitGroup
	for _, p := range h.H.Network().Peers() {
		wg.Add(1)
		go func(p peer.ID) {
			defer wg.Done()
			// The roster lists every member, so it goes only to members and
			// to peers that just left it (so a removed peer learns it was
			// removed). Strangers and members of other groups get nothing.
			// What a peer that left is sent is the roster in which it
			// was removed (group.TakeDeparted), not the one held now:
			// passes wait for each other, and members may have joined
			// since. If this node does not have that roster, nothing.
			send := func(sr *pb.SignedRoster) {
				if sr == nil {
					return
				}
				ctx, cancel := context.WithTimeout(h.ctx, 3*time.Second)
				defer cancel()
				if err := h.pushRoster(ctx, p, sr); err != nil {
					h.log.Debug("could not send the roster", "peer", p.String(), "err", err)
				}
			}
			// A member that is known to hold this roster or a newer one
			// (it sent it, was sent it, or said so in an exchange) is
			// not asked again: in a pass after a change, half of the
			// links of a node have told it already.
			if g != nil && g.IsMember(p) && !h.holds(g, p) {
				ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
				if err := h.syncRoster(ctx, p, g); err != nil {
					h.log.Debug("could not exchange the roster", "peer", p.String(), "err", err)
				}
				cancel()
			}
			if _, relay := relays[p]; relay {
				h.relayAuth(p) // the relay may need the new roster
			}
			// Membership is read again here: the peer may have been removed
			// while the send above was in flight, and must then still get
			// the roster that removes it, also when it stays connected
			// because it is in another of our groups.
			departed := false
			if g != nil {
				if sr, was := g.TakeDeparted(p); was {
					send(sr)
					departed = true
				}
			}
			if closing != nil {
				h.tellClosed(closing, p)
			}
			if !h.allowed(p) {
				// Changes can follow each other quickly. Before the
				// connection goes, the peer gets every roster that removes
				// it, also one whose own pass has not run yet.
				for _, og := range h.groups.All() {
					if sr, was := og.TakeDeparted(p); was {
						send(sr)
						departed = true
					}
				}
				// A peer that came to join is not a member yet. Every join
				// changes the group and starts a pass, so without this each
				// join cut the joins beside it (26 of 199 at 200 nodes,
				// docs/PERF-REVIEW.md F1). Sparing only a request that is
				// being handled was tried first and was not enough: most of
				// those peers were cut after they connected and before
				// their request was read. Such a peer has the time a join
				// request gets, counted from its connection, and no more:
				// the regular round closes it then (closeStranger). A peer
				// that just left a group is not spared.
				if !departed && h.mayStillJoin(p, time.Now()) {
					return
				}
				// The peer's join may have been accepted since it was
				// looked at above: the request is then no longer being
				// handled, and if it took the invite's last use no
				// invite is open either. It is a member now.
				if !departed && h.allowed(p) {
					return
				}
				_ = h.H.Network().ClosePeer(p)
				h.log.Info("closed connections to a peer that is in none of this node's groups", "peer", p.String())
			}
		}(p)
	}
	wg.Wait()
}

// TellClosed tells every connected member of a group this node closed,
// and waits for it.
func (h *Host) TellClosed(g *group.Group) {
	var wg sync.WaitGroup
	for _, p := range g.Untold() {
		if h.Connected(p) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				h.tellClosed(g, p)
			}()
		}
	}
	wg.Wait()
}

// tellClosed sends the closed roster of a group this node closed to a
// member that has not received it, and records that it arrived.
func (h *Host) tellClosed(g *group.Group, p peer.ID) {
	if !slices.Contains(g.Untold(), p) {
		return
	}
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Second)
	defer cancel()
	if err := h.pushRoster(ctx, p, g.Outgoing()); err != nil {
		h.log.Debug("could not tell a member that the group is closed", "peer", p.String(), "err", err)
		return
	}
	g.MarkTold(p)
	h.log.Info("a member was told that the group is closed", "peer", p.String(), "group", group.ShortID(g.ID()))
}

// ConnectedIn lists the members of one group with a live connection.
func (h *Host) ConnectedIn(g *group.Group) []peer.ID {
	var out []peer.ID
	for _, p := range h.H.Network().Peers() {
		if g.IsMember(p) && h.Connected(p) {
			out = append(out, p)
		}
	}
	return out
}

// IsLink reports whether this node keeps a connection to a member: one of
// its links in a group, or a stand-in for one.
func (h *Host) IsLink(p peer.ID) bool {
	for _, g := range h.groups.Shared(p) {
		if g.Linked(h.self, p, h.opts.ConnectAll) {
			return true
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.extra[p]
}

// LinkedIn reports whether p is one of this node's links in one group, or
// a stand-in for one.
func (h *Host) LinkedIn(g *group.Group, p peer.ID) bool {
	if g.Linked(h.self, p, h.opts.ConnectAll) {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.extra[p] && g.IsMember(p)
}

// AllLinked reports whether every member of a group is a link of this
// node: the group is small.
func (h *Host) AllLinked(g *group.Group) bool {
	all := h.opts.ConnectAll
	if all <= 0 {
		all = group.ConnectAll
	}
	return g.Size() <= all
}

// ConnectedMembers lists the members of every group with a live connection.
func (h *Host) ConnectedMembers() []peer.ID {
	var out []peer.ID
	for _, p := range h.H.Network().Peers() {
		if h.groups.IsMember(p) && h.Connected(p) {
			out = append(out, p)
		}
	}
	return out
}

// Connected reports whether there is a live connection to a peer.
func (h *Host) Connected(p peer.ID) bool {
	c := h.H.Network().Connectedness(p)
	return c == network.Connected || c == network.Limited
}

// IsRelayed reports whether we only reach a peer through a relay.
func (h *Host) IsRelayed(p peer.ID) bool {
	conns := h.H.Network().ConnsToPeer(p)
	if len(conns) == 0 {
		return false
	}
	for _, c := range conns {
		if !isCircuit(c) {
			return false
		}
	}
	return true
}

// BehindRelay reports whether a member can only be reached through a
// relay: its connections are all relayed, or, without a connection, every
// address known for it leads through a relay. IsRelayed alone says "no"
// for a member that is not connected, and a download then counted such a
// member as one it reaches directly and dialled it, through the relay.
func (h *Host) BehindRelay(p peer.ID) bool {
	if len(h.H.Network().ConnsToPeer(p)) > 0 {
		return h.IsRelayed(p)
	}
	addrs := h.addrsOf(p)
	for _, a := range addrs {
		if !strings.Contains(a, "/p2p-circuit") {
			return false
		}
	}
	return len(addrs) > 0
}

func isCircuit(c network.Conn) bool {
	return strings.Contains(c.RemoteMultiaddr().String(), "/p2p-circuit") ||
		strings.Contains(c.LocalMultiaddr().String(), "/p2p-circuit")
}

// Join uses an invite token to become a member of a group.
func (h *Host) Join(ctx context.Context, token, name string) error {
	si, inv, err := group.ParseInvite(token)
	if err != nil {
		return err
	}
	if err := h.groups.CanJoin(inv.GroupId); err != nil {
		return err
	}
	owner, err := group.OwnerOf(inv.GroupId)
	if err != nil {
		return err
	}
	ai := peer.AddrInfo{ID: owner}
	for _, a := range inv.OwnerAddrs {
		a = strings.TrimSuffix(a, "/p2p/"+owner.String())
		if maddr, err := ma.NewMultiaddr(a); err == nil {
			ai.Addrs = append(ai.Addrs, maddr)
		}
	}
	// The owner may be reachable only through the group's relays.
	relays, _ := group.ParseRelays(inv.Relays) // validated by ParseInvite
	for _, rl := range relays {
		for _, ra := range rl.Addrs {
			if c, err := ma.NewMultiaddr(ra.String() + "/p2p/" + rl.ID.String() + "/p2p-circuit"); err == nil {
				ai.Addrs = append(ai.Addrs, c)
			}
		}
	}
	h.mu.Lock()
	h.joinTarget = owner
	h.joinRelays = inv.Relays
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.joinTarget = ""
		h.joinRelays = nil
		h.mu.Unlock()
	}()
	// A join is asked for by the user. After a dial that failed libp2p
	// does not dial the same addresses again for a growing time and
	// answers "dial backoff" at once: of 575 joins that were repeated
	// while 1,000 simulated nodes joined, 444 failed that way without a
	// dial (docs/PERF-REVIEW.md, 2026-12-27).
	if sw, ok := h.H.Network().(*swarm.Swarm); ok {
		sw.Backoff().Clear(owner)
	}
	if err := h.H.Connect(ctx, ai); err != nil {
		return fmt.Errorf("cannot reach the group owner: %w", err)
	}
	s, err := h.H.NewStream(network.WithAllowLimitedConn(ctx, "join"), owner, h.pid("join"))
	if err != nil {
		// With no usable invite left, the owner's node refuses strangers at
		// the connection level, so there is no protocol answer to show.
		return fmt.Errorf("the owner's node refused the connection; the invite is probably used up, expired or revoked (%w)", err)
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(20 * time.Second))
	if err := writeMsg(s, &pb.JoinRequest{Invite: si, Name: name}); err != nil {
		return err
	}
	var resp pb.JoinResponse
	if err := readMsg(newReader(s), &resp, group.MaxRosterBytes+1024); err != nil {
		return fmt.Errorf("join: %w", err)
	}
	if !resp.Ok {
		// The reason is the peer's text: cleaned and cut before it is
		// shown on a terminal or a page.
		return fmt.Errorf("the owner refused the invite: %s", manifest.CleanText(resp.Error, 200))
	}
	res, err := h.groups.Apply(resp.Roster, inv.GroupId)
	if err != nil {
		return err
	}
	if res != group.Updated {
		return errors.New("join: the owner's roster does not include this node")
	}
	h.wake()
	return nil
}

// wake makes connectLoop run now.
func (h *Host) wake() {
	select {
	case h.kick <- struct{}{}:
	default:
	}
}

// rosterStamp is how new a member's roster of a group is known to be.
type rosterStamp struct {
	version uint64
	expires int64
}

// noteStamp records that a member holds at least this roster of a group.
func (h *Host) noteStamp(groupID string, p peer.ID, version uint64, expires int64) {
	h.stampMu.Lock()
	defer h.stampMu.Unlock()
	if h.stamps == nil {
		h.stamps = map[string]map[peer.ID]rosterStamp{}
	}
	m := h.stamps[groupID]
	if m == nil {
		m = map[peer.ID]rosterStamp{}
		h.stamps[groupID] = m
	}
	if len(m) > 2*group.MaxMembers {
		clear(m)
	}
	if was := m[p]; version > was.version || version == was.version && expires > was.expires {
		m[p] = rosterStamp{version, expires}
	}
}

// holds reports whether a member is known to hold this node's roster of a
// group or a newer one. What is known comes from exchanges with that
// member on this run; a member's roster never goes back.
func (h *Host) holds(g *group.Group, p peer.ID) bool {
	v, exp := g.Stamp()
	h.stampMu.Lock()
	defer h.stampMu.Unlock()
	was, ok := h.stamps[g.ID()][p]
	return ok && (was.version > v || was.version == v && was.expires >= exp)
}

// rosterChanged starts a pass over the connected members after a change
// of a group. Changes that arrive while a pass for the group is waiting
// are covered by that pass. In a large group passes keep a distance: while
// it fills up, its roster changes all the time, and each version is
// hundreds of kilobytes that every member would fetch.
func (h *Host) rosterChanged(groupID string) {
	h.mu.Lock()
	if hurry, pending := h.passes[groupID]; pending {
		// A pass is waiting. A roster that only adds members is covered
		// by it; one in which a member is gone must not wait out the
		// long gap of a large group.
		if g := h.groups.Get(groupID); g != nil && g.RemovedLately(time.Minute) {
			select {
			case <-hurry:
			default:
				close(hurry)
			}
		}
		h.mu.Unlock()
		return
	}
	hurry := make(chan struct{})
	h.passes[groupID] = hurry
	last := h.lastPass[groupID]
	wait := time.Duration(0)
	if g := h.groups.Get(groupID); g != nil && g.Size() > max(h.opts.ConnectAll, group.ConnectAll) {
		// A roster of a large group is large (150 kB with 1,000 members),
		// and while members join there is a new one all the time: the
		// larger the group, the longer a node waits between two rounds,
		// up to 10 seconds. A removal does not wait that long.
		gap := 2 * time.Second
		if n := g.Size(); n > 256 && !g.RemovedLately(time.Minute) {
			gap = min(time.Duration(n)*gap/256, 10*time.Second)
		}
		wait = time.Until(h.lastPass[groupID].Add(gap))
	}
	h.mu.Unlock()
	go func() {
		if wait > 0 {
			select {
			case <-h.ctx.Done():
				return
			case <-time.After(wait):
			case <-hurry:
				// Still two seconds after the pass before.
				if d := time.Until(last.Add(2 * time.Second)); d > 0 {
					select {
					case <-h.ctx.Done():
						return
					case <-time.After(d):
					}
				}
			}
		}
		h.enforceMu.Lock() // one pass at a time
		defer h.enforceMu.Unlock()
		h.mu.Lock()
		delete(h.passes, groupID)
		h.lastPass[groupID] = time.Now()
		h.mu.Unlock()
		h.enforceRoster(groupID)
	}()
}

// DialForTest dials a member through whatever address is known and returns
// the error, for tests that report why two members are not connected.
func (h *Host) DialForTest(ctx context.Context, p peer.ID) error {
	if sw, ok := h.H.Network().(*swarm.Swarm); ok {
		sw.Backoff().Clear(p)
	}
	_, err := h.H.Network().DialPeer(ctx, p)
	return err
}
