package p2p

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"fmt"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	"github.com/libp2p/go-libp2p/x/rate"
	ma "github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/proto"
	"net/netip"
	"testing"
)

// ---------- from security_review_test.go ----------

// reviewP2PLimits returns the resource manager a node runs with (circuitLimits
// with the numbers of New).
func reviewP2PLimits(t *testing.T) network.ResourceManager {
	t.Helper()
	opt, err := circuitLimits(1024, 4096, 2304)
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

func reviewP2PPeer(t *testing.T) peer.ID {
	t.Helper()
	_, pub, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// reviewP2POpenConns opens connection scopes for an address until one is refused,
// at most max, and returns how many were given and the refusal.
func reviewP2POpenConns(t *testing.T, mgr network.ResourceManager, dir network.Direction, addr string, max int, withPeer bool) (int, error) {
	t.Helper()
	a := ma.StringCast(addr)
	for i := 0; i < max; i++ {
		sc, err := mgr.OpenConnection(dir, true, a)
		if err != nil {
			return i, err
		}
		t.Cleanup(sc.Done)
		if withPeer {
			if err := sc.SetPeer(reviewP2PPeer(t)); err != nil {
				return i, err
			}
		}
	}
	return max, nil
}

// fixRelayCountLimits returns a node's resource manager (the limits of New,
// the limits for each address with these relay addresses) without the
// library's limit on how fast one address opens connections, so that a
// test can open connections one after another up to the limit on how many
// are open at once.
func fixRelayCountLimits(t *testing.T, relays ...netip.Addr) network.ResourceManager {
	t.Helper()
	opts := append(addressLimits(relays), rcmgr.WithConnRateLimiters(&rate.Limiter{}))
	mgr, err := resourceManager(nodeCircuitStreamsPerPeer, nodeCircuitStreams, nodeConns, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { mgr.Close() })
	return mgr
}

// Q5 of docs/PERF-REVIEW.md section 6, measured on the resource manager a
// node really builds. Members behind one address (a home or office NAT, a
// VPN exit) are separate peers. A node must be able to hold a connection to
// each of them; go-libp2p v0.55.0 gives one IPv4 address 8 connections at a
// time, counted for incoming and outgoing together, and all connections
// through one relay count as connections of the relay's address.
//
// Since the fix of finding S7 (owner's decision D2): 32 connections at a
// time for any address, 64 for an address of one of the node's relays.
// Since the fix of finding R2-P2P-2 (D2 changed by the owner on
// 2026-12-28) the limit on how fast one address opens connections is no
// longer the library's 16 and one every 5 s: 64 at once and one every 2 s
// for an address, 256 and 8 a second for the address of a relay (connRates).
// The two limits are measured apart: how many at a time on a resource
// manager without the second limit (fixRelayCountLimits), how fast on the
// one a node runs with.
func TestSecurityReview_P2P_ConnectionsPerAddress(t *testing.T) {
	const members = 24 // the links of one member in a group of 4,096 (2*log2 n)

	mgr := fixRelayCountLimits(t)
	in, err := reviewP2POpenConns(t, mgr, network.DirInbound, "/ip4/203.0.113.7/tcp/4801", 100, true)
	t.Logf("incoming, members behind one IPv4 address: %d connected, then: %v", in, err)
	if in < members {
		t.Errorf("only %d of %d members behind one IPv4 address can be connected to a node at once", in, members)
	}
	if in != connsPerAddress {
		t.Errorf("%d incoming connections of one IPv4 address at once, want a refusal after %d", in, connsPerAddress)
	}

	mgr = fixRelayCountLimits(t)
	out, err := reviewP2POpenConns(t, mgr, network.DirOutbound, "/ip4/203.0.113.8/tcp/4801", 100, true)
	t.Logf("outgoing, members behind one IPv4 address: %d connected, then: %v", out, err)
	if out < members {
		t.Errorf("a node can dial only %d of %d members behind one IPv4 address at once", out, members)
	}
	if out != connsPerAddress {
		t.Errorf("%d outgoing connections to one IPv4 address at once, want a refusal after %d", out, connsPerAddress)
	}

	// A relayed connection, as the circuit transport names it to the
	// resource manager (circuitv2/client: Dial passes the dialled address,
	// Conn.RemoteMultiaddr gives relay address + /p2p/<relay>/p2p-circuit).
	relay := reviewP2PPeer(t)
	via := fmt.Sprintf("/ip4/198.51.100.9/tcp/4801/p2p/%s/p2p-circuit", relay)
	mgr = fixRelayCountLimits(t, netip.MustParseAddr("198.51.100.9"))
	rel, err := reviewP2POpenConns(t, mgr, network.DirOutbound, via, 100, true)
	t.Logf("relayed, members through one of the node's relays: %d connected, then: %v", rel, err)
	if rel < members {
		t.Errorf("a node can hold only %d of %d connections through one relay at once (the connection to the relay itself counts too)", rel, members)
	}
	if rel != connsPerRelayAddress {
		t.Errorf("%d connections through one of the node's relays at once, want a refusal after %d", rel, connsPerRelayAddress)
	}
	// The address of a relay stays an address like any other for
	// connections that do not go to the relay, and another address gets
	// nothing from it.
	if n, _ := reviewP2POpenConns(t, mgr, network.DirInbound, "/ip4/198.51.100.10/tcp/4801", 100, true); n != connsPerAddress {
		t.Errorf("%d connections of the address next to a relay's, want %d", n, connsPerAddress)
	}
	// A relay the node did not know when it started (learned from a
	// roster or an invite since): the limit of any other address, which
	// is still above the 24 links.
	mgr = fixRelayCountLimits(t)
	late, err := reviewP2POpenConns(t, mgr, network.DirOutbound, via, 100, true)
	t.Logf("relayed, through a relay learned after start: %d connected, then: %v", late, err)
	if late < members || late != connsPerAddress {
		t.Errorf("%d connections through a relay learned after start, want %d", late, connsPerAddress)
	}
	// IPv6: 32 for a /56 network, 256 for a /48 network.
	mgr = fixRelayCountLimits(t)
	if n, _ := reviewP2POpenConns(t, mgr, network.DirInbound, "/ip6/2001:db8:1:100::1/tcp/4801", 100, true); n != connsPerAddress {
		t.Errorf("%d connections of one IPv6 /56 network, want %d", n, connsPerAddress)
	}
	n48 := connsPerAddress
	for i := 1; i < 16; i++ {
		n, _ := reviewP2POpenConns(t, mgr, network.DirInbound, fmt.Sprintf("/ip6/2001:db8:1:%x00::1/tcp/4801", i+1), 100, true)
		n48 += n
	}
	if n48 != connsPerIPv6Net48 {
		t.Errorf("%d connections of one IPv6 /48 network, want %d", n48, connsPerIPv6Net48)
	}

	// New connections of one address, on the resource manager a node runs
	// with: 64 at once (twice what may be open, so that 32 members behind
	// one address come back in one moment), then one every 2 s, whether
	// the earlier ones are still open or not. Until 2026-12-28 this test
	// expected the library's 16 here and for the links through a relay
	// below (decision D2 as it was); the owner changed D2 with R2-P2P-2.
	mgr = reviewP2PLimits(t)
	a := ma.StringCast("/ip4/203.0.113.9/tcp/4801")
	given := 0
	var refused error
	for i := 0; i < 100; i++ {
		sc, err := mgr.OpenConnection(network.DirInbound, true, a)
		if err != nil {
			refused = err
			continue
		}
		given++
		sc.Done() // closed at once: never more than one open
	}
	t.Logf("100 connections from one IPv4 address, one after another, each closed before the next: %d given, then: %v", given, refused)
	if given != connBurstPerAddress {
		t.Errorf("%d of 100 reconnects from one IPv4 address were accepted, want %d", given, connBurstPerAddress)
	}
	// Through one of the node's relays: all the links at once.
	opt, err := circuitLimits(nodeCircuitStreamsPerPeer, nodeCircuitStreams, nodeConns, netip.MustParseAddr("198.51.100.9"))
	if err != nil {
		t.Fatal(err)
	}
	var cfg libp2p.Config
	if err := opt(&cfg); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cfg.ResourceManager.Close() })
	burst, err := reviewP2POpenConns(t, cfg.ResourceManager, network.DirOutbound, via, members, true)
	t.Logf("relayed, %d links through one of the node's relays opened in one moment: %d connected, then: %v", members, burst, err)
	if burst != members {
		t.Errorf("%d of %d links through one relay connected in one moment, want all", burst, members)
	}
}

// What bounds strangers: the numbers the node's resource manager enforces
// for connections that never say who they are (transient) and for
// connections of many different peers. Loopback addresses, which the
// library exempts from the per-address limits, so this is the bound for an
// attacker with many addresses.
func TestSecurityReview_P2P_ConnectionLimitsMeasured(t *testing.T) {
	mgr := reviewP2PLimits(t)
	n, err := reviewP2POpenConns(t, mgr, network.DirInbound, "/ip4/127.0.0.1/tcp/4801", 100000, false)
	t.Logf("incoming connections that have not yet said who they are (transient): %d, then: %v", n, err)
	if n < 1 || n > 2304/4 {
		t.Errorf("transient incoming connections: %d, want 1..%d (circuitLimits)", n, 2304/4)
	}
	mgr = reviewP2PLimits(t)
	n, err = reviewP2POpenConns(t, mgr, network.DirInbound, "/ip4/127.0.0.1/tcp/4801", 100000, true)
	t.Logf("incoming connections of different peers: %d, then: %v", n, err)
	if n < 2304 {
		t.Errorf("incoming connections of different peers: %d, want at least 2304 (circuitLimits)", n)
	}
	// Streams one peer may have open towards the node, before a protocol
	// is agreed on.
	mgr = reviewP2PLimits(t)
	p := reviewP2PPeer(t)
	streams := 0
	for ; streams < 100000; streams++ {
		ss, err := mgr.OpenStream(p, network.DirInbound)
		if err != nil {
			t.Logf("incoming streams of one peer: %d, then: %v", streams, err)
			break
		}
		t.Cleanup(ss.Done)
	}
	// And once the protocol is known.
	mgr = reviewP2PLimits(t)
	perProto := 0
	for ; perProto < 100000; perProto++ {
		ss, err := mgr.OpenStream(p, network.DirInbound)
		if err == nil {
			err = ss.SetProtocol("/piedpeer/infer/" + ProtocolVersion)
		}
		if err != nil {
			t.Logf("incoming streams of one peer in one of our protocols: %d, then: %v", perProto, err)
			break
		}
		t.Cleanup(ss.Done)
	}
	if perProto == 0 || streams == 0 {
		t.Fatal("no stream was given")
	}
}

// The time a peer's message may take is the stream's deadline; its size is
// checked before memory is taken for it. A message that says it is larger
// than allowed is refused without reading it.
func TestSecurityReview_P2P_ReadMsgRefusesOversize(t *testing.T) {
	var buf bytes.Buffer
	if err := writeMsg(&buf, &pb.InferRequest{Body: make([]byte, 2*smallMsg)}); err != nil {
		t.Fatal(err)
	}
	var req pb.InferRequest
	if err := readMsg(newReader(&buf), &req, smallMsg); err == nil {
		t.Fatal("a message above the limit was read")
	}
	if len(req.Body) != 0 {
		t.Fatal("part of a refused message was kept")
	}
}

// FuzzReviewP2PReadMsg feeds any bytes to the reader of every message a stream
// handler takes from a peer, and to the size checks that follow.
func FuzzReviewP2PReadMsg(f *testing.F) {
	var b bytes.Buffer
	_ = writeMsg(&b, &pb.InferRequest{ModelId: "m", GroupId: "g", Body: []byte("{}"), WaitMs: 5})
	f.Add(b.Bytes())
	b.Reset()
	_ = writeMsg(&b, &pb.WeightsRequest{ModelId: "m", GroupId: "g", Offset: 7, What: &pb.WeightsRequest_Piece{Piece: 3}})
	f.Add(b.Bytes())
	b.Reset()
	_ = writeMsg(&b, &pb.NoteSyncRequest{GroupId: "g", Buckets: 4, Salt: make([]byte, NoteSaltLen), Differ: []byte{1}})
	f.Add(b.Bytes())
	b.Reset()
	_ = writeMsg(&b, &pb.RosterSync{GroupId: "g", Version: 3, DeltaOk: true})
	f.Add(b.Bytes())
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		const max = 64 << 10
		rd := func() *bufio.Reader { return newReader(bytes.NewReader(data)) }
		var join pb.JoinRequest
		_ = readMsg(rd(), &join, max)
		var roster pb.RosterSync
		_ = readMsg(rd(), &roster, max)
		var caps pb.CapsRequest
		_ = readMsg(rd(), &caps, max)
		var infer pb.InferRequest
		_ = readMsg(rd(), &infer, max)
		var mf pb.ManifestRequest
		_ = readMsg(rd(), &mf, max)
		var w pb.WeightsRequest
		_ = readMsg(rd(), &w, max)
		var push pb.NotePush
		if readMsg(rd(), &push, max) == nil {
			_ = validNotes(push.Notes, MaxNotesPerPush)
			_ = validOffers(push.Offers)
		}
		var sync pb.NoteSyncRequest
		if readMsg(rd(), &sync, max) == nil {
			_ = validSync(&sync)
		}
		var auth pb.RelayAuthRequest
		_ = readMsg(rd(), &auth, max)
	})
}

// The wait a member is told with BUSY stays inside its bounds whatever the
// table of waiting members holds, and the table does not grow without end.
func TestSecurityReview_P2P_UploadRefusalsAreBounded(t *testing.T) {
	u := newUploads(1, 0)
	if _, ok := u.take(peer.ID("holder"), false); !ok {
		t.Fatal("no slot")
	}
	for i := 0; i < 3*4096; i++ {
		wait, ok := u.take(peer.ID(fmt.Sprintf("p%d", i)), false)
		if ok || wait < busyWaitMin || wait > busyWaitMax {
			t.Fatalf("refusal %d: ok=%v wait=%s", i, ok, wait)
		}
	}
	if n := len(u.refused); n > 2*4096 {
		t.Fatalf("the table of refused members holds %d entries", n)
	}
}

// ---------- from security_review_fuzz_test.go ----------

// Security review of 2026-12-28: fuzz targets for what a stream handler
// reads from a peer. They hold no finding; they are kept so that a later
// change to a message or a limit is tried against arbitrary bytes.

// reviewMsgs lists every message a handler or a caller reads from a
// stream, with the limit it is read under.
func reviewMsgs() []struct {
	name string
	m    func() proto.Message
	max  int
} {
	return []struct {
		name string
		m    func() proto.Message
		max  int
	}{
		{"JoinRequest", func() proto.Message { return &pb.JoinRequest{} }, smallMsg},
		{"JoinResponse", func() proto.Message { return &pb.JoinResponse{} }, group.MaxRosterBytes + 1024},
		{"RosterSync", func() proto.Message { return &pb.RosterSync{} }, group.MaxRosterBytes + 1024},
		{"CapsRequest", func() proto.Message { return &pb.CapsRequest{} }, smallMsg},
		{"CapsResponse", func() proto.Message { return &pb.CapsResponse{} }, capsMsg},
		{"InferRequest", func() proto.Message { return &pb.InferRequest{} }, 4<<20 + smallMsg},
		{"InferFrame", func() proto.Message { return &pb.InferFrame{} }, frameMsg},
		{"ManifestRequest", func() proto.Message { return &pb.ManifestRequest{} }, smallMsg},
		{"ManifestResponse", func() proto.Message { return &pb.ManifestResponse{} }, manifest.MaxManifestBytes + smallMsg},
		{"WeightsRequest", func() proto.Message { return &pb.WeightsRequest{} }, smallMsg},
		{"WeightsResponse", func() proto.Message { return &pb.WeightsResponse{} }, smallMsg},
		{"NotePush", func() proto.Message { return &pb.NotePush{} }, notePushMsg},
		{"NoteAck", func() proto.Message { return &pb.NoteAck{} }, MaxNotesPerPush*(NoteIDLen+2) + 1024},
		{"NoteSyncRequest", func() proto.Message { return &pb.NoteSyncRequest{} }, noteSyncReqMsg},
		{"NoteSyncResponse", func() proto.Message { return &pb.NoteSyncResponse{} }, noteSyncRespMsg},
		{"RelayAuthRequest", func() proto.Message { return &pb.RelayAuthRequest{} }, group.MaxMemberListBytes + 1024},
		{"RelayAuthResponse", func() proto.Message { return &pb.RelayAuthResponse{} }, 4096},
	}
}

// FuzzSecurityReviewReadMsg: arbitrary bytes on a stream never make
// readMsg panic, and a message that is accepted is never larger than the
// limit it was read under.
func FuzzSecurityReviewReadMsg(f *testing.F) {
	var seed bytes.Buffer
	_ = writeMsg(&seed, &pb.CapsRequest{GroupId: "g", Known: true})
	f.Add(seed.Bytes())
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Add([]byte{0x80, 0x80, 0x80, 0x80, 0x10, 0x0a})
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, c := range reviewMsgs() {
			m := c.m()
			if err := readMsg(bufio.NewReaderSize(bytes.NewReader(data), 4<<10), m, c.max); err != nil {
				continue
			}
			if n := proto.Size(m); n > c.max {
				t.Fatalf("%s: a message of %d bytes passed a limit of %d", c.name, n, c.max)
			}
		}
	})
}

// FuzzSecurityReviewNoteSyncRequest: a room sync request that passes
// validSync can be used the way NotesSync (internal/node/notesync.go) uses
// it: the number of buckets is a power of two within the limit whenever a
// summary is given, and prints and differ have the length that is indexed.
func FuzzSecurityReviewNoteSyncRequest(f *testing.F) {
	ok, _ := proto.Marshal(&pb.NoteSyncRequest{GroupId: "g", Salt: make([]byte, NoteSaltLen), Buckets: 16, Prints: make([]byte, 16*NotePrintLen)})
	f.Add(ok)
	second, _ := proto.Marshal(&pb.NoteSyncRequest{GroupId: "g", Salt: make([]byte, NoteSaltLen), Buckets: 16, Differ: []byte{1, 0}, Have: [][]byte{make([]byte, NoteIDLen)}})
	f.Add(second)
	want, _ := proto.Marshal(&pb.NoteSyncRequest{GroupId: "g", Want: [][]byte{make([]byte, NoteIDLen)}})
	f.Add(want)
	place, _ := proto.Marshal(&pb.NoteSyncRequest{GroupId: "g", Have: [][]byte{make([]byte, NoteIDLen)}, AfterUnixMs: 5, AfterId: make([]byte, NoteIDLen)})
	f.Add(place)
	placeDiffer, _ := proto.Marshal(&pb.NoteSyncRequest{GroupId: "g", Salt: make([]byte, NoteSaltLen), Buckets: 16, Differ: []byte{1, 0}, AfterUnixMs: -1, AfterId: make([]byte, NoteIDLen)})
	f.Add(placeDiffer)
	f.Add([]byte{0x48, 0x05})       // a time without an ID
	f.Add([]byte{0x52, 0x01, 0x00}) // an ID of one byte
	f.Add([]byte{0x28, 0x00, 0x22, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		var req pb.NoteSyncRequest
		if proto.Unmarshal(data, &req) != nil || !validSync(&req) {
			return
		}
		// What is valid once decoded is not refused by the count of
		// entries that runs before decoding.
		if err := checkNoteSync(data); err != nil {
			t.Fatalf("a valid request is refused before decoding: %v", err)
		}
		for _, id := range append(req.Have, req.Want...) {
			if len(id) != NoteIDLen {
				t.Fatalf("an ID of %d bytes passed", len(id))
			}
		}
		if len(req.Have) > MaxNoteHaves || len(req.Want) > MaxNoteWants {
			t.Fatal("too many IDs passed")
		}
		// The place from which the list is answered (after_unix_ms,
		// after_id): a time and a note ID or neither, and only with the
		// list. NotesSync and the store use the ID as a note ID.
		switch len(req.AfterId) {
		case 0:
			if req.AfterUnixMs != 0 {
				t.Fatal("a place without an ID passed")
			}
		case NoteIDLen:
			if len(req.Want) > 0 || len(req.Prints) > 0 {
				t.Fatal("a place passed in a request that is not a list")
			}
		default:
			t.Fatalf("a place with an ID of %d bytes passed", len(req.AfterId))
		}
		// handleNoteSync hands the request to NotesSync in these cases; with
		// want set NotesSync returns before it looks at the summary.
		if len(req.Salt) == 0 || len(req.Want) > 0 {
			if len(req.Salt) == 0 && (req.Buckets != 0 || len(req.Prints) != 0 || len(req.Differ) != 0) {
				t.Fatal("summary fields without a salt passed")
			}
			return
		}
		nb := int(req.Buckets)
		if nb < 1 || nb > MaxNoteBuckets || nb&(nb-1) != 0 {
			t.Fatalf("%d buckets passed", nb)
		}
		if len(req.Prints) > 0 {
			for b := range nb {
				_ = req.Prints[b*NotePrintLen : (b+1)*NotePrintLen]
			}
			return
		}
		if len(req.Differ) != (nb+7)/8 {
			t.Fatalf("differ of %d bytes for %d buckets passed", len(req.Differ), nb)
		}
	})
}

// FuzzSecurityReviewNotePush: a push that passes the two checks of
// handleNotePush holds no more notes, offers or bytes than the limits say.
func FuzzSecurityReviewNotePush(f *testing.F) {
	ok, _ := proto.Marshal(&pb.NotePush{Notes: []*pb.SignedNote{{Note: []byte{1}, Signature: []byte{2}}},
		Offers: []*pb.NoteOffer{{GroupId: "g", Ids: [][]byte{make([]byte, NoteIDLen)}}}})
	f.Add(ok)
	f.Add([]byte{0x0a, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		var req pb.NotePush
		if proto.Unmarshal(data, &req) != nil || !validNotes(req.Notes, MaxNotesPerPush) || !validOffers(req.Offers) {
			return
		}
		// What is valid once decoded is not refused by the count of
		// entries that runs before decoding.
		if err := counted(&req, notePushEntries)(data); err != nil {
			t.Fatalf("a valid push is refused before decoding: %v", err)
		}
		if len(req.Notes) > MaxNotesPerPush || len(req.Offers) > group.MaxGroups {
			t.Fatal("too many notes or offers passed")
		}
		total := 0
		for _, o := range req.Offers {
			total += len(o.Ids)
			for _, id := range o.Ids {
				if len(id) != NoteIDLen {
					t.Fatal("an offered ID of the wrong length passed")
				}
			}
		}
		if total > MaxNoteOffers {
			t.Fatalf("%d offered IDs passed", total)
		}
		for _, sn := range req.Notes {
			if len(sn.Note) == 0 || len(sn.Note)+len(sn.Signature) > MaxNoteBytes {
				t.Fatal("a note of the wrong size passed")
			}
		}
	})
}
