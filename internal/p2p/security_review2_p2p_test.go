package p2p

import (
	"bufio"
	"bytes"
	"fmt"
	"net/netip"
	"runtime"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	ma "github.com/multiformats/go-multiaddr"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// rev2P2PSplitDelta returns a serialized RosterSync of at most max bytes
// whose field "delta" (6) occurs many times; every occurrence holds per
// empty entries of RosterDelta.added (5). A decoder merges the occurrences
// of a field that is one message into one message.
func rev2P2PSplitDelta(max, per int) (raw []byte, entries int) {
	one := make([]byte, 0, 2*per)
	for i := 0; i < per; i++ {
		one = protowire.AppendBytes(protowire.AppendTag(one, 5, protowire.BytesType), nil)
	}
	occ := protowire.AppendBytes(protowire.AppendTag(nil, 6, protowire.BytesType), one)
	for len(raw)+len(occ) <= max {
		raw = append(raw, occ...)
		entries += per
	}
	return raw, entries
}

// A delta that is split over many occurrences of RosterSync.delta passes
// group.CheckSync (it counts each occurrence alone) and is decoded with
// all the entries together: the count before decoding is avoided.
func TestSecurityReview2_P2P_SplitDeltaAvoidsCount(t *testing.T) {
	raw, entries := rev2P2PSplitDelta(group.MaxRosterBytes, group.MaxMembers)
	if err := group.CheckSync(raw); err != nil {
		t.Logf("the check refuses the message: %v", err)
		return
	}
	// As a stream reader takes it (readSync).
	wire := protowire.AppendVarint(nil, uint64(len(raw)))
	wire = append(wire, raw...)
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	before, total := ms.HeapAlloc, ms.TotalAlloc
	var in pb.RosterSync
	err := readSync(bufio.NewReaderSize(bytes.NewReader(wire), 4<<10), &in)
	runtime.GC()
	runtime.ReadMemStats(&ms)
	if err != nil {
		t.Logf("readSync refused it: %v", err)
		return
	}
	got := len(in.Delta.GetAdded())
	held := (int64(ms.HeapAlloc) - int64(before) - int64(len(wire))) >> 20
	total = (ms.TotalAlloc - total) >> 20
	runtime.KeepAlive(&in)
	if got > group.MaxMembers {
		t.Fatalf("a RosterSync of %d bytes with %d entries of delta.added in %d occurrences of delta passed CheckSync and was decoded: %d entries (the limit is %d), about %d MiB held by the decoded message, %d MiB allocated to read it",
			len(raw), entries, entries/group.MaxMembers, got, group.MaxMembers, held, total)
	}
}

// rev2P2PNodeLimits returns the resource manager a node runs with when it
// knows a relay at this address at start (New: streamLimits with
// nodeStreams and the relay's address), the library's rate limit included.
func rev2P2PNodeLimits(t *testing.T, relay netip.Addr) network.ResourceManager {
	t.Helper()
	opt, err := circuitLimits(nodeCircuitStreamsPerPeer, nodeCircuitStreams, nodeConns, relay)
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

// Every relayed connection, incoming or outgoing, is named to the resource
// manager by the relay's address (go-libp2p v0.55.0: circuitv2/client
// Conn.RemoteMultiaddr; upgrader/listener.go:205 for incoming ones, before
// the other side has said who it is; circuitv2/client/transport.go:64 for
// outgoing ones). The library's limit on how fast one address opens
// connections (kept by decision D2) is therefore one bucket of 16 for all
// connections through one relay and the connection to the relay itself,
// filled again with one every 5 s. Whoever can make the relay open
// connections to this node empties it; the connections need not get past
// the handshake. The node then cannot dial a link through its relay, and a
// member that dials it through the relay is refused.
func TestSecurityReview2_P2P_RelayRateBucketIsShared(t *testing.T) {
	relayIP := netip.MustParseAddr("198.51.100.9")
	mgr := rev2P2PNodeLimits(t, relayIP)
	via := ma.StringCast(fmt.Sprintf("/ip4/198.51.100.9/tcp/4801/p2p/%s/p2p-circuit", reviewP2PPeer(t)))

	// A stranger: 40 relayed connections to this node in one moment, each
	// ended at once (as when the handshake fails or the gater refuses the
	// peer). None stays open.
	taken := 0
	for i := 0; i < 40; i++ {
		if sc, err := mgr.OpenConnection(network.DirInbound, false, via); err == nil {
			taken++
			sc.Done()
		}
	}
	// The node now dials one of its links through the relay, a member
	// dials the node through it, and the node dials the relay itself.
	_, errOut := mgr.OpenConnection(network.DirOutbound, false, via)
	_, errIn := mgr.OpenConnection(network.DirInbound, false, via)
	_, errRelay := mgr.OpenConnection(network.DirOutbound, true, ma.StringCast("/ip4/198.51.100.9/tcp/4801"))
	// 5 s later there is one connection again; the stranger takes it.
	time.Sleep(5200 * time.Millisecond)
	again := 0
	if sc, err := mgr.OpenConnection(network.DirInbound, false, via); err == nil {
		again++
		sc.Done()
	}
	_, errLater := mgr.OpenConnection(network.DirOutbound, false, via)
	if errOut != nil || errIn != nil || errRelay != nil || errLater != nil {
		t.Fatalf("a stranger's %d relayed connections (none left open) and %d more after 5 s: the node's dial through its relay: %v; a member's dial to the node through the relay: %v; the node's dial to the relay itself: %v; the node's dial through the relay 5 s later: %v",
			taken, again, errOut, errIn, errRelay, errLater)
	}
}

// rev2P2PHeard returns an answer to "what have you heard" as a node of ours
// can send it by its own bounds (internal/node/known.go: knownSend = 128
// members, knownClaims = 32 claims for a member, knownNames = 2 names).
func rev2P2PHeard(members, claims, names int) *pb.CapsResponse {
	resp := &pb.CapsResponse{NodeVersion: "0.1"}
	for m := 0; m < members; m++ {
		kp := &pb.KnownPeer{PeerId: fmt.Sprintf("12D3KooW%044d", m), Hops: 1}
		for c := 0; c < claims; c++ {
			mi := &pb.ModelInfo{ModelId: fmt.Sprintf("%064x", m<<8|c), Serving: true}
			for n := 0; n < names; n++ {
				mi.Names = append(mi.Names, fmt.Sprintf("m%d", n))
			}
			kp.Models = append(kp.Models, mi)
		}
		resp.Known = append(resp.Known, kp)
	}
	return resp
}

// The largest answer about what a member offers that a node of ours sends
// passes the count of the node that asked (capsEntries), and an answer
// above that count is refused.
//
// This test was written for finding R2-P2P-3: a node could then send 128
// members with 32 claims of 2 names each, 12,416 entries, and the node
// that asked refused them, counting at most 8,192. It asserted that those
// 12,416 entries are accepted. The finding was repaired on the sending
// side: an answer now holds at most 6,272 entries about other members
// (internal/node/known.go: knownEntries = knownSend 128 members, each
// with knownModels 16 models of knownNames 2 names), and the count stayed
// at 8,192, which keeps what a hostile answer costs to decode where it
// was. So the old assertion asks for something no node sends and the
// receiving node must not take. What the finding was about is asserted
// instead: the largest honest answer is accepted, also with as many
// models of the answering member's own as the count leaves room for, and
// one entry more is refused. The numbers of known.go are repeated here
// because this package cannot import internal/node;
// TestPassedOnIsCountedInEntries there checks how a node counts what it
// sends against knownEntries.
func TestSecurityReview2_P2P_HeardAnswerAboveCount(t *testing.T) {
	check := counted(&pb.CapsResponse{}, capsEntries)
	const members, models, names = 128, 16, 2 // knownSend, knownModels, knownNames
	largest := members * (1 + models*(1+names))
	if largest != 6272 || largest > capsEntries {
		t.Fatalf("the largest honest answer has %d entries, the count allows %d", largest, capsEntries)
	}
	resp := rev2P2PHeard(members, models, names)
	raw, _ := proto.Marshal(resp)
	if len(raw) > capsMsg {
		t.Fatalf("the answer is %d bytes, above the size limit: this test shows nothing", len(raw))
	}
	if err := check(raw); err != nil {
		t.Fatalf("an answer of %d bytes (limit %d) that names %d members with %d models of %d names each, %d entries, is refused by the node that asked: %v",
			len(raw), capsMsg, members, models, names, largest, err)
	}
	// With the answering member's own models, up to the count exactly.
	for n := 0; largest+(1+names) <= capsEntries; n++ {
		resp.Models = append(resp.Models, &pb.ModelInfo{ModelId: fmt.Sprintf("%064x", 1<<40|n), Serving: true, Names: []string{"a", "b"}})
		largest += 1 + names
	}
	for ; largest < capsEntries; largest++ {
		resp.Models[0].Names = append(resp.Models[0].Names, "c")
	}
	raw, _ = proto.Marshal(resp)
	if len(raw) > capsMsg {
		t.Fatalf("the answer is %d bytes, above the size limit: this test shows nothing", len(raw))
	}
	if err := check(raw); err != nil {
		t.Fatalf("an answer with exactly %d entries (%d models of the member's own) is refused: %v", capsEntries, len(resp.Models), err)
	}
	// One entry above the count: refused before it is decoded.
	resp.Models[0].Names = append(resp.Models[0].Names, "d")
	raw, _ = proto.Marshal(resp)
	if err := check(raw); err == nil {
		t.Fatalf("an answer with %d entries passed a count of %d", capsEntries+1, capsEntries)
	}
	// And what the test asserted before, which no node sends any more.
	raw, _ = proto.Marshal(rev2P2PHeard(128, 32, 2))
	if err := check(raw); err == nil {
		t.Fatalf("an answer with %d entries passed a count of %d", 128*(1+32+64), capsEntries)
	}
}

// Sound: a short message is decoded from the reader's own buffer
// (readChecked: Peek, then Discard). What was decoded holds no part of
// that buffer: it stays what it was when the next messages are read into
// the same buffer.
func TestSecurityReview2_P2P_DecodedMessageKeepsNoReaderBytes(t *testing.T) {
	var wire bytes.Buffer
	first := &pb.NoteSyncRequest{GroupId: "group-one", Have: [][]byte{bytes.Repeat([]byte{1}, NoteIDLen)}, Salt: bytes.Repeat([]byte{7}, NoteSaltLen)}
	if err := writeMsg(&wire, first); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if err := writeMsg(&wire, &pb.NoteSyncRequest{GroupId: "zzzzzzzzz", Have: [][]byte{bytes.Repeat([]byte{0xee}, NoteIDLen)}, Salt: bytes.Repeat([]byte{0xee}, 3000)}); err != nil {
			t.Fatal(err)
		}
	}
	r := newReader(&wire)
	var got, next pb.NoteSyncRequest
	if err := readMsg(r, &got, noteSyncReqMsg); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		next.Reset()
		if err := readMsg(r, &next, noteSyncReqMsg); err != nil {
			t.Fatal(err)
		}
	}
	if !proto.Equal(&got, first) {
		t.Fatal("a decoded message changed when later messages were read")
	}
}
