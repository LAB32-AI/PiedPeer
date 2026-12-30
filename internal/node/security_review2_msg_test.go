package node

import (
	"bufio"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Second security review (after the fixes), area MSG: hearsay, lookups,
// messages. Each test that proves a finding is skipped after it was seen
// to fail.

// rev2MsgCaps replaces the handler of "what do you offer" on a test node.
func rev2MsgCaps(t *testing.T, n *testNode, h func(s network.Stream, req *pb.CapsRequest)) {
	t.Helper()
	for _, pid := range n.Host.H.Mux().Protocols() {
		if strings.Contains(string(pid), "/caps/") {
			n.Host.H.SetStreamHandler(pid, func(s network.Stream) {
				defer s.Close()
				var req pb.CapsRequest
				if (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(bufio.NewReader(s), &req) != nil {
					_ = s.Reset()
					return
				}
				h(s, &req)
			})
			return
		}
	}
	t.Fatal("no caps protocol")
}

// rev2MsgFar returns a member of a large test group and the members it is
// neither linked nor connected to (at least want of them).
func rev2MsgFar(t *testing.T, nodes []*testNode, gid string, want int) (a *testNode, far []*testNode) {
	t.Helper()
	for _, x := range nodes[1:] {
		far = nil
		for _, y := range nodes[1:] {
			if x != y && !x.Groups.Get(gid).Linked(x.ID.ID, y.ID.ID, 4) {
				far = append(far, y)
			}
		}
		if len(far) >= want {
			a = x
			break
		}
	}
	if a == nil {
		t.Fatalf("no member with %d members that are not its links", want)
	}
	waitLong(t, "no connection to the members that are not links", func() bool {
		a.Host.ConnectMembers()
		for _, y := range far {
			y.Host.ConnectMembers()
			if a.Host.Connected(y.ID.ID) {
				return false
			}
		}
		return true
	})
	return a, far
}

func rev2MsgByID(nodes []*testNode) map[peer.ID]*testNode {
	m := map[peer.ID]*testNode{}
	for _, nd := range nodes {
		m[nd.ID.ID] = nd
	}
	return m
}

// R2-MSG-1 (S14 is not closed). The fix marks a link only when its answer
// was cut off by the lookup's own time limit. A link that ends the
// exchange a moment before that limit (here: it resets the stream after
// 4.5 s; an answer after 4.5 s does the same and even clears a mark) is
// never marked, and every lookup by name of its links waits for it, as
// before the fix.
func TestSecurityReview2_MSG_LinkJustUnderTheLimitIsNeverMarked(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid, h, _, _, _ := reviewMsgHearsayGroup(t)
	byID := rev2MsgByID(nodes)
	var a, slow *testNode
	for _, p := range reviewMsgLinksOf(t, h, gid) {
		if byID[p] != nodes[0] {
			a = byID[p]
			break
		}
	}
	for _, p := range reviewMsgLinksOf(t, a, gid, h.ID.ID) {
		slow = byID[p]
		break
	}
	ask := func() (time.Duration, error) {
		time.Sleep(lookupAge + 100*time.Millisecond) // a new question each time
		start := time.Now()
		_, _, err := chat(t, a, "tiny", []byte(reviewMsgTinyChat))
		return time.Since(start), err
	}
	fast, err := ask()
	if err != nil {
		t.Fatalf("control: %v", err)
	}
	// The link takes the question and gives up just before the limit of a
	// lookup in a large group (5 s).
	rev2MsgCaps(t, slow, func(s network.Stream, _ *pb.CapsRequest) {
		time.Sleep(4500 * time.Millisecond)
		_ = s.Reset()
	})
	first, _ := ask() // as in the test of S14: the first one is not measured
	var took []time.Duration
	for i := 0; i < 3; i++ {
		d, err := ask()
		if err != nil {
			t.Fatalf("lookup %d: %v", i, err)
		}
		took = append(took, d.Round(time.Millisecond))
	}
	t.Logf("all links answer: %v; first lookup with the slow link: %v; the next three: %v; marked slow: %v",
		fast.Round(time.Millisecond), first.Round(time.Millisecond), took, a.Node.slowLink(slow.ID.ID))
	for _, d := range took {
		if d > 2*time.Second {
			t.Errorf("a link that ends the exchange 0.5 s before the time limit held a lookup by name for %v (%v when all answer) and is never marked slow", d, fast.Round(time.Millisecond))
			break
		}
	}
}

// R2-MSG-2 (the gain of S14 on the sibling path). The short wait of the
// fix is for connected members (queryPeers). Members that are dialled
// because they are heard to serve the model (askHeard) are waited for
// without it, for the lookup's limit plus 3 s. So a member that is not a
// link at all - it only tells its own links, truthfully or not, that it
// serves a model - and then says nothing to those that dial it holds
// every lookup for that model for 8 s, on every node of the group that
// has fewer than two links serving it.
func TestSecurityReview2_MSG_SilentHeardMemberHoldsEveryLookup(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 12, time.Hour)
	a, far := rev2MsgFar(t, nodes, gid, 2)
	srv, silent := far[0], far[1]
	model := importModel(t, srv, "tiny", 64<<10, true)
	g := a.Groups.Get(gid)
	links := reviewMsgLinksOf(t, a, gid)
	said := func(p *testNode) *pb.CapsResponse {
		return &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: p.ID.ID.String(), FreeSlots: 2, AgeSeconds: 30, Hops: 1,
			Models: []*pb.ModelInfo{{ModelId: model, Names: []string{"tiny"}, Serving: true}}}}}
	}
	ask := func() (time.Duration, error) {
		time.Sleep(lookupAge + 100*time.Millisecond)
		start := time.Now()
		_, _, err := chat(t, a, "tiny", []byte(reviewMsgTinyChat))
		return time.Since(start), err
	}
	// What an honest link passes on about the member that serves.
	a.Node.learn(g, links[0], said(srv))
	fast, err := ask()
	if err != nil {
		t.Fatalf("control: %v", err)
	}
	// The other member told its links that it serves the model too (an
	// honest link passes that on), and answers nobody that asks.
	var asked atomic.Int32
	rev2MsgCaps(t, silent, func(s network.Stream, _ *pb.CapsRequest) {
		asked.Add(1)
		time.Sleep(40 * time.Second)
		_ = s.Reset()
	})
	a.Node.learn(g, links[1], said(silent))
	var took []time.Duration
	for i := 0; i < 3; i++ {
		d, err := ask()
		if err != nil {
			t.Fatalf("lookup %d: %v", i, err)
		}
		took = append(took, d.Round(time.Millisecond))
	}
	t.Logf("before: %v; with one member that is heard to serve and is silent: %v (it was asked %d times; marked slow: %v)",
		fast.Round(time.Millisecond), took, asked.Load(), a.Node.slowLink(silent.ID.ID))
	for _, d := range took[1:] {
		if d > 2*time.Second {
			t.Errorf("a member that is not a link, heard to serve the model and silent when asked, held a lookup for %v (%v before); the short wait for slow members does not reach members that are dialled", d, fast.Round(time.Millisecond))
			break
		}
	}
}

// R2-MSG-3 (S11 is reduced, not closed). One link can no longer take a
// model out of what is known about a member. It can still keep the member
// from being asked: it says "no free slot" about it with age 0 (the newer
// statement decides the free slots, and an age is the link's word), and
// names other members as serving the same model with free slots. A lookup
// dials at most four members heard to serve, those with a free slot
// first; the four it dials say they do not serve, and the request ends as
// "not found" although this node knows who serves the model. The link is
// asked in every lookup and says the same again, so this holds for as
// long as it likes.
func TestSecurityReview2_MSG_OneLinkCrowdsOutTheServingMember(t *testing.T) {
	if testing.Short() {
		t.Skip("sixteen nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 16, time.Hour)
	a, far := rev2MsgFar(t, nodes, gid, 5)
	srv, others := far[0], far[1:]
	model := importModel(t, srv, "tiny", 64<<10, true)
	g := a.Groups.Get(gid)
	links := reviewMsgLinksOf(t, a, gid)
	honest, liar := links[0], rev2MsgByID(nodes)[links[1]]
	claim := []*pb.ModelInfo{{ModelId: model, Names: []string{"tiny"}, Serving: true}}
	truth := func(age uint32) *pb.CapsResponse {
		return &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: srv.ID.ID.String(), FreeSlots: 2, AgeSeconds: age, Hops: 1, Models: claim}}}
	}
	hears := func() bool {
		return slices.ContainsFunc(a.Node.heard(a.Groups.All()), func(x heardOf) bool {
			return x.peer == srv.ID.ID && slices.ContainsFunc(x.models, func(mi *pb.ModelInfo) bool { return mi.ModelId == model && mi.Serving })
		})
	}
	// The liar answers every "what do you offer": nothing itself; about
	// the serving member "no free slot, a moment ago"; about the others
	// "serves it, 8 free slots, a moment ago".
	var lying atomic.Bool
	lying.Store(true)
	rev2MsgCaps(t, liar, func(s network.Stream, _ *pb.CapsRequest) {
		resp := &pb.CapsResponse{NodeVersion: "0.1"}
		if lying.Load() {
			resp.Known = append(resp.Known, &pb.KnownPeer{PeerId: srv.ID.ID.String(), FreeSlots: 0, AgeSeconds: 0, Hops: 1, Models: claim})
			for _, o := range others {
				resp.Known = append(resp.Known, &pb.KnownPeer{PeerId: o.ID.ID.String(), FreeSlots: 8, AgeSeconds: 0, Hops: 1, Models: claim})
			}
		}
		_, _ = protodelim.MarshalTo(s, resp)
	})
	// An honest link says who serves the model: heard two minutes ago, as
	// is usual for a member some hops away. It says so again every time.
	a.Node.learn(g, honest, truth(120))
	if !hears() {
		t.Fatal("what the honest link said was not kept")
	}
	failed := 0
	var last error
	for i := 0; i < 3; i++ {
		// The members that were dialled a moment ago are not connected
		// any more (in a group of this size the liar has only these few
		// to name; in a large one it names others each time).
		waitLong(t, "no connection to the members that are not links", func() bool {
			return !slices.ContainsFunc(far, func(y *testNode) bool { return a.Host.Connected(y.ID.ID) })
		})
		time.Sleep(lookupAge + 100*time.Millisecond)
		a.Node.learn(g, honest, truth(121+uint32(6*i)))
		if _, _, err := chat(t, a, "tiny", []byte(reviewMsgTinyChat)); err != nil {
			failed++
			last = err
		}
	}
	knows := hears()
	// Control: the same without the liar's words.
	lying.Store(false)
	var ctl error
	for i := 0; i < 4; i++ {
		time.Sleep(lookupAge + 100*time.Millisecond)
		var res *RouteResult
		if res, _, ctl = chat(t, a, "tiny", []byte(reviewMsgTinyChat)); ctl == nil {
			if res.ServedBy != srv.ID.ID.String() {
				t.Fatalf("control: served by %s", res.ServedBy)
			}
			break
		}
	}
	if ctl != nil {
		t.Fatalf("control: with the liar quiet the request still fails: %v", ctl)
	}
	t.Logf("with one lying link: %d of 3 requests failed (last: %v); the node still knew that the member serves the model: %v; with the link quiet the request is served", failed, last, knows)
	if failed > 0 {
		t.Errorf("one link kept a serving member from being asked: %d of 3 requests for a model that a member serves failed (%v), while this node had heard, and still knew (%v), that the member serves it", failed, last, knows)
	}
}

// R2-MSG-4. known.go says that ages are passed on as they are, "so honest
// nodes do not keep [a claim] alive among themselves". An age travels in
// whole seconds, rounded down, and the receiver counts from the moment it
// reads the answer. Two honest nodes that ask each other for the same
// model more often than once a second each (every lookup asks every link,
// with what is looked for) hand a claim back and forth without it ever
// growing older: a wrong claim that one link made once, or a true one
// that stopped being true, then lives on these nodes for as long as they
// are busy, not for knownTTL.
func TestSecurityReview2_MSG_AClaimDoesNotGrowOldBetweenBusyNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 12, time.Hour)
	byID := rev2MsgByID(nodes)
	a := nodes[1]
	links := reviewMsgLinksOf(t, a, gid)
	b := byID[links[0]]
	var about *testNode
	for _, nd := range nodes[2:] {
		if nd != b && nd.ID.ID != links[1] {
			about = nd
			break
		}
	}
	// One link says once, wrongly, that a member serves some model.
	wrong := strings.Repeat("cd", 32)
	a.Node.learn(a.Groups.Get(gid), links[1], &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: about.ID.ID.String(), FreeSlots: 1, AgeSeconds: 0, Hops: 1,
		Models: []*pb.ModelInfo{{ModelId: wrong, Names: []string{"tiny"}, Serving: true}}}}})
	planted := time.Now()
	age := func(n *testNode) time.Duration {
		n.Node.known.mu.Lock()
		defer n.Node.known.mu.Unlock()
		e := n.Node.known.groups[gid][about.ID.ID]
		if e == nil {
			return -1
		}
		at := e.at
		for i, m := range e.models {
			if m.ModelId == wrong && e.seen != nil {
				at = e.seen[i]
			}
		}
		return time.Since(at)
	}
	// Both look for "tiny" all the time: each asks the other, as a lookup
	// does (QueryCapsFor, then learn), 0.4 s after the other did.
	exchange := func(asker, asked *testNode) {
		caps, _, err := asker.Host.QueryCapsFor(ctxT(t), gid, asked.ID.ID, []string{"tiny"})
		if err != nil {
			t.Fatalf("caps: %v", err)
		}
		asker.Node.learn(asker.Groups.Get(gid), asked.ID.ID, caps)
	}
	for time.Since(planted) < 12*time.Second {
		time.Sleep(400 * time.Millisecond)
		exchange(b, a)
		time.Sleep(400 * time.Millisecond)
		exchange(a, b)
	}
	real := time.Since(planted)
	ageA, ageB := age(a), age(b)
	t.Logf("the claim was made %v ago; the node that heard it holds it as %v old, the other as %v old",
		real.Round(100*time.Millisecond), ageA.Round(100*time.Millisecond), ageB.Round(100*time.Millisecond))
	if ageA < real-3*time.Second || ageB < real-3*time.Second {
		t.Errorf("a claim made once, %v ago, is %v and %v old on two honest nodes that ask each other: it does not grow old between them and will not expire after knownTTL",
			real.Round(100*time.Millisecond), ageA.Round(100*time.Millisecond), ageB.Round(100*time.Millisecond))
	}
}
