package node

import (
	"bufio"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// fix2MsgSlowCaps makes a test node answer "what do you offer" truthfully,
// after the time that delay holds (in nanoseconds).
func fix2MsgSlowCaps(t *testing.T, n *testNode, delay *atomic.Int64) {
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
				time.Sleep(time.Duration(delay.Load()))
				_, _ = protodelim.MarshalTo(s, (*services)(n.Node).Caps(req.GroupId, s.Conn().RemotePeer(), req.Known, req.Known && req.Again, req.Want))
			})
			return
		}
	}
	t.Fatal("no caps protocol")
}

const fix2MsgQwenChat = `{"model":"qwen","max_tokens":1,"messages":[]}`

// A member that is marked as slow is cut off after slowLinkAfter in a
// lookup. It must still count when a name is resolved: a member that
// offers the name as model A was slow once; another member then offers
// the same name as model B. Without what the first member said last, the
// name would go to B, and the request with it, although two members
// disagree about the name.
func TestMarkedSlowMemberStillCountsForAName(t *testing.T) {
	a := newNode(t, "alice", 0)
	h := newNode(t, "bob", 0)
	m := newNode(t, "carol", 0)
	join(t, a, h)
	join(t, a, m)
	modelA := importModel(t, h, "qwen", 64<<10, true)
	waitFor(t, "alice to connect to both", func() bool { a.Host.ConnectMembers(); return len(a.Host.ConnectedMembers()) == 2 })
	ask := func(name string) (*RouteResult, time.Duration, error) {
		time.Sleep(lookupAge + 100*time.Millisecond) // a new question each time
		start := time.Now()
		res, _, err := chat(t, a, name, []byte(fix2MsgQwenChat))
		return res, time.Since(start), err
	}
	// The member is slower than slowLinkAfter from now on, and within the
	// limit of a lookup: its answer is heard once, and it is marked.
	var delay atomic.Int64
	delay.Store(int64(slowLinkAfter + 300*time.Millisecond))
	fix2MsgSlowCaps(t, h, &delay)
	res, _, err := ask("qwen")
	if err != nil || res.ServedBy != h.ID.ID.String() {
		t.Fatalf("control: the only member with the name was not used: %v", err)
	}
	if !a.Node.slowLink(h.ID.ID) {
		t.Fatal("a member that took longer than slowLinkAfter is not marked")
	}
	// Another member now offers the same name for another file.
	p := filepath.Join(t.TempDir(), "other.gguf")
	if err := testutil.WriteGGUF(p, 64<<10, 7); err != nil {
		t.Fatal(err)
	}
	other, err := m.Import(ctxT(t), ImportRequest{Path: p, Alias: "qwen", Serve: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		res, took, err := ask("qwen")
		if routeCode(err) != "ambiguous_model" {
			by := ""
			if res != nil {
				by = res.ServedBy
			}
			t.Fatalf("request %d for a name that two members use for different models (%s, %s), one of them marked as slow: %v (served by %q), want ambiguous_model",
				i, modelA[:8], other.ID[:8], err, by)
		}
		if took > slowLinkAfter+time.Second {
			t.Errorf("request %d: the lookup took %v", i, took.Round(time.Millisecond))
		}
	}
	// By its ID the model is found at the marked member, without the
	// whole wait.
	res, took, err := ask(modelA)
	if err != nil || res.ServedBy != h.ID.ID.String() {
		t.Fatalf("by ModelID: %v", err)
	}
	if took > slowLinkAfter+time.Second {
		t.Errorf("by ModelID the request took %v", took.Round(time.Millisecond))
	}
}

// A member that is marked and answers in a steady 400 ms (behind a relay)
// is heard in every lookup while the mark runs.
func TestMarkedMemberWithASteady400msIsUsed(t *testing.T) {
	a := newNode(t, "alice", 0)
	h := newNode(t, "bob", 0)
	join(t, a, h)
	importModel(t, h, "qwen", 64<<10, true)
	var delay atomic.Int64
	delay.Store(int64(400 * time.Millisecond))
	fix2MsgSlowCaps(t, h, &delay)
	a.Node.setSlowLink(h.ID.ID, true, false) // it was slow once and gave no answer
	for i := 0; i < 3; i++ {
		time.Sleep(lookupAge + 100*time.Millisecond)
		res, _, err := chat(t, a, "qwen", []byte(fix2MsgQwenChat))
		if err != nil || res.ServedBy != h.ID.ID.String() {
			t.Fatalf("request %d: a marked member that answers in 400 ms was not used: %v", i, err)
		}
	}
	if a.Node.slowLink(h.ID.ID) {
		t.Error("answers within slowLinkAfter did not ease the mark")
	}
	if w := a.Node.linkWait(h.ID.ID, slowLinkAfter); w != slowLinkAfter {
		t.Errorf("the mark is gone before its time (wait %v): a member that is slow every second time would get the whole limit", w)
	}
}

// The table of members that did not answer a lookup in time (finding S14)
// holds members of this node's groups only, and one answer in time takes a
// member out of it.
func TestSlowLinkTable(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	bID, cID := b.ID.ID, c.ID.ID
	if a.Node.slowLink(bID) {
		t.Fatal("a member counts as slow before it was asked")
	}
	a.Node.setSlowLink(bID, false, false) // a failure that is not a time limit
	if a.Node.slowLink(bID) {
		t.Fatal("a failure other than the time limit marked a member")
	}
	a.Node.setSlowLink(bID, true, false)
	if !a.Node.slowLink(bID) {
		t.Fatal("a member that did not answer in time is not marked")
	}
	a.Node.setSlowLink(bID, false, true)
	if a.Node.slowLink(bID) {
		t.Fatal("an answer in time did not clear the mark")
	}
	// Somebody who is in no group of this node does not stay in the
	// table, and a mark that is over is dropped.
	a.Node.setSlowLink(cID, true, false)
	a.Node.setSlowLink(bID, true, false)
	a.Node.known.mu.Lock()
	_, stays := a.Node.known.slow[cID]
	a.Node.known.slow[bID] = time.Now().Add(-slowLinkFor - time.Second)
	a.Node.known.mu.Unlock()
	if stays {
		t.Error("the table keeps somebody who is not a member")
	}
	if a.Node.slowLink(bID) {
		t.Error("a mark older than slowLinkFor still counts")
	}
	a.Node.known.mu.Lock()
	left := len(a.Node.known.slow)
	a.Node.known.mu.Unlock()
	if left != 0 {
		t.Errorf("%d entries left in the table", left)
	}
}

// A member that is slow in every second lookup and quick in the others
// (second security review, R2-MSG-1) gets the whole time limit once, and
// then slowLinkAfter at most (slowDialAfter when it is dialled) until the
// mark is over.
func TestSlowLinkThatAnswersEverySecondTime(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	p := b.ID.ID
	if w := a.Node.linkWait(p, slowLinkAfter); w != 0 {
		t.Fatalf("a member that was never slow is waited for %v, not for the whole limit", w)
	}
	a.Node.setSlowLink(p, false, false) // an error that came quickly
	if w := a.Node.linkWait(p, slowLinkAfter); w != 0 {
		t.Fatalf("a quick error changed the wait to %v", w)
	}
	a.Node.setSlowLink(p, true, false)
	a.Node.known.mu.Lock()
	marked := a.Node.known.slow[p]
	a.Node.known.mu.Unlock()
	for i := 0; i < 4; i++ {
		if w := a.Node.linkWait(p, slowDialAfter); w != slowLinkAfter || !a.Node.slowLink(p) {
			t.Fatalf("round %d: a member marked as slow is waited for %v", i, w)
		}
		a.Node.setSlowLink(p, false, true) // in time this time
		if w := a.Node.linkWait(p, slowLinkAfter); w != slowLinkAfter {
			t.Fatalf("round %d: after an answer in time a marked member is waited for %v, want %v", i, w, slowLinkAfter)
		}
		if w := a.Node.linkWait(p, slowDialAfter); w != slowDialAfter || a.Node.slowLink(p) {
			t.Fatalf("round %d: after an answer in time a marked member that is dialled is waited for %v, want %v", i, w, slowDialAfter)
		}
		a.Node.setSlowLink(p, true, false) // and slow again
	}
	a.Node.known.mu.Lock()
	now := a.Node.known.slow[p]
	a.Node.known.slow[p] = time.Now().Add(-slowLinkFor - time.Second)
	a.Node.known.mu.Unlock()
	if !now.Equal(marked) {
		t.Error("a mark was made new while it ran: a slow member would never get the whole limit again")
	}
	if w := a.Node.linkWait(p, slowLinkAfter); w != 0 {
		t.Errorf("after slowLinkFor the member is waited for %v, not for the whole limit", w)
	}
	a.Node.known.mu.Lock()
	left := len(a.Node.known.slow) + len(a.Node.known.eased) + len(a.Node.known.said)
	a.Node.known.mu.Unlock()
	if left != 0 {
		t.Errorf("%d entries left in the table", left)
	}
}

// fix2MsgHeard is what a link passes on about a member that serves a model.
func fix2MsgHeard(p *testNode, model string) *pb.CapsResponse {
	return &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: p.ID.ID.String(), FreeSlots: 2, AgeSeconds: 30, Hops: 1,
		Models: []*pb.ModelInfo{{ModelId: model, Names: []string{"tiny"}, Serving: true}}}}}
}

// What a member answers is its claim. A member that is heard to serve a
// model, answers at once "I serve it, with a free slot" and then fails
// every request must not end the search: the member that does serve the
// model answers a little later and has to be among those the request can
// go to, every time. The bound: the lookup's own limit; here the request
// is answered within 5 s.
func TestHeardMemberThatFailsDoesNotEndTheSearch(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid := largeGroup(t, 12, time.Hour)
	a, far := rev2MsgFar(t, nodes, gid, 2)
	liar, honest := far[0], far[1]
	model := importModel(t, honest, "tiny", 64<<10, true)
	rev2MsgCaps(t, liar, func(s network.Stream, _ *pb.CapsRequest) {
		_, _ = protodelim.MarshalTo(s, &pb.CapsResponse{NodeVersion: "0.1", FreeSlots: 4,
			Models: []*pb.ModelInfo{{ModelId: model, Names: []string{"tiny"}, Serving: true}}})
	})
	var delay atomic.Int64
	delay.Store(int64(700 * time.Millisecond))
	fix2MsgSlowCaps(t, honest, &delay)
	g := a.Groups.Get(gid)
	links := reviewMsgLinksOf(t, a, gid)
	for i := 0; i < 3; i++ {
		// Both are dialled each time, as members heard to serve the model.
		waitLong(t, "no connection to the members that are not links", func() bool {
			return !slices.ContainsFunc(far, func(y *testNode) bool { return a.Host.Connected(y.ID.ID) })
		})
		time.Sleep(lookupAge + 100*time.Millisecond)
		a.Node.learn(g, links[0], fix2MsgHeard(honest, model))
		a.Node.learn(g, links[1], fix2MsgHeard(liar, model))
		start := time.Now()
		res, _, err := chat(t, a, model, []byte(reviewMsgTinyChat))
		took := time.Since(start)
		if err != nil {
			t.Fatalf("request %d: a member that claims to serve and fails kept the request from the member that serves: %v", i, err)
		}
		if res.ServedBy != honest.ID.ID.String() {
			t.Fatalf("request %d: served by %s", i, res.ServedBy)
		}
		if took > 5*time.Second {
			t.Errorf("request %d took %v", i, took.Round(time.Millisecond))
		}
		t.Logf("request %d: %v", i, took.Round(time.Millisecond))
	}
}

// A member that is heard to serve a model and says nothing when dialled
// is marked in the first lookup, also when a connected member serves the
// model and it is looked for by its ID; the lookups after that do not
// wait for it.
func TestSilentHeardMemberIsMarkedInALookupByID(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	// The test needs a link of the serving member that has a member which
	// is not its link. Who is whose link follows from the keys, which are
	// new in every run: among 12 members there is sometimes none. Then
	// another link of the serving member is taken, and if none will do,
	// another group with new keys is made.
	var nodes []*testNode
	var gid, model string
	var h, a, silent *testNode
	var g *group.Group
	for try := 0; try < 6 && silent == nil; try++ {
		nodes, gid, h, _, _, model = reviewMsgHearsayGroup(t)
		byID := rev2MsgByID(nodes)
		for _, p := range reviewMsgLinksOf(t, h, gid) {
			if byID[p] == nodes[0] {
				continue
			}
			a = byID[p]
			g = a.Groups.Get(gid)
			for _, y := range nodes[1:] {
				if y != a && y != h && !g.Linked(a.ID.ID, y.ID.ID, 4) {
					silent = y
					break
				}
			}
			if silent != nil {
				break
			}
		}
	}
	if silent == nil {
		t.Fatal("no member that is not a link of the asking one, in six groups")
	}
	waitLong(t, "no connection to the member that is not a link", func() bool {
		a.Host.ConnectMembers()
		silent.Host.ConnectMembers()
		return !a.Host.Connected(silent.ID.ID)
	})
	rev2MsgCaps(t, silent, func(s network.Stream, _ *pb.CapsRequest) {
		time.Sleep(40 * time.Second)
		_ = s.Reset()
	})
	var link peer.ID
	for _, p := range reviewMsgLinksOf(t, a, gid, h.ID.ID) {
		link = p
		break
	}
	ask := func() time.Duration {
		t.Helper()
		time.Sleep(lookupAge + 100*time.Millisecond)
		a.Node.learn(g, link, fix2MsgHeard(silent, model))
		start := time.Now()
		res, _, err := chat(t, a, model, []byte(reviewMsgTinyChat))
		if err != nil || res.ServedBy != h.ID.ID.String() {
			t.Fatalf("a request by ModelID that a connected member serves: %v", err)
		}
		return time.Since(start)
	}
	first := ask()
	if !a.Node.slowLink(silent.ID.ID) {
		t.Fatalf("a member heard to serve the model that said nothing for %v is not marked", first.Round(time.Millisecond))
	}
	for i := 0; i < 2; i++ {
		d := ask()
		// Twice slowLinkAfter: once as a member that is still connected
		// from the first dial, once as a member heard to serve the model.
		if d > 2*slowLinkAfter+500*time.Millisecond {
			t.Errorf("lookup %d after the first waited %v for a member that is marked (the first: %v)", i, d.Round(time.Millisecond), first.Round(time.Millisecond))
		}
		t.Logf("first %v, then %v", first.Round(time.Millisecond), d.Round(time.Millisecond))
	}
}
