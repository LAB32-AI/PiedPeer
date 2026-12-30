package node

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// The exchange with a member on record as silent goes on after its lookup
// (askSilent). It must not outlive the node: Close ends it and waits for
// it before the database is closed, and none starts afterwards.
func TestCloseEndsTheExchangeWithASilentMember(t *testing.T) {
	a := newNode(t, "alice", 0)
	h := newNode(t, "bob", 0)
	m := newNode(t, "carol", 0)
	join(t, a, h)
	join(t, a, m)
	importModel(t, h, "qwen", 64<<10, true)
	waitFor(t, "alice to connect to both", func() bool { a.Host.ConnectMembers(); return len(a.Host.ConnectedMembers()) == 2 })
	g := a.Groups.Get(a.groupID())
	rev2MsgCaps(t, m, func(s network.Stream, _ *pb.CapsRequest) {
		time.Sleep(40 * time.Second)
		_ = s.Reset()
	})
	a.Node.setSilent(g, m.ID.ID)
	running := func() int { // goroutines of such exchanges, in this process
		buf := make([]byte, 8<<20)
		return strings.Count(string(buf[:runtime.Stack(buf, true)]), "(*Node).askSilent.func")
	}
	if n := running(); n != 0 {
		t.Fatalf("%d exchanges run before the lookup", n)
	}
	// A lookup by name with a limit of 30 s: it returns after
	// slowLinkAfter, and the exchange would go on for 29 s more.
	f := &find{names: []string{"qwen", ""}, serving: true, enough: 2}
	start := time.Now()
	a.Node.queryPeers(ctxT(t), 30*time.Second, nil, f)
	if took := time.Since(start); took > slowLinkAfter+time.Second || f.missed != 1 {
		t.Fatalf("the lookup took %v with %d missed", took.Round(time.Millisecond), f.missed)
	}
	before, all := running(), runtime.NumGoroutine()
	if before != 1 {
		t.Fatalf("%d exchanges run after the lookup, want 1", before)
	}
	start = time.Now()
	a.Node.Close()
	took := time.Since(start)
	after := running()
	t.Logf("Close took %v; exchanges running: %d before, %d after; goroutines of the process: %d before, %d after",
		took.Round(time.Millisecond), before, after, all, runtime.NumGoroutine())
	if after != 0 {
		t.Errorf("%d exchanges with the silent member still run after Close", after)
	}
	if took > 5*time.Second {
		t.Errorf("Close took %v: it waited for the silent member", took.Round(time.Millisecond))
	}
	a.Node.known.mu.Lock()
	left := len(a.Node.known.asking)
	a.Node.known.mu.Unlock()
	if left != 0 {
		t.Errorf("%d exchanges are still on record after Close", left)
	}
	// A lookup on the closed node starts none, and does not hang.
	a.Node.setSilent(g, m.ID.ID)
	if pc, live, ok := a.Node.askSilent(ctxT(t), g, m.ID.ID, func(context.Context) (*pb.CapsResponse, time.Duration, error) {
		t.Error("a member was asked by a closed node")
		return nil, 0, context.Canceled
	}); ok || live || pc.caps != nil {
		t.Error("a closed node had a member's word")
	}
	if n := running(); n != 0 {
		t.Errorf("%d exchanges were started on a closed node", n)
	}
}
