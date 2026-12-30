package node

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

type testNode struct {
	*Node
	Group oneGroup // the node's only group, for tests that use one group
	mu    sync.Mutex
	fakes map[manifest.ID]*engine.Fake
}

func (t *testNode) fake(id string) *engine.Fake {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.fakes[manifest.ID(id)]
}

type nodeOpt func(*config.Config, *Options)

func newNode(t *testing.T, name string, delay time.Duration, opts ...nodeOpt) *testNode {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.NodeName = name
	cfg.P2P.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	cfg.P2P.MDNS = false
	cfg.Engine.Kind = "fake"
	cfg.Engine.Parallel = 2
	var o Options
	for _, f := range opts {
		f(&cfg, &o)
	}
	tn := &testNode{fakes: map[manifest.ID]*engine.Fake{}}
	o.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
		f := &engine.Fake{Model: string(id), Slots: cfg.Engine.Parallel, TokenDelay: delay}
		tn.mu.Lock()
		tn.fakes[id] = f
		tn.mu.Unlock()
		return f
	}
	level := slog.LevelWarn
	if os.Getenv("PIEDPEER_TEST_VERBOSE") != "" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})).With("node", name)
	n, err := New(cfg, log, o)
	if err != nil {
		t.Fatal(err)
	}
	tn.Node = n
	// Most tests count written messages; the lines about the group are
	// switched on by the tests that are about them.
	n.notes.noLines.Store(true)
	tn.Group = oneGroup{tn}
	t.Cleanup(n.Close)
	return tn
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// join makes b a member of a's group with a fresh single-use invite.
func join(t *testing.T, a, b *testNode) {
	t.Helper()
	if !a.Group.Exists() {
		if err := a.GroupCreate("friends"); err != nil {
			t.Fatal(err)
		}
	}
	tok, _, err := a.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.GroupJoin(ctxT(t), tok); err != nil {
		t.Fatalf("join: %v", err)
	}
}

func importModel(t *testing.T, n *testNode, alias string, size int, serve bool) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "model.gguf")
	if err := testutil.WriteGGUF(p, size, 42); err != nil {
		t.Fatal(err)
	}
	v, err := n.Import(ctxT(t), ImportRequest{Path: p, Alias: alias, Serve: serve})
	if err != nil {
		t.Fatal(err)
	}
	return v.ID
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func chat(t *testing.T, n *testNode, model string, body []byte) (*RouteResult, string, error) {
	t.Helper()
	res, err := n.Route(ctxT(t), RouteRequest{Model: model, Endpoint: engine.ChatCompletions, Body: body})
	if err != nil {
		return nil, "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return res, string(b), err
}

func TestInferenceBetweenGroupMembers(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)

	// Bob has no model. He asks by name; Alice's node serves it.
	res, out, err := chat(t, b, "tiny", []byte(`{"model":"tiny","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if res.ServedBy != a.ID.ID.String() || string(res.ModelID) != id {
		t.Fatalf("served by %q model %q", res.ServedBy, res.ModelID)
	}
	if !strings.Contains(out, "tok4") || !strings.Contains(out, "[DONE]") {
		t.Fatalf("unexpected stream: %s", out)
	}
	// Non-streaming works too, and by ModelID.
	_, out, err = chat(t, b, id, []byte(`{"model":"x","max_tokens":3,"messages":[]}`))
	if err != nil || !strings.Contains(out, `"content":"tok0 tok1 tok2 "`) {
		t.Fatalf("non-stream: %v %s", err, out)
	}
	// Pairwise accounting on both sides.
	served, _ := a.Store.UsageTotals()
	used, _ := b.Store.UsageTotals()
	if len(served) != 1 || served[0].ServedRequests != 2 || served[0].ServedTokens == 0 {
		t.Fatalf("alice's accounting: %+v", served)
	}
	if len(used) != 1 || used[0].UsedRequests != 2 || used[0].UsedTokens != 8 {
		t.Fatalf("bob's accounting: %+v", used)
	}
	// Alice herself is served locally.
	res, _, err = chat(t, a, "tiny", []byte(`{"model":"tiny","max_tokens":1,"messages":[]}`))
	if err != nil || res.ServedBy != "local" {
		t.Fatalf("local: %v %+v", err, res)
	}
	// Activity counters: who answered for whom, and how many tokens.
	at := a.Status().Totals
	if at[StatServedRequests] != 2 || at[StatServedOut] != 8 || at[StatServedIn] == 0 || at[StatLocalRequests] != 1 || at[StatUsedRequests] != 0 {
		t.Fatalf("alice's counters: %+v", at)
	}
	bs := b.Status()
	if bs.Totals[StatUsedRequests] != 2 || bs.Totals[StatUsedOut] != 8 || bs.Totals[StatServedRequests] != 0 || bs.Totals[StatLocalRequests] != 0 {
		t.Fatalf("bob's counters: %+v", bs.Totals)
	}
	today := time.Now().UTC().Format("2006-01-02")
	if len(bs.Daily) != 1 || bs.Daily[today][StatUsedRequests] != 2 {
		t.Fatalf("bob's daily counters: %+v", bs.Daily)
	}
}

func TestPolicyNeverWidens(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	body := []byte(`{"model":"tiny","max_tokens":1,"messages":[]}`)

	// local-only: Bob must get an error that explains why, not a remote answer.
	_, err := b.Route(ctxT(t), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: body, Policy: PolicyLocal})
	var re *RouteError
	if !errors.As(err, &re) || !strings.Contains(re.Message, "local-only") {
		t.Fatalf("want a local-only explanation, got %v", err)
	}
	// A request cannot ask for more than the node allows.
	_, err = b.Route(ctxT(t), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: body, Policy: PolicyPublic})
	if !errors.As(err, &re) || re.Status != 403 {
		t.Fatalf("want 403 for widening, got %v", err)
	}
}

func TestRemovedMemberIsBlocked(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	body := []byte(`{"model":"tiny","max_tokens":1,"messages":[]}`)
	if _, _, err := chat(t, b, "tiny", body); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := a.GroupRemove(b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	// Blocked on Alice's node immediately.
	if a.Group.IsMember(b.ID.ID) {
		t.Fatal("bob is still a member on alice's node")
	}
	// Bob's node learns it was removed, and his connection is closed.
	waitFor(t, "bob to learn he was removed", func() bool { return !b.Group.Exists() })
	waitFor(t, "alice to close bob's connection", func() bool {
		return len(a.Host.H.Network().ConnsToPeer(b.ID.ID)) == 0
	})
	t.Logf("removal took effect on both nodes in %s", time.Since(start).Round(time.Millisecond))
	if _, _, err := chat(t, b, "tiny", body); err == nil {
		t.Fatal("removed member still got an answer")
	}
	// Even a direct protocol call is refused: bob cannot reconnect.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, _, err := b.Host.QueryCaps(ctx, a.groupID(), a.ID.ID, false); err == nil {
		t.Fatal("removed member could still query capabilities")
	}
}

func TestInviteCannotBeReplayed(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	tok, invID, err := a.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.GroupJoin(ctxT(t), tok); err != nil {
		t.Fatal(err)
	}
	// With no open invite left, Alice's node refuses a stranger's connection outright.
	if err := c.GroupJoin(ctxT(t), tok); err == nil || !strings.Contains(err.Error(), "refused the connection") {
		t.Fatalf("second use of a single-use invite: %v", err)
	}
	if c.Group.Exists() || a.Group.IsMember(c.ID.ID) {
		t.Fatal("carol became a member with a spent invite")
	}
	// While another invite is open the join protocol answers, and still says no.
	tok2, id2, _ := a.GroupInvite(time.Hour, 5)
	if err := c.GroupJoin(ctxT(t), tok); err == nil || !strings.Contains(err.Error(), "used up") {
		t.Fatalf("spent invite while another is open: %v", err)
	}
	// Revoked invite.
	if err := a.Group.RevokeInvite(id2); err != nil {
		t.Fatal(err)
	}
	if err := c.GroupJoin(ctxT(t), tok2); err == nil {
		t.Fatal("revoked invite was accepted")
	}
	// Tampered invite.
	bad := tok2[:len(tok2)-4] + "AAAA"
	if err := c.GroupJoin(ctxT(t), bad); err == nil {
		t.Fatal("tampered invite was accepted")
	}
	_ = invID
}

func TestClientDisconnectFreesRemoteSlot(t *testing.T) {
	a := newNode(t, "alice", 20*time.Millisecond)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)

	// 4000 tokens at 20 ms each would run for 80 s.
	ctx, cancel := context.WithCancel(context.Background())
	res, err := b.Route(ctx, RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"tiny","stream":true,"max_tokens":4000,"messages":[]}`)})
	if err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(res.Body)
	for i := 0; i < 4; i++ {
		if _, err := r.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}
	if _, remote := a.Limits.Active(id); remote != 1 {
		t.Fatalf("remote active = %d, want 1", remote)
	}
	// The client goes away.
	start := time.Now()
	cancel()
	res.Body.Close()
	waitFor(t, "alice's engine to stop generating", func() bool { return a.fake(id).Active.Load() == 0 })
	waitFor(t, "alice's slot to be released", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
	t.Logf("remote generation stopped %s after the client disconnected", time.Since(start).Round(time.Millisecond))
	if a.fake(id).Cancelled.Load() != 1 {
		t.Fatalf("cancelled = %d, want 1", a.fake(id).Cancelled.Load())
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("cancel took too long")
	}
}

func TestPeersCannotTakeOwnersReservedSlot(t *testing.T) {
	// Alice: 2 slots, 1 reserved for herself. Bob and Carol both hold long requests.
	// Carol's request waits for Bob's slot before it is refused (ADR
	// 0011): one second here instead of twenty, the checks are the same.
	a := newNode(t, "alice", 20*time.Millisecond, func(c *config.Config, _ *Options) { c.Limits.QueueWaitSeconds = 1 })
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	join(t, a, c)
	long := []byte(`{"model":"tiny","stream":true,"max_tokens":4000,"messages":[]}`)

	res1, err := b.Route(ctxT(t), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: long})
	if err != nil {
		t.Fatal(err)
	}
	defer res1.Body.Close()
	// Carol is refused: the only slot open to peers is taken.
	_, err = c.Route(ctxT(t), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: long})
	var re *RouteError
	if !errors.As(err, &re) || re.Status != 503 || !strings.Contains(re.Message, "busy") {
		t.Fatalf("carol: want 503 busy, got %v", err)
	}
	// Bob ignores his limits and opens more streams directly: still refused.
	for i := 0; i < 5; i++ {
		if _, err := b.Route(ctxT(t), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: long}); err == nil {
			t.Fatal("a peer got a second slot")
		}
	}
	if _, remote := a.Limits.Active(id); remote != 1 {
		t.Fatalf("remote active = %d, want 1", remote)
	}
	// The owner still gets her slot at once.
	res, out, err := chat(t, a, "tiny", []byte(`{"model":"tiny","max_tokens":2,"messages":[]}`))
	if err != nil || res.ServedBy != "local" || !strings.Contains(out, "tok1") {
		t.Fatalf("owner request: %v %s", err, out)
	}
}

func TestPauseAndFailoverBeforeFirstToken(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	join(t, a, c)
	// Carol pulls the model from Alice and serves it too.
	if err := c.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	if err := c.SetServe(ctxT(t), "tiny", true); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob to connect to carol", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
	body := []byte(`{"model":"tiny","max_tokens":1,"messages":[]}`)

	a.Limits.SetPaused(true) // the instant pause switch
	res, _, err := chat(t, b, "tiny", body)
	if err != nil || res.ServedBy != c.ID.ID.String() {
		t.Fatalf("with alice paused, want carol; got %v %+v", err, res)
	}
	c.Limits.SetPaused(true)
	_, _, err = chat(t, b, "tiny", body)
	var re *RouteError
	if !errors.As(err, &re) || !strings.Contains(re.Message, "paused") {
		t.Fatalf("want an error that says sharing is paused, got %v", err)
	}
	// Alice's engine dies while she is un-paused: Bob is moved to Carol
	// before any token was sent.
	a.Limits.SetPaused(false)
	c.Limits.SetPaused(false)
	for id := range a.fakes {
		_ = a.fakes[id].Stop()
	}
	for i := 0; i < 3; i++ {
		res, _, err = chat(t, b, "tiny", body)
		if err != nil || res.ServedBy != c.ID.ID.String() {
			t.Fatalf("failover: %v %+v", err, res)
		}
	}
}

func TestPullFromPeersVerifiesAndServes(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	const size = 9<<20 + 12345 // three pieces, the last one short
	id := importModel(t, a, "tiny", size, false)
	join(t, a, b)

	var last PullProgress
	if err := b.Pull(ctxT(t), "tiny", func(p PullProgress) { last = p }); err != nil {
		t.Fatal(err)
	}
	if !last.Done || last.DoneBytes != size {
		t.Fatalf("progress: %+v", last)
	}
	// Both sides count the model data that moved.
	if got := b.Status().Totals[StatRecvBytes]; got != size {
		t.Fatalf("bob counted %d received bytes, want %d", got, size)
	}
	if got := a.Status().Totals[StatSentBytes]; got != size {
		t.Fatalf("alice counted %d sent bytes, want %d", got, size)
	}
	m, rec, err := b.loadManifest(manifest.ID(id))
	if err != nil || !rec.Complete {
		t.Fatalf("manifest on bob: %v %+v", err, rec)
	}
	raw, err := os.ReadFile(b.Weights.FilePath(manifest.ID(id), m.Files[0].Path))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != m.Files[0].SHA256 {
		t.Fatal("downloaded file does not match the manifest")
	}
	// Alice's signature travelled with the manifest and verifies on Bob's node.
	v, _ := b.modelView(manifest.ID(id))
	if len(v.SignedBy) != 1 || v.SignedBy[0] != a.ID.ID.String() {
		t.Fatalf("signatures on bob: %+v", v.SignedBy)
	}
	// Bob can now load and serve it himself.
	if err := b.SetServe(ctxT(t), "tiny", true); err != nil {
		t.Fatal(err)
	}
	res, _, err := chat(t, b, "tiny", []byte(`{"model":"tiny","max_tokens":1,"messages":[]}`))
	if err != nil || res.ServedBy != "local" {
		t.Fatalf("bob serving his copy: %v %+v", err, res)
	}
}

func TestAmbiguousNameIsAnError(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	join(t, a, c)
	// Alice and Carol use the same name for two different files.
	importModel(t, a, "qwen", 64<<10, true)
	p := filepath.Join(t.TempDir(), "other.gguf")
	if err := testutil.WriteGGUF(p, 64<<10, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Import(ctxT(t), ImportRequest{Path: p, Alias: "qwen", Serve: true}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob to connect to carol", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
	_, _, err := chat(t, b, "qwen", []byte(`{"model":"qwen","max_tokens":1,"messages":[]}`))
	var re *RouteError
	if !errors.As(err, &re) || re.Code != "ambiguous_model" {
		t.Fatalf("want ambiguous_model, got %v", err)
	}
}

// Measures weight transfer between two nodes over loopback TCP. Off by
// default because it writes two large files:
//
//	PIEDPEER_TEST_BIG_MB=1024 go test ./internal/node/ -run TestBigTransfer -v
func TestBigTransfer(t *testing.T) {
	mb, _ := strconv.Atoi(os.Getenv("PIEDPEER_TEST_BIG_MB"))
	if mb == 0 {
		t.Skip("PIEDPEER_TEST_BIG_MB not set; skipping the large transfer measurement")
	}
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	start := time.Now()
	id := importModel(t, a, "big", mb<<20, false)
	t.Logf("import (hash %d MB once): %s", mb, time.Since(start).Round(time.Millisecond))
	join(t, a, b)

	// First attempt is cancelled part-way, as if the node was killed.
	ctx, cancel := context.WithCancel(context.Background())
	var once sync.Once
	err := b.Pull(ctx, "big", func(p PullProgress) {
		if p.DoneBytes > p.TotalBytes/3 {
			once.Do(cancel)
		}
	})
	if err == nil {
		t.Fatal("expected the cancelled pull to fail")
	}
	m, _, _ := b.loadManifest(manifest.ID(id))
	st, err := os.Stat(b.Weights.FilePath(manifest.ID(id), m.Files[0].Path) + ".part")
	if err != nil {
		t.Fatal("no partial file to resume from")
	}
	_ = st
	// Second attempt resumes.
	start = time.Now()
	var first PullProgress
	var got bool
	if err := b.Pull(ctxT(t), "big", func(p PullProgress) {
		if !got {
			first, got = p, true
		}
	}); err != nil {
		t.Fatal(err)
	}
	el := time.Since(start)
	fetched := int64(mb<<20) - first.DoneBytes
	t.Logf("resume kept %d MB already on disk; fetched the remaining %d MB in %s (%.0f MB/s including re-verification of the whole file)",
		first.DoneBytes>>20, fetched>>20, el.Round(time.Millisecond), float64(fetched>>20)/el.Seconds())
}

// An address listed under p2p.announce (a forwarded router port, for example)
// is advertised and so ends up in invites.
func TestAnnouncedAddressIsAdvertised(t *testing.T) {
	const pub = "/ip4/203.0.113.7/tcp/4801"
	a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.P2P.Announce = []string{pub} })
	found := false
	for _, addr := range a.Host.Addrs() {
		if strings.HasPrefix(addr, pub+"/p2p/") {
			found = true
		}
	}
	if !found {
		t.Fatalf("announced address missing from %v", a.Host.Addrs())
	}
}

// While an invite is open the owner's node lets unknown peers connect, so
// that they can join. A peer that connects and does not join must not keep
// its connection, and must not stand in the way of one that does join.
func TestStrangersThatDoNotJoinAreDisconnected(t *testing.T) {
	// Long enough for all of them to connect within it, also under the
	// race detector.
	const strangerWait = 4 * time.Second
	a := newNode(t, "alice", 0, func(_ *config.Config, o *Options) { o.StrangerClose = strangerWait })
	b := newNode(t, "bob", 0)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.GroupInvite(time.Hour, 5)
	if err != nil {
		t.Fatal(err)
	}
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}
	const count = 12
	come := func() []host.Host {
		t.Helper()
		hs := make([]host.Host, count)
		for i := range hs {
			h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { h.Close() })
			if err := h.Connect(ctxT(t), owner); err != nil {
				t.Fatalf("stranger %d could not connect while an invite is open: %v", i, err)
			}
			hs[i] = h
		}
		return hs
	}
	connected := func(hs []host.Host) (n int) {
		for _, h := range hs {
			if a.Host.H.Network().Connectedness(h.ID()) == network.Connected {
				n++
			}
		}
		return n
	}

	// The group does not change in this part: only the node's regular
	// round can close anything.
	strangers := come()
	// One of them opens the join protocol and sends nothing.
	silent, err := strangers[0].NewStream(ctxT(t), a.ID.ID, protocol.ID("/"+a.Cfg.ProtocolPrefix+"/join/"+p2p.ProtocolVersion))
	if err != nil {
		t.Fatalf("open the join protocol: %v", err)
	}
	defer silent.Reset()
	if _, err := silent.Write(nil); err != nil { // the protocol is agreed on with the first write
		t.Fatal(err)
	}
	// A round right away leaves them: they have had no time to join yet.
	a.Host.ConnectMembers()
	if n := connected(strangers); n != count {
		t.Fatalf("%d of %d strangers are connected right after they came; they were cut before they could join", n, count)
	}
	time.Sleep(strangerWait + 200*time.Millisecond)
	a.Host.ConnectMembers()
	// The one with a join request open is left to that request's own
	// deadline; every other one is gone.
	if n := connected(strangers); n > 1 {
		t.Fatalf("%d strangers that did not join are still connected after their time", n)
	}
	// Its join stream ends without a request: it goes at once.
	_ = silent.Close()
	waitFor(t, "the stranger that opened a join and sent nothing is disconnected", func() bool { return connected(strangers) == 0 })

	// A real join works beside strangers, and is not disconnected with them.
	more := come()
	if err := b.GroupJoin(ctxT(t), tok); err != nil {
		t.Fatalf("join while strangers are connected: %v", err)
	}
	time.Sleep(strangerWait + 200*time.Millisecond)
	a.Host.ConnectMembers()
	if n := connected(more); n != 0 {
		t.Fatalf("%d strangers are still connected after their time", n)
	}
	if !a.Host.Connected(b.ID.ID) || !a.Group.IsMember(b.ID.ID) {
		t.Fatal("the member that joined was disconnected with the strangers")
	}
	for _, h := range append(strangers, more...) {
		if a.Group.IsMember(h.ID()) {
			t.Fatal("a stranger became a member")
		}
	}
}

// When the one slot a member shares is in use, a second request is kept
// until the slot is free instead of failing; with the queue switched off
// it fails at once, as before.
func TestRequestWaitsForASlot(t *testing.T) {
	for _, queue := range []int{8, 0} {
		a := newNode(t, "alice", 20*time.Millisecond, func(c *config.Config, _ *Options) { c.Limits.QueueLength = queue })
		b := newNode(t, "bob", 0)
		c := newNode(t, "carol", 0)
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, b)
		join(t, a, c)
		// Bob takes alice's shared slot for about a second.
		first := make(chan error, 1)
		go func() {
			_, _, err := chat(t, b, "tiny", []byte(`{"model":"tiny","stream":true,"max_tokens":50,"messages":[]}`))
			first <- err
		}()
		waitFor(t, "bob's request to run on alice", func() bool { _, remote := a.Limits.Active(id); return remote == 1 })
		start := time.Now()
		_, out, err := chat(t, c, "tiny", []byte(`{"model":"tiny","stream":true,"max_tokens":3,"messages":[]}`))
		if queue == 0 {
			if err == nil {
				t.Fatal("queue off: carol was served while the slot was in use")
			}
			if time.Since(start) > 3*time.Second {
				t.Fatalf("queue off: the refusal took %s", time.Since(start))
			}
		} else {
			if err != nil {
				t.Fatalf("carol's request failed while a slot was about to be free: %v", err)
			}
			if out == "" || time.Since(start) < 300*time.Millisecond {
				t.Fatalf("carol was answered after %s with %d bytes: did it wait for bob?", time.Since(start), len(out))
			}
		}
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if a.Limits.Waiting() != 0 {
			t.Fatalf("%d requests still wait", a.Limits.Waiting())
		}
	}
}

// The next turns of a conversation go to the member that answered its
// first turn, while that member has a free slot, and elsewhere when it
// has none.
func TestConversationStaysWithItsMember(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	servers := []*testNode{a}
	importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	for _, name := range []string{"carol", "dave"} {
		s := newNode(t, name, 0)
		join(t, a, s)
		if err := s.Pull(ctxT(t), "tiny", nil); err != nil {
			t.Fatal(err)
		}
		if err := s.SetServe(ctxT(t), "tiny", true); err != nil {
			t.Fatal(err)
		}
		servers = append(servers, s)
	}
	waitFor(t, "bob to connect to all", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 3 })
	turn := func(talk, turns int) string {
		msgs := fmt.Sprintf(`{"role":"system","content":"s"},{"role":"user","content":"conversation %d"}`, talk)
		for i := 0; i < turns; i++ {
			msgs += fmt.Sprintf(`,{"role":"assistant","content":"a%d"},{"role":"user","content":"q%d"}`, i, i)
		}
		res, _, err := chat(t, b, "tiny", []byte(`{"model":"tiny","max_tokens":1,"messages":[`+msgs+`]}`))
		if err != nil {
			t.Fatal(err)
		}
		return res.ServedBy
	}
	// Conversations start at different members; take two that did.
	first := map[string]int{}
	for talk := 0; talk < 200 && len(first) < 2; talk++ {
		if by := turn(talk, 0); first[by] == 0 {
			first[by] = talk + 1
		}
	}
	if len(first) < 2 {
		t.Fatalf("200 conversations all started at one member: %v", first)
	}
	for by, talk := range first {
		for i := 1; i <= 4; i++ {
			// Within a second this node goes by the free slots it was
			// told a moment ago, less what it sent there itself: the
			// member counts as full. A person's next turn comes later.
			time.Sleep(lookupAge + 50*time.Millisecond)
			if got := turn(talk-1, i); got != by {
				t.Fatalf("turn %d of a conversation went to %s, its first turn to %s", i, hostLabel(got), hostLabel(by))
			}
		}
	}
	// Its member is paused: the conversation goes on elsewhere.
	for by, talk := range first {
		for _, s := range servers {
			if s.ID.ID.String() == by {
				s.Limits.SetPaused(true)
				time.Sleep(lookupAge + 50*time.Millisecond)
				if got := turn(talk-1, 7); got == by {
					t.Fatal("a paused member answered")
				}
				s.Limits.SetPaused(false)
			}
		}
	}
}
