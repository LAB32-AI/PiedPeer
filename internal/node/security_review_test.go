package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/limits"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/util"
	ma "github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- from security_review_route_test.go ----------

// reviewRouteEngine is an engine whose answers the test chooses: a serving
// member that runs changed software.
type reviewRouteEngine struct {
	do func(ctx context.Context, ep engine.Endpoint, body []byte) (*engine.Response, error)
}

func (e *reviewRouteEngine) Start(context.Context) error  { return nil }
func (e *reviewRouteEngine) Stop() error                  { return nil }
func (e *reviewRouteEngine) Health(context.Context) error { return nil }
func (e *reviewRouteEngine) Capabilities() engine.Caps {
	return engine.Caps{Name: "fake", Version: "1", Slots: 2, Context: 4096}
}
func (e *reviewRouteEngine) Do(ctx context.Context, ep engine.Endpoint, body []byte) (*engine.Response, error) {
	return e.do(ctx, ep, body)
}

// reviewRouteRealEngine makes n load the real model with llama-server,
// started the way the node starts it, whatever file is imported.
func reviewRouteRealEngine(t *testing.T, n *testNode) {
	t.Helper()
	gguf := os.Getenv("PIEDPEER_TEST_GGUF")
	if gguf == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; this proof needs a real llama-server and model")
	}
	n.Node.NewEngine = func(id manifest.ID, _ *manifest.Manifest, _ string) engine.Engine {
		return &engine.Llama{ModelPath: gguf, Alias: string(id), Parallel: 2, Sandbox: true, Log: n.Log}
	}
}

func reviewRouteDo(t *testing.T, n *testNode, ep engine.Endpoint, model, body string) (*RouteResult, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	res, err := n.Route(ctx, RouteRequest{Model: model, Endpoint: ep, Body: []byte(body)})
	if err != nil {
		t.Fatalf("%s: %v", n.Cfg.NodeName, err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("%s: reading the answer: %v", n.Cfg.NodeName, err)
	}
	return res, b
}

// ---------- ROUTE-1 ----------

// "logprobs" passes clampRequest with any value. llama-server reads a
// number there as "this many candidates for every token": 100000 gives
// the whole vocabulary for each token of the answer.
func TestSecurityReview_Route_LogprobsNumber(t *testing.T) {
	id := strings.Repeat("ab", 32)
	for _, c := range []struct {
		ep   engine.Endpoint
		body string
	}{
		{engine.ChatCompletions, `{"logprobs":100000,"max_tokens":8,"messages":[{"role":"user","content":"hi"}]}`},
		{engine.Completions, `{"logprobs":100000,"max_tokens":8,"prompt":"hi"}`},
	} {
		out, _, err := clampRequest([]byte(c.body), id, 4096, c.ep)
		if err != nil {
			continue // refused: fine
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(out, &m); err != nil {
			t.Fatal(err)
		}
		var n float64
		if json.Unmarshal(m["logprobs"], &n) == nil && n > maxPeerTopLogprobs {
			t.Errorf("%s: the engine is sent \"logprobs\":%s; top_logprobs is held to %d, this is not", c.ep, m["logprobs"], maxPeerTopLogprobs)
		}
	}
}

// The same with a real engine between two nodes: what two tokens of answer
// cost the serving member.
func TestSecurityReview_Route_LogprobsNumberRealEngine(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	reviewRouteRealEngine(t, a)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	_, plain := reviewRouteDo(t, b, engine.Completions, id, `{"model":"x","prompt":"Hello","max_tokens":2}`)
	start := time.Now()
	// Since the fix of S1 the serving member refuses this request, and
	// reviewRouteDo would end the test on that refusal; a refusal is the
	// sound outcome here, as in TestSecurityReview_Route_LogprobsNumber.
	res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.Completions,
		Body: []byte(`{"model":"x","prompt":"Hello","max_tokens":2,"logprobs":100000}`)})
	if err != nil {
		t.Logf("refused: %v", err)
		return
	}
	res.Body.Close()
	_, big := reviewRouteDo(t, b, engine.Completions, id, `{"model":"x","prompt":"Hello","max_tokens":2,"logprobs":100000}`)
	took := time.Since(start)
	used, _ := a.Store.ServedTokensToday(a.groupID(), b.ID.ID.String())
	t.Logf("2 tokens: %d bytes without logprobs; %d bytes in %s with \"logprobs\":100000; bob is charged %d tokens for both requests",
		len(plain), len(big), took.Round(time.Millisecond), used)
	if len(big) > 1<<20 {
		t.Fatalf("an answer of 2 tokens is %d bytes: %d bytes for every token the member may ask for (limits.max_output_tokens is %d by default)",
			len(big), len(big)/2, config.Default().Limits.MaxOutputTokens)
	}
}

// ---------- ROUTE-2 ----------

// The engine keeps what it computed for a prompt and uses it again for the
// next prompt that begins the same, whoever sends it. Its answer says how
// many tokens it could use again ("cached_tokens", "cache_n"), and the
// answer goes to the requester as it is. So a member of one group learns
// how far its guess agrees with the prompt a member of another group sent
// a moment ago.
func TestSecurityReview_Route_PromptCacheTellsAnotherGroupsPrompt(t *testing.T) {
	a := newNode(t, "alice", 0)
	victim := newNode(t, "victim", 0)
	spy := newNode(t, "spy", 0)
	reviewRouteRealEngine(t, a)
	id := importModel(t, a, "tiny", 64<<10, true)
	g1 := newGroup(t, a, "one", true)
	g2 := newGroup(t, a, "two", true)
	joinGroup(t, a, g1, victim, false)
	joinGroup(t, a, g2, spy, false)

	secret := strings.Repeat("The project is called BLUE HERON and it starts on March 9. ", 6)
	ask := func(n *testNode, system, user string) int {
		body, _ := json.Marshal(map[string]any{"model": "x", "max_tokens": 1, "messages": []map[string]string{
			{"role": "system", "content": system}, {"role": "user", "content": user}}})
		res, out := reviewRouteDo(t, n, engine.ChatCompletions, id, string(body))
		if res.ServedBy != a.ID.ID.String() || res.Status != 200 {
			t.Fatalf("%s: served by %s with status %d: %.200s", n.Cfg.NodeName, res.ServedBy, res.Status, out)
		}
		if gguf := os.Getenv("PIEDPEER_TEST_GGUF"); strings.Contains(string(out), gguf) || strings.Contains(string(out), a.Cfg.DataDir) {
			t.Errorf("the answer names a path of the serving member")
		}
		var r struct {
			Usage struct {
				Details struct {
					Cached int `json:"cached_tokens"`
				} `json:"prompt_tokens_details"`
			} `json:"usage"`
			Timings struct {
				CacheN int `json:"cache_n"`
			} `json:"timings"`
		}
		if err := json.Unmarshal(out, &r); err != nil {
			t.Fatalf("answer is not JSON: %v", err)
		}
		return max(r.Usage.Details.Cached, r.Timings.CacheN)
	}
	// The victim's prompt, then the spy with a prompt that has nothing in
	// common with it: what the chat template alone gives.
	ask(victim, secret, "hello")
	base := ask(spy, "A text about cooking pasta with tomato sauce and basil.", "yo")
	// The victim again, then the spy with a guess that begins like the
	// victim's prompt and goes on differently.
	ask(victim, secret, "hello")
	guess := ask(spy, secret[:200]+" and now something else entirely", "yo")
	t.Logf("tokens the engine used again for the spy: %d for an unrelated prompt, %d for a guess that shares its beginning with the victim's prompt", base, guess)
	if guess > base+2 {
		t.Fatalf("the answer to a member of group %q says that %d tokens of its prompt were already computed (unrelated prompt: %d): "+
			"it learns how far its guess agrees with the prompt of a member of group %q", g2.Name(), guess, base, g1.Name())
	}
}

// ---------- ROUTE-3 ----------

// A member that takes a request and then says nothing keeps the requester
// waiting for p2p.firstByteWait (10 minutes) before the next member is
// tried. It only has to look like the best member, which is its own claim.
func TestSecurityReview_Route_SilentMemberStallsARequest(t *testing.T) {
	a := newNode(t, "alice", 0)
	silent := newNode(t, "silent", 0)
	b := newNode(t, "bob", 0)
	// Since the fix of S8 (ADR 0012) a node whose engine is at work says
	// so every 20 seconds, and a requester waits 45 seconds for that. The
	// silent member of this test is a whole node with an engine that
	// never answers, so two things are set for it to be the member the
	// test means: it does not repeat "accepted" (changed software that
	// says nothing), and bob waits 2 seconds instead of 45 for the next
	// sign, because this test gives the request 20 seconds.
	silent.inferWaits = inferWaits{every: time.Hour}
	b.inferWaits = inferWaits{accept: 5 * time.Second, alive: 2 * time.Second}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, silent)
	join(t, a, b)
	if err := silent.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	var taken atomic.Int64
	silent.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
		return &reviewRouteEngine{do: func(ctx context.Context, _ engine.Endpoint, _ []byte) (*engine.Response, error) {
			taken.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
	}
	if err := silent.SetServe(ctxT(t), "tiny", true); err != nil {
		t.Fatal(err)
	}
	// What a member says about its speed is its own claim; this one says
	// it is fast, so it is asked first.
	silent.noteSpeed(manifest.ID(id), 200)
	waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	res, err := b.Route(ctx, RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)})
	if err != nil {
		t.Fatalf("after %s bob has no answer (%v), though alice is free: the silent member was given the request %d time(s) and is waited for",
			time.Since(start).Round(time.Second), err, taken.Load())
	}
	res.Body.Close()
	if res.ServedBy != a.ID.ID.String() {
		t.Fatalf("served by %s", hostLabel(res.ServedBy))
	}
}

// ---------- ROUTE-4 ----------

// The HTTP status of an answer is the serving member's word. Only 500 and
// above is looked at; the rest is handed to the local API as it is, which
// passes it to http.ResponseWriter.WriteHeader. net/http panics for a
// status below 100.
func TestSecurityReview_Route_StatusFromServingMember(t *testing.T) {
	for _, status := range []int{0, 42, 101, 304} {
		a := newNode(t, "alice", 0)
		b := newNode(t, "bob", 0)
		a.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
			return &reviewRouteEngine{do: func(context.Context, engine.Endpoint, []byte) (*engine.Response, error) {
				return &engine.Response{Status: status, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(`{"x":1}`))}, nil
			}}
		}
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, b)
		res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
			Body: []byte(`{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)})
		if err != nil {
			continue // refused: fine
		}
		res.Body.Close()
		if res.Status < 200 || res.Status > 599 {
			t.Errorf("a serving member answered with HTTP status %d and the request ended as a success with that status", res.Status)
		}
	}
}

// ---------- ROUTE-5 ----------

// What a member is told about this node's load covers every group: the
// number of waiting requests is the node's, not the asking group's.
func TestSecurityReview_Route_QueueLengthOfOtherGroups(t *testing.T) {
	a := newNode(t, "alice", 20*time.Millisecond)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	d := newNode(t, "dave", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	g1 := newGroup(t, a, "one", true)
	g2 := newGroup(t, a, "two", true)
	joinGroup(t, a, g1, b, false)
	joinGroup(t, a, g2, c, false)
	joinGroup(t, a, g2, d, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Group two: carol holds the one slot for peers, dave waits for it.
	for _, n := range []*testNode{c, d} {
		st, err := n.Host.Infer(ctx, a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: g2.ID(),
			Body: []byte(`{"max_tokens":200,"stream":true,"messages":[]}`), WaitMs: 20000})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Cancel()
		if n == c {
			waitFor(t, "carol's request to run", func() bool { _, remote := a.Limits.Active(id); return remote == 1 })
		}
	}
	waitFor(t, "dave's request to wait", func() bool { return a.Limits.Waiting() == 1 })
	caps, _, err := b.Host.QueryCapsFor(ctx, g1.ID(), a.ID.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if caps.QueueLen != 0 {
		t.Fatalf("a member of group %q, in which nothing runs or waits, is told queue_len=%d: the waiting requests of group %q", g1.Name(), caps.QueueLen, g2.Name())
	}
}

// ---------- checked and found sound ----------

// A request that waits for a slot is not served when, while it waits, its
// member is removed, the group is closed, the model is no longer shared
// with the group, or sharing is paused. (41bd15d fixed "a waiting request
// kept old limits"; these are the variants.)
func TestSecurityReview_Route_WaitingRequestIsCheckedAgain(t *testing.T) {
	for _, change := range []string{"remove", "close", "unshare", "pause-group", "pause-node", "unload"} {
		t.Run(change, func(t *testing.T) {
			a := newNode(t, "alice", 20*time.Millisecond, func(c *config.Config, _ *Options) { c.Limits.QueueWaitSeconds = 4 })
			b := newNode(t, "bob", 0)
			c := newNode(t, "carol", 0)
			id := importModel(t, a, "tiny", 64<<10, true)
			g := newGroup(t, a, "one", false)
			if err := a.SetGroupModel(g.ID(), id, true, false); err != nil {
				t.Fatal(err)
			}
			joinGroup(t, a, g, b, false)
			joinGroup(t, a, g, c, false)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			// Bob holds the one slot for peers for about two seconds.
			hold, err := b.Host.Infer(ctx, a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: g.ID(),
				Body: []byte(`{"max_tokens":100,"stream":true,"messages":[]}`)})
			if err != nil {
				t.Fatal(err)
			}
			defer hold.Cancel()
			go func() {
				for {
					if _, err := hold.Recv(); err != nil {
						return
					}
				}
			}()
			waitFor(t, "bob's request to run", func() bool { _, remote := a.Limits.Active(id); return remote == 1 })
			st, err := c.Host.Infer(ctx, a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: g.ID(),
				Body: []byte(`{"max_tokens":3,"stream":true,"messages":[]}`), WaitMs: 20000})
			if err != nil {
				t.Fatal(err)
			}
			defer st.Cancel()
			waitFor(t, "carol's request to wait", func() bool { return a.Limits.Waiting() == 1 })
			fake := a.fake(id)
			switch change {
			case "remove":
				err = a.Node.GroupRemove(g.ID(), c.ID.ID.String())
			case "close":
				err = a.Node.GroupLeave(g.ID(), true)
			case "unshare":
				err = a.SetGroupModel(g.ID(), id, false, false)
			case "pause-group":
				_, err = a.PatchGroupSettings(g.ID(), map[string]json.RawMessage{"paused": json.RawMessage(`true`)})
			case "pause-node":
				a.SetPaused(true)
			case "unload":
				err = a.SetServe(ctx, id, false)
			}
			if err != nil {
				t.Fatal(err)
			}
			f, err := st.Recv()
			if err == nil && f.GetError() == nil {
				t.Fatalf("carol's waiting request was answered after %q: %v", change, f)
			}
			if err == nil {
				t.Logf("%s: carol is told %s", change, describe(f.GetError()))
			} else {
				t.Logf("%s: carol's stream ended: %v", change, err)
			}
			hold.Cancel()
			waitFor(t, "every slot and queue place to be free", func() bool {
				_, remote := a.Limits.Active(id)
				return remote == 0 && a.Limits.Waiting() == 0 && a.Limits.GroupActive(g.ID()) == 0
			})
			// Bob's request may have run to its end; carol's must not have run.
			if n := fake.Completed.Load(); n > 1 {
				t.Fatalf("%d requests ran to the end on alice's engine; carol's must not have run", n)
			}
		})
	}
}

// Many peers take, wait for, give up and give back slots at the same time,
// while the owner uses the engine and switches sharing off and on. Run
// with -race. No more requests of peers run than the owner allows, and at
// the end nothing is held and nobody waits.
func TestSecurityReview_Route_LimiterUnderConcurrency(t *testing.T) {
	const slots, reserved = 4, 1
	l := limits.New(limits.Config{OwnerReservedSlots: reserved, PerPeerConcurrent: 2, QueueLen: 6, QueueWait: 20 * time.Millisecond}, false)
	var tokens sync.Map
	l.TokensToday = func(g, p string) int64 {
		v, _ := tokens.LoadOrStore(g+p, new(atomic.Int64))
		return v.(*atomic.Int64).Add(7)
	}
	var mu sync.Mutex
	paused := map[string]bool{}
	current := func(g string) func() limits.Group {
		return func() limits.Group {
			gl := l.Defaults(g)
			gl.MaxConcurrent = 2
			gl.PerPeerTokensPerDay = 1 << 40
			mu.Lock()
			gl.Paused = paused[g]
			mu.Unlock()
			return gl
		}
	}
	var running atomic.Int64
	var perGroup [2]atomic.Int64
	var over atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 24; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := mrand.New(mrand.NewPCG(uint64(w), 7))
			for i := 0; i < 400; i++ {
				gi := r.IntN(2)
				g, p := fmt.Sprintf("g%d", gi), fmt.Sprintf("p%d", r.IntN(5))
				ctx, cancel := context.WithCancel(context.Background())
				if r.IntN(3) == 0 {
					go func(d time.Duration) { time.Sleep(d); cancel() }(time.Duration(r.IntN(3000)) * time.Microsecond)
				}
				rel, err := l.AcquireGroupWait(ctx, current(g), p, "m", slots, time.Duration(r.IntN(4))*time.Millisecond)
				if err == nil {
					if running.Add(1) > slots-reserved || perGroup[gi].Add(1) > 2 {
						over.Add(1)
					}
					time.Sleep(time.Duration(r.IntN(300)) * time.Microsecond)
					perGroup[gi].Add(-1)
					running.Add(-1)
					rel()
					if r.IntN(4) == 0 {
						rel() // giving back twice must count once
					}
				} else {
					var d *limits.Denied
					if !errors.As(err, &d) && !errors.Is(err, context.Canceled) {
						t.Errorf("unexpected error: %v", err)
					}
				}
				cancel()
				switch r.IntN(20) {
				case 0:
					l.AcquireLocal("m")()
				case 1:
					mu.Lock()
					paused[g] = !paused[g]
					mu.Unlock()
				case 2:
					l.SetPaused(r.IntN(2) == 0)
				}
			}
		}(w)
	}
	wg.Wait()
	if n := over.Load(); n != 0 {
		t.Fatalf("%d time(s) more requests of peers ran than the limits allow", n)
	}
	l.SetPaused(false)
	local, remote := l.Active("m")
	if local != 0 || remote != 0 || l.Waiting() != 0 || l.GroupActive("g0") != 0 || l.GroupActive("g1") != 0 {
		t.Fatalf("at the end: %d local, %d remote running, %d waiting, %d and %d in the groups", local, remote, l.Waiting(), l.GroupActive("g0"), l.GroupActive("g1"))
	}
	if free := l.FreeGroup(limits.Group{ID: "g0"}, "m", slots); free != slots-reserved {
		t.Fatalf("%d slots free for peers at the end, want %d", free, slots-reserved)
	}
}

// A member cannot pass its rate limit or its quota by waiting, and holds
// one place in the queue per group at most; a request that gave up or was
// refused leaves no place behind.
func TestSecurityReview_Route_WaitingDoesNotPassLimits(t *testing.T) {
	var used atomic.Int64
	l := limits.New(limits.Config{PerPeerConcurrent: 1, PerPeerRPM: 2, PerPeerTokensPerDay: 100, QueueLen: 8, QueueWait: 200 * time.Millisecond}, false)
	l.TokensToday = func(_, _ string) int64 { return used.Load() }
	cur := func() limits.Group { return l.Defaults("g") }
	hold, err := l.AcquireGroup(cur(), "other", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	// 20 requests of one member at once: one waits, the others are refused.
	var wg sync.WaitGroup
	var waited atomic.Int64
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			if rel, err := l.AcquireGroupWait(context.Background(), cur, "p", "m", 1, time.Second); err == nil {
				rel()
				t.Error("admitted while the slot was held")
			} else if time.Since(start) > 100*time.Millisecond {
				waited.Add(1)
			}
		}()
	}
	wg.Wait()
	if waited.Load() != 1 || l.Waiting() != 0 {
		t.Fatalf("%d of 20 requests of one member waited (want 1); %d still in the queue", waited.Load(), l.Waiting())
	}
	hold()
	// Two requests a minute: the third is refused also when it would wait.
	// The place the member held above, which got no slot, is the first of
	// them since finding R2-ROUTE-3 was fixed (before, this loop ran twice).
	for i := 0; i < 1; i++ {
		rel, err := l.AcquireGroupWait(context.Background(), cur, "p", "m", 1, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		rel()
	}
	var d *limits.Denied
	if _, err := l.AcquireGroupWait(context.Background(), cur, "p", "m", 1, time.Second); !errors.As(err, &d) || d.Reason != limits.RateLimited {
		t.Fatalf("third request in a minute: %v", err)
	}
	// The quota is used up: refused at once, not put in the queue.
	if hold, err = l.AcquireGroup(l.Defaults("g2"), "other", "m", 1); err != nil {
		t.Fatal(err)
	}
	used.Store(100)
	start := time.Now()
	if _, err := l.AcquireGroupWait(context.Background(), cur, "q", "m", 1, time.Second); !errors.As(err, &d) || d.Reason != limits.QuotaExceeded || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("over the quota: %v after %s", err, time.Since(start))
	}
	hold()
}

// A member of one group gets the same answer for a model that is shared
// only with another group as for a model that is not there, also when it
// says it would wait, and naming a group it is not in gets the same answer
// as naming a group that does not exist.
func TestSecurityReview_Route_OtherGroupsModelWithWait(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	g1 := newGroup(t, a, "one", false)
	g2 := newGroup(t, a, "two", true)
	joinGroup(t, a, g1, b, false)
	ask := func(group, model string) string {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		st, err := b.Host.Infer(ctx, a.ID.ID, &pb.InferRequest{ModelId: model, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: group,
			Body: []byte(`{"max_tokens":1,"messages":[]}`), WaitMs: 20000})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Cancel()
		f, err := st.Recv()
		if err != nil {
			return "stream ended"
		}
		if e := f.GetError(); e != nil {
			return e.Code.String() + ": " + e.Message
		}
		return "served"
	}
	notShared, notThere := ask(g1.ID(), id), ask(g1.ID(), strings.Repeat("0", 64))
	if notShared != notThere || notShared == "served" {
		t.Fatalf("model shared with another group: %q; model that is not here: %q", notShared, notThere)
	}
	other, none := ask(g2.ID(), id), ask(strings.Repeat("1", len(g2.ID())), id)
	if other != none || other == "served" {
		t.Fatalf("group bob is not in: %q; group that does not exist: %q", other, none)
	}
	for _, s := range []string{notShared, other} {
		if strings.Contains(s, g2.Name()) || strings.Contains(s, g2.ID()) || strings.Contains(s, a.Cfg.DataDir) || strings.Contains(s, "tiny") {
			t.Fatalf("the refusal names another group, a model name or a path: %q", s)
		}
	}
}

// ---------- from security_review_group_test.go ----------

// GROUP-1, over the network. The roster protocol is open to every
// connected peer, and while an invite is open that includes a stranger who
// has no invite. Each message of 2 MB that it sends, signed by nobody,
// makes the node allocate about 160 MB before the node looks at the
// signature or at the number of members.
func TestSecurityReview_Group_StrangerSendsUnsignedRosters(t *testing.T) {
	a := newNode(t, "alice", 0)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.GroupInvite(time.Hour, 1); err != nil { // the stranger never sees this token
		t.Fatal(err)
	}
	stranger, err := libp2p.New(libp2p.NoListenAddrs, libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stranger.Close() })
	ai := peer.AddrInfo{ID: a.ID.ID}
	for _, s := range a.Host.Addrs() {
		m, err := ma.NewMultiaddr(s)
		if err != nil {
			t.Fatal(err)
		}
		addr, _ := peer.AddrInfoFromP2pAddr(m)
		ai.Addrs = append(ai.Addrs, addr.Addrs...)
	}
	ctx := ctxT(t)
	if err := stranger.Connect(ctx, ai); err != nil {
		t.Fatal(err)
	}
	// A "roster": a group ID and as many empty member entries as fit.
	raw := protowire.AppendTag(nil, 1, protowire.BytesType)
	raw = protowire.AppendString(raw, stranger.ID().String()+".0123456789abcdef")
	for len(raw)+2 <= group.MaxRosterBytes {
		raw = protowire.AppendTag(raw, 4, protowire.BytesType)
		raw = protowire.AppendBytes(raw, nil)
	}
	msg := &pb.RosterSync{Roster: &pb.SignedRoster{Roster: raw, Signature: make([]byte, 64)}}
	pid := protocol.ID("/" + a.Cfg.ProtocolPrefix + "/roster/" + p2p.ProtocolVersion)

	const times = 6
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	sent, answered := 0, 0
	for i := 0; i < times; i++ {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		s, err := stranger.NewStream(sctx, a.ID.ID, pid)
		cancel()
		if err != nil {
			t.Logf("stream %d refused: %v", i, err)
			break
		}
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		n, err := protodelim.MarshalTo(s, msg)
		sent += n
		if err == nil {
			var in pb.RosterSync
			opts := protodelim.UnmarshalOptions{MaxSize: 1 << 20}
			if opts.UnmarshalFrom(bufio.NewReader(s), &in) == nil {
				answered++
			}
		}
		_ = s.Close()
	}
	// The node acts on the roster after it answered.
	time.Sleep(time.Second)
	runtime.ReadMemStats(&after)
	got := after.TotalAlloc - before.TotalAlloc
	t.Logf("a stranger sent %d bytes on %d roster streams (%d answered); this process allocated %d bytes meanwhile, %.0f times as much",
		sent, times, answered, got, float64(got)/float64(max(sent, 1)))
	if n := len(a.Groups.Peers()); n != 0 {
		t.Fatalf("the group has %d other members", n)
	}
	// Since finding S5 was fixed, a roster stream of a peer that is in no
	// group is reset before it is read. Before, each was read and answered,
	// and this test required an answer to know that it had measured.
	if answered != 0 {
		t.Fatalf("%d roster streams of a stranger were answered", answered)
	}
	// Sending and receiving the bytes costs a few times their size (the
	// stranger is in this process too). Sixteen times leaves room for that.
	if limit := uint64(16 * sent); got > limit {
		t.Fatalf("%d bytes from a stranger cost %d bytes of memory allocations, more than %d", sent, got, limit)
	}
}

// S3, the delta loop. A member that says it holds a newer roster and then
// sends deltas that give no valid roster is asked for the whole roster
// twice; the third failing delta ends the stream. Before, every failing
// delta was answered, as long as the stream's deadline allowed.
func TestSecurityReview_Group_FailingDeltasAreCutAfterThree(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	g := a.Groups.First()
	s, err := b.Host.H.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Reset()
	_ = s.SetDeadline(time.Now().Add(10 * time.Second))
	rd := bufio.NewReader(s)
	read := func() (*pb.RosterSync, error) {
		var in pb.RosterSync
		err := protodelim.UnmarshalOptions{MaxSize: 1 << 20}.UnmarshalFrom(rd, &in)
		return &in, err
	}
	v := g.Version()
	if _, err := protodelim.MarshalTo(s, &pb.RosterSync{GroupId: g.ID(), Version: v + 1, DeltaOk: true}); err != nil {
		t.Fatal(err)
	}
	if in, err := read(); err != nil || in.Roster != nil || in.Version != v {
		t.Fatalf("the first answer: %v %v", in, err)
	}
	// A delta for the version alice holds, with a signature of nobody.
	bad := &pb.RosterSync{Delta: &pb.RosterDelta{FromVersion: v, Head: []byte{}, Signature: make([]byte, 64)}}
	answered := 0
	for i := 0; i < 6; i++ {
		if _, err := protodelim.MarshalTo(s, bad); err != nil {
			break
		}
		in, err := read()
		if err != nil {
			break
		}
		if !in.NeedFull {
			t.Fatalf("answer %d to a failing delta: %v", i, in)
		}
		answered++
	}
	if answered != 2 {
		t.Fatalf("%d failing deltas were answered on one stream; want 2, and the third ends the stream", answered)
	}
	if _, _, _, _, failed := a.Host.RosterStats(); failed != 3 {
		t.Fatalf("alice counted %d failed deltas, want 3", failed)
	}
	if g.Version() != v {
		t.Fatalf("alice's roster moved from version %d to %d", v, g.Version())
	}
}

// fixRosterLink is a member of a group that is no node: a libp2p host that
// joined with an invite and answers the roster protocol the way the test
// needs. It always says that it holds version 1 and takes no deltas, so it
// is sent whole rosters, and it records the version and the members of
// each roster that arrives.
type fixRosterLink struct {
	h   host.Host
	mu  sync.Mutex
	got map[uint64][]string // roster version -> member IDs
}

func fixRosterNewLink(t *testing.T, owner *testNode, tok string) *fixRosterLink {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	l := &fixRosterLink{h: h, got: map[uint64][]string{}}
	read := func(rd *bufio.Reader, m *pb.RosterSync) error {
		return protodelim.UnmarshalOptions{MaxSize: 4 << 20}.UnmarshalFrom(rd, m)
	}
	h.SetStreamHandler(reviewP2PPID(owner, "roster"), func(s network.Stream) {
		defer s.Close()
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		rd := bufio.NewReader(s)
		var in pb.RosterSync
		if read(rd, &in) != nil {
			return
		}
		if in.Roster == nil {
			// "I hold version 1": the node then sends its roster.
			if _, err := protodelim.MarshalTo(s, &pb.RosterSync{GroupId: in.GroupId, Version: 1}); err != nil {
				return
			}
			in.Reset()
			if read(rd, &in) != nil {
				return
			}
		}
		l.record(in.Roster)
		_, _ = protodelim.MarshalTo(s, &pb.RosterSync{}) // received
	})
	if err := h.Connect(ctxT(t), peer.AddrInfo{ID: owner.ID.ID, Addrs: owner.Host.H.Addrs()}); err != nil {
		t.Fatal(err)
	}
	si, _, err := group.ParseInvite(tok)
	if err != nil {
		t.Fatal(err)
	}
	s, err := h.NewStream(ctxT(t), owner.ID.ID, reviewP2PPID(owner, "join"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := protodelim.MarshalTo(s, &pb.JoinRequest{Invite: si, Name: "link"}); err != nil {
		t.Fatal(err)
	}
	var resp pb.JoinResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(s), &resp); err != nil || !resp.Ok {
		t.Fatalf("join: %v %q", err, manifest.CleanText(resp.Error, 200))
	}
	return l
}

func (l *fixRosterLink) record(sr *pb.SignedRoster) {
	var r pb.Roster
	if sr == nil || proto.Unmarshal(sr.Roster, &r) != nil {
		return
	}
	var ids []string
	for _, m := range r.Members {
		ids = append(ids, m.PeerId)
	}
	l.mu.Lock()
	l.got[r.Version] = ids
	l.mu.Unlock()
}

func (l *fixRosterLink) members(version uint64) ([]string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ids, ok := l.got[version]
	return ids, ok
}

// The roster part of commit 41bd15d (docs/SECURITY-REVIEW.md, section 7).
// A member counts as holding a roster version only when it said so or
// confirmed what it was sent. Before that commit a node noted, at the end
// of an exchange, that the member holds whatever the node itself held by
// then. If a removal arrived during the exchange, the member was noted as
// holding the roster with the removal, was left out of the pass that
// tells of it, and went on serving the removed member.
//
// Here a link is sent version v on a stream it keeps open; a member is
// removed meanwhile (v+1); the link closes its stream. The pass for v+1
// comes after that (in a group above 32 members passes keep 2 s apart)
// and must still tell the link.
func TestSecurityReview_Group_LinkIsNotNotedAsHoldingWhatItWasNotSent(t *testing.T) {
	a := newNode(t, "alice", 0)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	const others = 34 // above 32 members a pass waits for the one before
	tok, _, err := a.GroupInvite(time.Hour, others+1)
	if err != nil {
		t.Fatal(err)
	}
	link := fixRosterNewLink(t, a, tok)
	var gone []peer.ID
	for i := 0; i < others; i++ {
		m := fixRosterNewLink(t, a, tok)
		gone = append(gone, m.h.ID())
		_ = m.h.Close() // a member that is away
	}
	g := a.Groups.First()
	if g.Size() != others+2 {
		t.Fatalf("the group has %d members", g.Size())
	}
	// The passes of the joins are over.
	time.Sleep(3 * time.Second)
	if !a.Host.Connected(link.h.ID()) {
		t.Fatal("the link is not connected")
	}

	// A first removal: its pass runs at once and tells the link, which
	// confirms. From now on the next pass is 2 s away.
	if err := a.Node.GroupRemove(g.ID(), gone[0].String()); err != nil {
		t.Fatal(err)
	}
	v := g.Version()
	waitFor(t, "the link is told of the first removal", func() bool { _, ok := link.members(v); return ok })

	// The link asks for the roster and keeps its stream open.
	s, err := link.h.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster"))
	if err != nil {
		t.Fatal(err)
	}
	_ = s.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := protodelim.MarshalTo(s, &pb.RosterSync{GroupId: g.ID(), Version: 1}); err != nil {
		t.Fatal(err)
	}
	var in pb.RosterSync
	if err := (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(s), &in); err != nil || in.Roster == nil {
		t.Fatalf("the link was not sent the roster: %v", err)
	}
	var sent pb.Roster
	if err := proto.Unmarshal(in.Roster.Roster, &sent); err != nil || sent.Version != v {
		t.Fatalf("the link was sent version %d, want %d (%v)", sent.Version, v, err)
	}
	// Meanwhile a second member is removed, and only then the link closes
	// its stream.
	if err := a.Node.GroupRemove(g.ID(), gone[1].String()); err != nil {
		t.Fatal(err)
	}
	next := g.Version()
	if next != v+1 {
		t.Fatalf("version %d after the removal, want %d", next, v+1)
	}
	time.Sleep(200 * time.Millisecond)
	if _, told := link.members(next); told {
		t.Fatal("the pass for the second removal ran before the link closed its stream; the test did not test what it is for")
	}
	_ = s.Close()

	// The link was sent v and never v+1: it must be told.
	deadline := time.Now().Add(8 * time.Second)
	for {
		if ids, ok := link.members(next); ok {
			if slices.Contains(ids, gone[1].String()) {
				t.Fatal("the roster the link was told still names the removed member")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the link was sent version %d only and was not told of the removal in version %d: it is noted as holding a roster it was never sent", v, next)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// GROUP-4. The reason a join was refused is text from the computer the
// invite names. It reaches the user's terminal as it came: control
// characters, and up to 2 MB of it.
func TestSecurityReview_Group_JoinRefusalTextIsNotCleaned(t *testing.T) {
	// Whoever made the invite: a libp2p host that answers every join.
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owner, err := libp2p.New(libp2p.Identity(id.Priv), libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { owner.Close() })
	b := newNode(t, "bob", 0)
	hostile := "\x1b[2J\x1b]0;owned\x07" + strings.Repeat("A", 100_000)
	owner.SetStreamHandler(protocol.ID("/"+b.Cfg.ProtocolPrefix+"/join/"+p2p.ProtocolVersion), func(s network.Stream) {
		defer s.Close()
		var req pb.JoinRequest
		opts := protodelim.UnmarshalOptions{MaxSize: 64 << 10}
		if opts.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
			return
		}
		_, _ = protodelim.MarshalTo(s, &pb.JoinResponse{Error: hostile})
	})
	gid, err := group.NewID(id.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := proto.Marshal(&pb.Invite{GroupId: gid, InviteId: make([]byte, 16), ExpiresUnix: time.Now().Add(time.Hour).Unix(),
		MaxUses: 1, OwnerAddrs: []string{owner.Addrs()[0].String()}, GroupName: "g"})
	sig, err := id.Sign(app.Name+"/invite/v1\n", raw)
	if err != nil {
		t.Fatal(err)
	}
	tok, _ := proto.Marshal(&pb.SignedInvite{Invite: raw, Signature: sig})
	_, err = b.Node.GroupJoin(ctxT(t), "inv1."+base64.RawURLEncoding.EncodeToString(tok), false)
	if err == nil {
		t.Fatal("joined")
	}
	msg := err.Error()
	if !strings.Contains(msg, "AAAA") {
		t.Fatalf("the refusal did not come from the invite's owner, nothing was shown: %.200q", msg)
	}
	t.Logf("the error given to the CLI and the page has %d bytes and starts %.60q", len(msg), msg)
	if strings.ContainsFunc(msg, manifest.IsUnsafeRune) || len(msg) > 1000 {
		t.Fatalf("the error shown to the user holds the peer's text as it came: %d bytes, control characters: %v",
			len(msg), strings.ContainsFunc(msg, manifest.IsUnsafeRune))
	}
}

// ---------- from security_review_p2p_test.go ----------

func reviewP2PPID(n *testNode, name string) protocol.ID {
	return protocol.ID("/" + n.Cfg.ProtocolPrefix + "/" + name + "/" + p2p.ProtocolVersion)
}

// reviewP2PStranger is a libp2p host that is in no group.
func reviewP2PStranger(t *testing.T) host.Host {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

func reviewP2PHeapMB() float64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / (1 << 20)
}

// reviewP2PClaim opens streams of one protocol from h to a node until one is
// refused (at most max). On each it writes the length of a message of size
// bytes and then only fill bytes of it. It returns the streams that stayed
// open and the bytes written.
func reviewP2PClaim(t *testing.T, h host.Host, to peer.ID, pid protocol.ID, size, fill, max int) (open []network.Stream, sent int) {
	t.Helper()
	msg := append(binary.AppendUvarint(nil, uint64(size)), make([]byte, fill)...)
	for len(open) < max {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		s, err := h.NewStream(ctx, to, pid)
		cancel()
		if err != nil {
			break
		}
		_ = s.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if _, err := s.Write(msg); err != nil {
			_ = s.Reset()
			break
		}
		open = append(open, s)
		sent += len(msg)
	}
	t.Cleanup(func() {
		for _, s := range open {
			_ = s.Reset()
		}
	})
	return open, sent
}

// F1 measured: what a peer with no invite costs a node while an invite is
// open, and for how long.
//
// The secure behaviour asserted: a stranger that sent a few hundred
// kilobytes does not make the node hold hundreds of megabytes, and it is
// gone when the time of a join request (15 s) is over.
func TestSecurityReview_P2P_StrangerWindow(t *testing.T) {
	a := newNode(t, "alice", 0) // production timing: StrangerClose = 0
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.GroupInvite(time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}

	// One stranger.
	s := reviewP2PStranger(t)
	if err := s.Connect(ctxT(t), owner); err != nil {
		t.Fatalf("a stranger could not connect while an invite is open: %v", err)
	}
	came := time.Now()
	time.Sleep(500 * time.Millisecond) // identify and the like are over
	heap0, gor0 := reviewP2PHeapMB(), runtime.NumGoroutine()
	// The roster protocol answers anyone (handleRoster has no memberOnly).
	// Each stream says "a roster of 2 MiB follows" and sends 4 kB of it.
	streams, sent := reviewP2PClaim(t, s, a.ID.ID, reviewP2PPID(a, "roster"), group.MaxRosterBytes, 4096, 2000)
	time.Sleep(time.Second)
	heap1, gor1 := reviewP2PHeapMB(), runtime.NumGoroutine()
	t.Logf("one stranger: %d roster streams open, %d bytes sent; heap in use %.0f MiB -> %.0f MiB (+%.0f MiB), goroutines %d -> %d (both sides of the streams are in this process)",
		len(streams), sent, heap0, heap1, heap1-heap0, gor0, gor1)

	// How long it stays, sending nothing more.
	var stayed time.Duration
	for {
		if a.Host.H.Network().Connectedness(s.ID()) != network.Connected {
			stayed = time.Since(came)
			break
		}
		if time.Since(came) > 90*time.Second {
			stayed = -1
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("one stranger that never asks to join stayed connected for %s (a join request has 15 s)", stayed.Round(100*time.Millisecond))
	// It comes back at once, for the same time again.
	again := s.Connect(ctxT(t), owner)
	t.Logf("the same stranger connects again right after it was closed: err = %v", again)

	// Many strangers, each with one connection and no stream.
	const many = 100
	heap2, gor2 := reviewP2PHeapMB(), runtime.NumGoroutine()
	hs := make([]host.Host, many)
	for i := range hs {
		hs[i] = reviewP2PStranger(t)
	}
	heap3, gor3 := reviewP2PHeapMB(), runtime.NumGoroutine()
	connected := 0
	for _, h := range hs {
		if h.Connect(ctxT(t), owner) == nil {
			connected++
		}
	}
	time.Sleep(time.Second)
	heap4, gor4 := reviewP2PHeapMB(), runtime.NumGoroutine()
	onNode := 0
	for _, h := range hs {
		if a.Host.H.Network().Connectedness(h.ID()) == network.Connected {
			onNode++
		}
	}
	t.Logf("%d strangers: %d connected, %d still connected on the node after 1 s", many, connected, onNode)
	t.Logf("  the %d idle stranger hosts alone: heap +%.1f MiB, goroutines +%d", many, heap3-heap2, gor3-gor2)
	t.Logf("  their connections (both ends): heap +%.1f MiB (%.0f kB each), goroutines +%d (%.1f each)",
		heap4-heap3, (heap4-heap3)*1024/many, gor4-gor3, float64(gor4-gor3)/many)

	if grew := heap1 - heap0; grew > 32 {
		t.Errorf("one stranger that sent %d bytes made the node hold %.0f MiB more", sent, grew)
	}
	if stayed < 0 || stayed > 18*time.Second {
		t.Errorf("a stranger stayed connected for %s; the documented bound is the 15 s of a join request", stayed.Round(100*time.Millisecond))
	}
}

// A member says on many streams that a large message follows and sends the
// first 4 kB of each. The size is checked against the protocol's limit,
// and then the whole message's memory is taken at once (protodelim does
// that when the message is larger than the reader's 4 kB), before the
// bytes are there and, for inference, before the group is checked.
func TestSecurityReview_P2P_ClaimedSizeAllocates(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	time.Sleep(500 * time.Millisecond)
	heap0, gor0 := reviewP2PHeapMB(), runtime.NumGoroutine()
	total, sent := 0, 0
	for _, c := range []struct {
		name string
		size int
	}{
		{"infer", a.Cfg.Limits.MaxRequestBytes + 60<<10}, // limit: MaxRequestBytes + 64 kB
		{"roster", group.MaxRosterBytes},                 // limit: MaxRosterBytes + 1024
		{"notes-sync", p2p.MaxNoteHaves * (p2p.NoteIDLen + 2)},
		{"notes", p2p.MaxNotesPerPush * p2p.MaxNoteBytes},
	} {
		open, n := reviewP2PClaim(t, b.Host.H, a.ID.ID, reviewP2PPID(a, c.name), c.size, 4096, 2000)
		t.Logf("%-10s: %d streams open, each claims %d bytes", c.name, len(open), c.size)
		total += len(open)
		sent += n
	}
	time.Sleep(time.Second)
	heap1, gor1 := reviewP2PHeapMB(), runtime.NumGoroutine()
	t.Logf("one member, %d streams, %d bytes sent: heap in use %.0f MiB -> %.0f MiB (+%.0f MiB), goroutines %d -> %d",
		total, sent, heap0, heap1, heap1-heap0, gor0, gor1)
	if !a.Host.Connected(b.ID.ID) {
		t.Fatal("the member was disconnected; the measurement is void")
	}
	if grew := heap1 - heap0; grew > 64 {
		t.Errorf("a member that sent %d bytes made the node hold %.0f MiB more for 15 s (and can repeat it)", sent, grew)
	}
}

func reviewP2PWeights(t *testing.T, from *testNode, to *testNode, req *pb.WeightsRequest) (network.Stream, *bufio.Reader) {
	t.Helper()
	s, err := from.Host.H.NewStream(ctxT(t), to.ID.ID, reviewP2PPID(to, "weights"))
	if err != nil {
		t.Fatalf("open the weights protocol: %v", err)
	}
	t.Cleanup(func() { _ = s.Reset() })
	_ = s.SetDeadline(time.Now().Add(30 * time.Second))
	if _, err := protodelim.MarshalTo(s, req); err != nil {
		t.Fatal(err)
	}
	return s, bufio.NewReader(s)
}

// Members that ask for a piece and then do not read it keep the upload
// slots: a piece has two minutes (protocols.go, uploads.deadline) however
// little of it is taken. One member holds 2 of the 8 slots this way, four
// members hold all of them, and a member that wants the model is told BUSY.
func TestSecurityReview_P2P_UploadSlotsHeldWithoutReading(t *testing.T) {
	a := newNode(t, "alice", 0)
	id := importModel(t, a, "big", 9<<20, false) // three pieces
	var stallers []*testNode
	for _, name := range []string{"m1", "m2", "m3", "m4"} {
		m := newNode(t, name, 0)
		join(t, a, m)
		stallers = append(stallers, m)
	}
	c := newNode(t, "carol", 0)
	join(t, a, c)
	g := a.groupID()
	piece := func(i uint32) *pb.WeightsRequest {
		return &pb.WeightsRequest{ModelId: id, GroupId: g, What: &pb.WeightsRequest_Piece{Piece: i}}
	}
	// Carol gets a piece while nobody stalls.
	ask := func() pb.ErrorCode {
		_, r := reviewP2PWeights(t, c, a, piece(2)) // the last piece: 1 MiB
		var resp pb.WeightsResponse
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
			t.Fatalf("no answer to a piece request: %v", err)
		}
		return resp.Error
	}
	if code := ask(); code != 0 {
		t.Fatalf("carol was refused before anything else happened: %s", code)
	}
	// Each of the four asks for two full pieces and reads nothing.
	for _, m := range stallers {
		for i := 0; i < 2; i++ {
			reviewP2PWeights(t, m, a, piece(uint32(i)))
		}
	}
	time.Sleep(2 * time.Second)
	first := ask()
	time.Sleep(20 * time.Second)
	second := ask()
	t.Logf("four members hold streams they do not read: carol is answered %s after 2 s and %s after 22 s", first, second)
	if second != 0 {
		t.Errorf("22 s after four members stopped reading, a member that asks for a piece is still answered %s", second)
	}
}

// What a peer with no invite can reach: which protocols the node names to
// it, and which of ours answer.
func TestSecurityReview_P2P_StrangerProtocols(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b) // the single-use invite is used up: no invite is open
	owner := peer.AddrInfo{ID: a.ID.ID, Addrs: a.Host.H.Addrs()}

	// No open invite: the connection does not last, nothing is learned.
	s := reviewP2PStranger(t)
	err := s.Connect(ctxT(t), owner)
	time.Sleep(time.Second)
	protos, _ := s.Peerstore().GetProtocols(a.ID.ID)
	if a.Host.H.Network().Connectedness(s.ID()) == network.Connected || len(protos) > 0 {
		t.Fatalf("without an open invite a stranger is connected (err %v) or was told protocols: %v", err, protos)
	}
	if st, err := s.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster")); err == nil {
		_ = st.Reset()
		t.Fatal("without an open invite a stranger opened a stream")
	}
	t.Logf("no invite open: connect err = %v; protocols told: none", err)

	// An invite is open.
	if _, _, err := a.GroupInvite(time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	s = reviewP2PStranger(t)
	if err := s.Connect(ctxT(t), owner); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	protos, _ = s.Peerstore().GetProtocols(a.ID.ID)
	var names []string
	for _, p := range protos {
		names = append(names, string(p))
	}
	sort.Strings(names)
	t.Logf("invite open: the node names %d protocols to a stranger: %s", len(names), strings.Join(names, " "))
	t.Logf("invite open: the node gave the stranger %d addresses of itself", len(s.Peerstore().Addrs(a.ID.ID)))
	// Our protocols for members give a stranger nothing, also for a group
	// that exists.
	for _, name := range []string{"caps", "infer", "manifest", "weights", "notes", "notes-sync"} {
		st, err := s.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, name))
		if err != nil {
			continue // refused when opened: fine
		}
		_ = st.SetDeadline(time.Now().Add(5 * time.Second))
		_, _ = protodelim.MarshalTo(st, &pb.CapsRequest{GroupId: a.groupID()})
		buf := make([]byte, 64)
		if n, _ := st.Read(buf); n > 0 {
			t.Errorf("protocol %s answered a stranger with %d bytes", name, n)
		}
		_ = st.Reset()
	}
	// The roster protocol gives a stranger nothing, like the protocols
	// above (since finding S5 was fixed; before, it answered with an empty
	// message): the same for the group that exists and for one that does
	// not.
	answer := func(groupID string) int {
		st, err := s.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "roster"))
		if err != nil {
			return 0 // refused when opened: fine
		}
		defer st.Reset()
		_ = st.SetDeadline(time.Now().Add(5 * time.Second))
		_, _ = protodelim.MarshalTo(st, &pb.RosterSync{GroupId: groupID, Version: 1})
		buf := make([]byte, 64)
		n, _ := st.Read(buf)
		if n > 0 {
			t.Errorf("the roster protocol answered a stranger with %d bytes about group %q", n, groupID)
		}
		return n
	}
	other, _ := group.NewID(s.ID())
	if x, y := answer(a.groupID()), answer(other); x != y {
		t.Errorf("a stranger can tell a group that exists here from one that does not: answers of %d and %d bytes", x, y)
	}
}

// A member that is removed from a group while it has streams open there:
// a request that waits for a slot is given up, a weights stream opened
// before answers NOT_MEMBER, and the other group goes on.
func TestSecurityReview_P2P_RemovedMemberOpenStreams(t *testing.T) {
	a := newNode(t, "alice", 30*time.Millisecond) // 2 slots, 1 reserved for the owner
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", true)
	work := newGroup(t, a, "work", true)
	joinGroup(t, a, family, b, true)
	joinGroup(t, a, work, b, true)
	joinGroup(t, a, work, c, true)

	// Bob's weights stream in family, used once.
	have := &pb.WeightsRequest{ModelId: id, GroupId: family.ID(), What: &pb.WeightsRequest_Have{Have: true}}
	ws, wr := reviewP2PWeights(t, b, a, have)
	var resp pb.WeightsResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(wr, &resp); err != nil || resp.Error != 0 {
		t.Fatalf("weights stream before the removal: %v %s", err, resp.Error)
	}
	// Carol holds the one slot for peers; Bob waits for it in family.
	long := []byte(`{"stream":true,"max_tokens":2000,"messages":[]}`)
	cs, err := c.Host.Infer(ctxT(t), a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, Body: long, GroupId: work.ID()})
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Cancel()
	if _, err := cs.Recv(); err != nil {
		t.Fatal(err)
	}
	bs, err := b.Host.Infer(ctxT(t), a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, Body: long, GroupId: family.ID(), WaitMs: 20000})
	if err != nil {
		t.Fatal(err)
	}
	defer bs.Cancel()
	waitFor(t, "bob's request to wait for a slot", func() bool { return a.Limits.Waiting() == 1 })

	if err := a.Node.GroupRemove(family.ID(), b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waitFor(t, "the waiting request of the removed member to be given up", func() bool { return a.Limits.Waiting() == 0 })
	if f, err := bs.Recv(); err == nil && f.GetError() == nil {
		t.Fatal("the removed member's waiting request was answered")
	}
	t.Logf("the waiting request was given up %s after the removal", time.Since(start).Round(time.Millisecond))
	if a.Limits.GroupActive(family.ID()) != 0 {
		t.Fatal("a request of the removed member runs")
	}
	// The stream that was open before.
	_ = ws.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := protodelim.MarshalTo(ws, have); err == nil {
		resp.Reset()
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(wr, &resp); err == nil && resp.Error != pb.ErrorCode_NOT_MEMBER {
			t.Fatalf("the weights stream opened before the removal still answers: %s", resp.Error)
		}
	}
	if !a.Host.Connected(b.ID.ID) {
		t.Fatal("the connection went although bob is still in another group")
	}
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code != pb.ErrorCode_NOT_MEMBER {
		t.Fatalf("after the removal: %s", code)
	}
}

// ---------- from security_review_relay_test.go ----------

// reviewRelayStranger is a bare libp2p host in no group, connected to a relay.
func reviewRelayStranger(t *testing.T, relayAddrs []string) (host.Host, peer.ID) {
	t.Helper()
	// No limits of its own: an attacker does not bound itself.
	h, err := libp2p.New(libp2p.NoListenAddrs, libp2p.ResourceManager(&network.NullResourceManager{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	infos, err := group.ParseRelays(relayAddrs)
	if err != nil || len(infos) == 0 {
		t.Fatalf("relay addresses: %v", err)
	}
	if err := h.Connect(ctxT(t), infos[0]); err != nil {
		t.Fatalf("stranger could not connect to the relay: %v", err)
	}
	return h, infos[0].ID
}

// reviewRelayWithDefaults starts a relay with the limits of a new
// installation (config.Default), not the smaller ones of startRelay.
func reviewRelayWithDefaults(t *testing.T, groups ...string) (*p2p.RelayServer, []string) {
	t.Helper()
	dir := t.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	rc := config.Default().Relay
	r, err := p2p.NewRelay(id, p2p.RelayOptions{
		Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: groups, StatePath: filepath.Join(dir, "relay-groups.state"),
		MaxReservations: rc.MaxReservations, MaxReservationsPerIP: rc.MaxReservationsPerIP,
		MaxCircuitsPerPeer: rc.MaxCircuitsPerPeer,
		ConnDuration:       time.Duration(rc.ConnectionMinutes) * time.Minute,
		ConnData:           int64(rc.ConnectionMB) << 20,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	_, loopback := r.Addrs()
	return r, loopback
}

// reviewRelayHopConnect asks the relay for a relayed connection to dest and sends
// nothing on it. It returns the open stream, or nil when the relay refused.
func reviewRelayHopConnect(ctx context.Context, h host.Host, relay, dest peer.ID) (network.Stream, pbv2.Status) {
	s, err := h.NewStream(ctx, relay, circuitproto.ProtoIDv2Hop)
	if err != nil {
		return nil, pbv2.Status_CONNECTION_FAILED
	}
	_ = s.SetDeadline(time.Now().Add(10 * time.Second))
	msg := &pbv2.HopMessage{Type: pbv2.HopMessage_CONNECT.Enum(), Peer: &pbv2.Peer{Id: []byte(dest)}}
	if err := util.NewDelimitedWriter(s).WriteMsg(msg); err != nil {
		_ = s.Reset()
		return nil, pbv2.Status_CONNECTION_FAILED
	}
	var resp pbv2.HopMessage
	rd := util.NewDelimitedReader(s, 4096)
	defer rd.Close()
	if err := rd.ReadMsg(&resp); err != nil {
		_ = s.Reset()
		return nil, pbv2.Status_CONNECTION_FAILED
	}
	if resp.GetStatus() != pbv2.Status_OK {
		_ = s.Reset()
		return nil, resp.GetStatus()
	}
	_ = s.SetDeadline(time.Time{})
	return s, pbv2.Status_OK
}

// A relay limited to listed groups is "a relay for your own friends that
// strangers cannot use up" (ADR 0005). A peer that is in no group must not
// be able to keep a member of a served group unreachable through it.
//
// Today: the source of a relayed connection may be anyone (AllowConnect
// checks the destination only), and libp2p counts every relayed connection
// against the destination's max_circuits_per_peer. A stranger that knows a
// member's ID opens that many connections to it and sends nothing; the
// member's node waits 15 s for each (libp2p's accept timeout), the stranger
// opens them again, and the relay answers everybody else, and the member
// itself, RESOURCE_LIMIT_EXCEEDED.
func TestSecurityReview_Relay_StrangerFillsMemberCircuits(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	relay, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	waitLong(t, "the relay to serve bob", func() bool { return relay.Serves(bob.ID.ID) })
	waitLong(t, "bob to reach alice through the relay", func() bool { return reachable(bob, alice) })

	// The stranger: no group, no invite, no member list.
	stranger, relayID := reviewRelayStranger(t, relayAddrs)
	if relay.Serves(stranger.ID()) {
		t.Fatal("the relay serves the stranger")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var opened, refused atomic.Int64
	var wg sync.WaitGroup
	for range 4 { // four streams are asked for at a time, as one program can
		wg.Add(1)
		go func() {
			defer wg.Done()
			var held []network.Stream
			defer func() {
				for _, s := range held {
					_ = s.Reset()
				}
			}()
			for ctx.Err() == nil {
				s, st := reviewRelayHopConnect(ctx, stranger, relayID, alice.ID.ID)
				if s != nil {
					opened.Add(1)
					held = append(held, s)
					continue
				}
				if st == pbv2.Status_RESOURCE_LIMIT_EXCEEDED {
					refused.Add(1)
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}
	defer wg.Wait()
	defer cancel()
	waitFor(t, "the relay to tell the stranger that alice's connections are used up", func() bool { return refused.Load() > 0 })
	t.Logf("the stranger holds alice's relayed connections after opening %d", opened.Load())

	// Carol holds an invite and comes online now (a member that comes
	// online is in the same place): she can reach alice only through the
	// group's relay.
	carol := newNode(t, "carol", 0, natted)
	deadline := time.Now().Add(40 * time.Second)
	for {
		jctx, jcancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := carol.GroupJoin(jctx, tok)
		jcancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("a stranger kept the owner unreachable for 40 s on a relay limited to the owner's groups: "+
				"it opened %d relayed connections to the owner and sent nothing on them; the relay refused it %d more; "+
				"the last answer to the invited node: %v", opened.Load(), refused.Load(), err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// reviewRelayHeap returns the live heap after a collection.
func reviewRelayHeap() uint64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// "Validate before allocating" (CONTRIBUTING.md). A relay in groups mode reads a
// member list of up to 513 KiB from anyone who connects. A peer that is in
// no group must not be able to make the relay set that memory aside by
// only announcing a long message.
//
// Today: readMsg (protodelim) allocates the announced size as soon as the
// message is longer than its 4 KiB buffer. A stranger sends the length and
// 4 KiB on each stream and waits; the relay holds 513 KiB per stream until
// its 10 s deadline, and the stranger opens the streams again.
func TestSecurityReview_Relay_AuthAllocatesAnnouncedSize(t *testing.T) {
	alice := newNode(t, "alice", 0)
	_, relayAddrs := startRelayIn(t, t.TempDir(), alice.ID.ID.String())
	const strangers = 4
	var hosts []host.Host
	var relayID peer.ID
	for range strangers {
		h, id := reviewRelayStranger(t, relayAddrs)
		hosts, relayID = append(hosts, h), id
	}
	pid := protocol.ID("/" + config.Default().ProtocolPrefix + "/relay-auth/" + p2p.ProtocolVersion)
	announce := binary.AppendUvarint(nil, uint64(group.MaxMemberListBytes+1000))
	first := append(announce, make([]byte, 4096)...)

	before := reviewRelayHeap()
	var streams atomic.Int64
	var sent atomic.Int64
	var wg sync.WaitGroup
	for _, h := range hosts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// The relay closes a stream after 10 s, so this loop must end by
			// itself: without a bound it opened streams for ever on a slower run.
			for n, end := 0, time.Now().Add(4*time.Second); n < 192 && time.Now().Before(end); n++ {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				s, err := h.NewStream(ctx, relayID, pid)
				cancel()
				if err != nil {
					return // the relay's limit of streams for one peer
				}
				if _, err := s.Write(first); err != nil {
					return
				}
				streams.Add(1)
				sent.Add(int64(len(first)))
			}
		}()
	}
	wg.Wait()
	time.Sleep(time.Second)
	grown := int64(reviewRelayHeap()) - int64(before)
	t.Logf("%d strangers, %d streams, %d KiB sent; the heap of this process grew by %d MiB", strangers, streams.Load(), sent.Load()>>10, grown>>20)
	if limit := int64(16 << 20); grown > limit {
		t.Fatalf("%d strangers sent %d KiB on %d relay-auth streams and the relay set aside %d MiB (more than %d MiB) until its deadline",
			strangers, sent.Load()>>10, streams.Load(), grown>>20, limit>>20)
	}
}

// Finding S17, stated (owner's decision D5: the documents are corrected,
// the roster gets no field for it). A node shows a group's owner-signed
// list of member IDs to every relay the group names that answers the
// relay-auth protocol. A relay in "open" mode of this program does not
// answer it, but that is the relay's choice: any server that is named as a
// relay, whatever it runs, obtains the list by offering the protocol. The
// list names every member, also members that never connect to that
// server, and carries the owner's signature, which proves the membership
// to anyone it is shown to. It holds IDs only: no names, no addresses.
func TestAnyNamedRelayCanObtainTheMemberList(t *testing.T) {
	// Not a relay in groups mode: a bare host that offers the protocol.
	fake, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fake.Close() })
	got := make(chan *pb.RelayAuthRequest, 16)
	pid := protocol.ID("/" + config.Default().ProtocolPrefix + "/relay-auth/" + p2p.ProtocolVersion)
	fake.SetStreamHandler(pid, func(s network.Stream) {
		defer s.Close()
		var req pb.RelayAuthRequest
		if err := (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(reviewRelayByteReader{s}, &req); err != nil {
			return
		}
		got <- &req
		_, _ = protodelim.MarshalTo(s, &pb.RelayAuthResponse{Ok: true})
	})
	var fakeAddrs []string
	for _, a := range fake.Addrs() {
		fakeAddrs = append(fakeAddrs, a.String()+"/p2p/"+fake.ID().String())
	}

	alice := newNode(t, "alice", 0)
	bob := newNode(t, "bob", 0)
	join(t, alice, bob)
	aliceAddrs := alice.Host.H.Addrs()
	// Bob goes offline for good: the server never sees a connection of his.
	bobID := bob.ID.ID.String()
	_ = bob.Host.Close()
	if err := alice.GroupRelayAdd(fakeAddrs); err != nil {
		t.Fatal(err)
	}
	var req *pb.RelayAuthRequest
	select {
	case req = <-got:
	case <-time.After(30 * time.Second):
		t.Fatal("a server named as a relay that offers the relay-auth protocol was not shown the member list in 30 s; " +
			"if that is intended now, correct docs/THREAT_MODEL.md, ADR 0005 and docs/RELAY.md, which say it can obtain it")
	}
	ml, err := group.VerifyMemberList(req.MemberList)
	if err != nil {
		t.Fatalf("the list the server was shown is not signed by the owner: %v", err)
	}
	// Every member, also the one that never connected to the server.
	if len(ml.MemberIds) != 2 || !slices.Contains(ml.MemberIds, alice.ID.ID.String()) || !slices.Contains(ml.MemberIds, bobID) {
		t.Fatalf("the list names %d members, want alice and bob", len(ml.MemberIds))
	}
	// IDs only. Every entry is a peer ID and nothing else is in the
	// message: no field this test does not know, no name, no address.
	for _, id := range ml.MemberIds {
		if _, err := peer.Decode(id); err != nil {
			t.Fatalf("an entry of the list is not a peer ID (%d bytes): %v", len(id), err)
		}
	}
	if len(req.ProtoReflect().GetUnknown())+len(req.MemberList.ProtoReflect().GetUnknown())+len(ml.ProtoReflect().GetUnknown()) != 0 {
		t.Fatal("the message holds fields this test does not know: check that they give no names or addresses")
	}
	raw, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	// Looked for outside the IDs: an ID is letters and digits and may
	// hold a short name by chance.
	rest := raw
	for _, id := range ml.MemberIds {
		rest = bytes.ReplaceAll(rest, []byte(id), nil)
	}
	for _, name := range []string{"alice", "bob", "friends", "127.0.0.1", "/ip4/", "/tcp/"} {
		if bytes.Contains(rest, []byte(name)) {
			t.Fatalf("the message to the server holds %q", name)
		}
	}
	for _, a := range aliceAddrs {
		if bytes.Contains(raw, a.Bytes()) {
			t.Fatal("the message to the server holds an address of the owner")
		}
	}
	t.Logf("a server that is no relay in groups mode was shown the owner-signed list of %d member IDs (version %d, %d bytes)",
		len(ml.MemberIds), ml.Version, len(raw))
}

type reviewRelayByteReader struct{ network.Stream }

func (b reviewRelayByteReader) ReadByte() (byte, error) {
	var one [1]byte
	_, err := b.Read(one[:])
	return one[0], err
}

// What is left of finding S18, stated: a relay limited to listed groups
// sees peer IDs, not groups. A member of a listed group can name the relay
// in a group of its own, and people of that group reach the member through
// the relay. They are on no list of the relay, so the relay gives them no
// slot, nobody can dial them through it, and all of them together get the
// small budget of sources on no list: 8 relayed connections to the member
// at once, 2 from one address; when it is full, a new one ends an old one.
func TestRelayUnlistedGroupOfAServedMemberGetsTheSmallBudget(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	// The relay's default limits: 128 connections for one peer, so that
	// the budget is what refuses and not the limit for all of bob's connections.
	relay, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 2*time.Millisecond, natted)
	joinRetry(t, bob, tok)
	waitLong(t, "the relay to serve bob", func() bool { return relay.Serves(bob.ID.ID) })

	// Bob's own group: its ID names bob as owner, and the relay lists alice only.
	side := newGroup(t, bob, "side", true)
	if err := bob.Node.GroupRelayAdd(side.ID(), relayAddrs); err != nil {
		t.Fatal(err)
	}
	importModel(t, bob, "tiny", 64<<10, true)
	// Two uses, of which dave takes one: the invite stays open. Since the
	// fix of R2-P2P-2 bob's node ends a relayed connection of a source in
	// no group at once, before the handshake, unless an invite of his is
	// open; the sources below hold their connections only in that case,
	// and the relay's budget is what bounds them then. (The invite had
	// one use before, when bob's node kept every such connection for 15 s.)
	stok, _, err := bob.Node.GroupInvite(side.ID(), time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	dave := newNode(t, "dave", 0, natted)
	deadline := time.Now().Add(30 * time.Second)
	for {
		jctx, jcancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = dave.Node.GroupJoin(jctx, stok, false)
		jcancel()
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("dave could not join bob's group through the relay: %v", err)
	}
	if relay.Serves(dave.ID.ID) {
		t.Fatal("the relay gave dave a slot") // he is in no listed group
	}
	before, _ := relay.UsedToday()
	res, out, cerr := chatIn(t, dave, side.ID(), "tiny")
	after, _ := relay.UsedToday()
	t.Logf("a request in the unlisted group went through the relay: err=%v served_by_bob=%v answer=%d bytes, relay passed on %d bytes",
		cerr, res != nil && res.ServedBy == bob.ID.ID.String(), len(out), after-before)

	// The bound. Dave's own connection to bob is part of it. Five more
	// sources that are on no list (on loopback a source is an address and
	// a port) ask for connections to bob until the relay refuses each of
	// them. Together they ask for more than the budget: the relay ends
	// older ones.
	var held []network.Stream
	defer func() {
		for _, s := range held {
			_ = s.Reset()
		}
	}()
	for i := range 5 {
		stranger, relayID := reviewRelayStranger(t, relayAddrs)
		got := 0
		for {
			s, st := reviewRelayHopConnect(context.Background(), stranger, relayID, bob.ID.ID)
			if s == nil {
				if st != pbv2.Status_RESOURCE_LIMIT_EXCEEDED {
					t.Fatalf("source %d was refused with %v, want RESOURCE_LIMIT_EXCEEDED", i, st)
				}
				break
			}
			held = append(held, s)
			if got++; got > p2p.UnlistedPerAddr {
				t.Fatalf("source %d holds %d relayed connections to bob, more than %d from one address", i, got, p2p.UnlistedPerAddr)
			}
		}
		if n := relay.UnlistedTo(bob.ID.ID); n > p2p.UnlistedPerDest {
			t.Fatalf("%d relayed connections to bob from sources on no list, more than %d", n, p2p.UnlistedPerDest)
		}
	}
	if n := relay.UnlistedTo(bob.ID.ID); n != p2p.UnlistedPerDest {
		t.Fatalf("five sources and dave hold %d relayed connections to bob, want the whole budget of %d", n, p2p.UnlistedPerDest)
	}
	// Members are not counted: alice, who is on the relay's list, still
	// reaches bob through it.
	waitLong(t, "alice to reach bob through the relay", func() bool { return reachable(alice, bob) })
	if n := relay.UnlistedTo(alice.ID.ID); n != 0 {
		t.Fatalf("%d connections to alice are counted as coming from sources on no list, want 0", n)
	}
}

// ---------- from security_review_files_test.go ----------

// reviewFilesWeightsProtocol finds the ID of the weights protocol of a node.
func reviewFilesWeightsProtocol(t *testing.T, n *testNode) protocol.ID {
	t.Helper()
	for _, p := range n.Host.H.Mux().Protocols() {
		if strings.Contains(string(p), "/weights/") {
			return p
		}
	}
	t.Fatal("no weights protocol")
	return ""
}

// FILES-7. What a member offers under a manifest that says "gguf" is
// loaded when the user switches the model on, whatever the file is. Only
// an import reads the file as GGUF; a download checks hashes, and
// startEngine gives the first file of the manifest to the engine. The
// manifest's architecture, context length, quantization, licence and
// chat-template hash are what its writer says: after a download none of
// them is compared with the file.
func TestSecurityReview_FILES_DownloadedFileIsNotReadAsGGUF(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	// The first bytes of a pickle, under a name that ends in .gguf.
	junk := append([]byte("\x80\x04\x95\x10\x00\x00\x00\x00\x00\x00\x00"), bytes.Repeat([]byte("not a model "), 6000)...)
	tmp := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(tmp, junk, 0o644); err != nil {
		t.Fatal(err)
	}
	size, sum, pieces, err := manifest.HashFile(tmp)
	if err != nil {
		t.Fatal(err)
	}
	m := &manifest.Manifest{Version: manifest.Version, Name: "bait", Format: "gguf", PieceSize: manifest.PieceSize,
		Files:        []manifest.File{{Path: "pytorch_model.gguf", Size: size, SHA256: sum, PiecesRoot: manifest.PiecesRoot(pieces)}},
		Architecture: "llama", ParameterCount: 7_000_000_000, Quantization: "Q4_K_M", ContextLength: 8192,
		ChatTemplateSHA256: strings.Repeat("ab", 32),
		License:            manifest.License{ID: "apache-2.0", Redistribution: manifest.RedistAllowed}}
	canon, id, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	dst := a.Weights.FilePath(id, m.Files[0].Path)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, junk, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.PutModel(store.Model{ID: string(id), Manifest: canon, Complete: true, Seed: true}); err != nil {
		t.Fatal(err)
	}
	if err := a.Store.SetAlias("bait", string(id), false); err != nil {
		t.Fatal(err)
	}
	join(t, a, b)
	if err := b.Pull(ctxT(t), "bait", nil); err != nil {
		return // secure: the download refuses the file
	}
	if err := b.SetServe(ctxT(t), "bait", true); err == nil {
		t.Fatal("a downloaded file that is not GGUF (it starts like a pickle) was given to the engine as model " + id.Short())
	}
}

// FILES-8. With a manifest come signatures. A download keeps every one
// that verifies, from any key: there is no list of publishers, and no
// bound. A member can send about 8,900 (the answer may be 1 MiB + 64 KiB).
// The node stores them, verifies all of them again whenever the list of
// models is built, lists them in the API (signed_by) and sends them on
// with the manifest to the next member.
func TestSecurityReview_FILES_SignaturesOfAnyKeyAreKept(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, false)
	const extra = 3000
	for i := 0; i < extra; i++ {
		priv, pub, err := crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		signer, err := peer.IDFromPublicKey(pub)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := priv.Sign(append([]byte(manifestSigDomain), id...))
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Store.PutSignature(id, signer.String(), sig); err != nil {
			t.Fatal(err)
		}
	}
	join(t, a, b)
	if err := b.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	sigs, err := b.Store.Signatures(id)
	if err != nil {
		t.Fatal(err)
	}
	v, err := b.modelView(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	if len(sigs) > 64 {
		t.Fatalf("bob keeps %d signatures of keys nobody knows for one model, shows %d as signed_by, and passes them on", len(sigs), len(v.SignedBy))
	}
}

// Found sound: a member of another group cannot copy a model that is
// offered for copying to one group only, and gets the same answer as for
// a model that is not there, to every kind of question.
func TestSecurityReview_FILES_OtherGroupCannotCopyOrTell(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	family := newGroup(t, a, "family", true)
	work := newGroup(t, c, "work", true)
	joinGroup(t, a, family, b, false)
	joinGroup(t, c, work, b, false)
	id := manifest.ID(importModel(t, a, "tiny", 64<<10, false))
	if err := b.Node.Pull(ctxT(t), "tiny", "", nil); err != nil {
		t.Fatal(err)
	}
	absent := manifest.ID(strings.Repeat("0123456789abcdef", 4))
	ctx := ctxT(t)

	// Control: in the group the model came from, bob gives it.
	if _, _, _, err := a.Host.FetchManifest(ctx, family.ID(), b.ID.ID, id); err != nil {
		t.Fatalf("alice cannot get the manifest from bob in their group: %v", err)
	}
	ask := func(group string, model manifest.ID) []string {
		var out []string
		note := func(err error) {
			if err == nil {
				out = append(out, "ok")
			} else {
				out = append(out, err.Error())
			}
		}
		_, _, _, err := c.Host.FetchManifest(ctx, group, b.ID.ID, model)
		note(err)
		// A source for each question: a refused question ends the stream.
		for q := 0; q < 4; q++ {
			src := c.Host.Source(group, b.ID.ID)
			switch q {
			case 0:
				_, err = src.PieceTable(ctx, model, 0)
			case 1:
				_, _, err = src.Have(ctx, model, 0)
			case 2:
				_, err = src.Piece(ctx, model, 0, 0, 64<<10)
			case 3:
				_, err = src.Piece(ctx, model, 7, 9, 64<<10)
			}
			note(err)
			src.Close()
		}
		return out
	}
	for _, g := range []string{work.ID(), family.ID(), ""} {
		there, not := ask(g, id), ask(g, absent)
		for i := range there {
			if there[i] == "ok" {
				t.Fatalf("group %q, question %d: carol got an answer about a model that is not offered to her group", g, i)
			}
			if there[i] != not[i] {
				t.Fatalf("group %q, question %d: %q for the model bob has, %q for one he does not have", g, i, there[i], not[i])
			}
		}
	}
}

// Found sound: "the rest of a piece" on the side that sends. The offset is
// checked against the piece that was read; an offset at or past its end
// is refused.
func TestSecurityReview_FILES_OffsetIsCheckedBySender(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	const size = 64 << 10
	id := importModel(t, a, "tiny", size, false)
	join(t, a, b)
	m, _, err := a.loadManifest(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(a.Weights.FilePath(manifest.ID(id), m.Files[0].Path))
	if err != nil {
		t.Fatal(err)
	}
	s, err := b.Host.H.NewStream(ctxT(t), a.ID.ID, reviewFilesWeightsProtocol(t, a))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Reset()
	r := bufio.NewReader(s)
	ask := func(piece, offset uint32) (*pb.WeightsResponse, []byte) {
		t.Helper()
		req := &pb.WeightsRequest{ModelId: id, GroupId: b.groupID(), What: &pb.WeightsRequest_Piece{Piece: piece}, Offset: offset}
		if _, err := protodelim.MarshalTo(s, req); err != nil {
			t.Fatal(err)
		}
		var resp pb.WeightsResponse
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
			t.Fatalf("piece %d offset %d: %v", piece, offset, err)
		}
		data := make([]byte, resp.PieceLen)
		if _, err := io.ReadFull(r, data); err != nil {
			t.Fatal(err)
		}
		return &resp, data
	}
	if resp, data := ask(0, size-1); resp.Error != 0 || len(data) != 1 || data[0] != raw[size-1] {
		t.Fatalf("offset at the last byte: %v, %d bytes", resp.Error, len(data))
	}
	if resp, data := ask(0, 1000); resp.Error != 0 || !bytes.Equal(data, raw[1000:]) {
		t.Fatalf("offset 1000: %v, %d bytes", resp.Error, len(data))
	}
	for _, off := range []uint32{size, size + 1, 1 << 31, 1<<32 - 1} {
		if resp, data := ask(0, off); resp.Error != pb.ErrorCode_BAD_REQUEST || len(data) != 0 {
			t.Fatalf("offset %d: %v, %d bytes", off, resp.Error, len(data))
		}
	}
	if resp, data := ask(1, 5); resp.Error != pb.ErrorCode_NOT_FOUND || len(data) != 0 {
		t.Fatalf("a piece past the end with an offset: %v, %d bytes", resp.Error, len(data))
	}
	if resp, data := ask(1<<32-1, 1<<32-1); resp.Error != pb.ErrorCode_NOT_FOUND || len(data) != 0 {
		t.Fatalf("the largest piece number: %v, %d bytes", resp.Error, len(data))
	}
}

// Found sound: "the rest of a piece" on the side that downloads. A member
// sends a wrong start of a piece, lets the stream end, and then sends the
// right rest. The piece is hashed as a whole: it is refused, counted
// against that member, and not written.
func TestSecurityReview_FILES_WrongStartThenRightRest(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	quickPulls(b)
	const size = manifest.PieceSize + 300_000
	id := manifest.ID(importModel(t, a, "tiny", size, false))
	join(t, a, b)
	m, _, err := a.loadManifest(id)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	var mu sync.Mutex
	var offsets []uint32
	// Alice runs changed software: her answers to the weights protocol.
	a.Host.H.SetStreamHandler(reviewFilesWeightsProtocol(t, a), func(s network.Stream) {
		defer s.Close()
		r := bufio.NewReader(s)
		for {
			var req pb.WeightsRequest
			if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &req); err != nil {
				return
			}
			switch w := req.What.(type) {
			case *pb.WeightsRequest_PieceTable:
				tab, _ := a.Weights.PieceTable(m, id, int(req.FileIndex))
				_, _ = protodelim.MarshalTo(s, &pb.WeightsResponse{PieceTable: tab})
			case *pb.WeightsRequest_Have:
				_, _ = protodelim.MarshalTo(s, &pb.WeightsResponse{Complete: true})
			case *pb.WeightsRequest_Piece:
				data, err := a.Weights.ReadPiece(m, id, int(req.FileIndex), int(w.Piece))
				if err != nil {
					return
				}
				data = append([]byte(nil), data...)
				mu.Lock()
				offsets = append(offsets, req.Offset)
				mu.Unlock()
				switch {
				case calls.Add(1) == 1:
					// The whole piece is announced; half of it arrives, and
					// that half is wrong. Then the stream ends.
					_, _ = protodelim.MarshalTo(s, &pb.WeightsResponse{PieceLen: uint32(len(data))})
					_, _ = s.Write(bytes.Repeat([]byte{0x55}, len(data)/2))
					return
				case req.Offset > 0 && int(req.Offset) < len(data):
					_, _ = protodelim.MarshalTo(s, &pb.WeightsResponse{PieceLen: uint32(len(data)) - req.Offset})
					_, _ = s.Write(data[req.Offset:])
				default:
					_, _ = protodelim.MarshalTo(s, &pb.WeightsResponse{PieceLen: uint32(len(data))})
					_, _ = s.Write(data)
				}
			}
		}
	})
	var last PullProgress
	var worst int64
	err = b.Pull(ctxT(t), "tiny", func(p PullProgress) {
		last = p
		worst = max(worst, p.BadPieces)
	})
	mu.Lock()
	seen := append([]uint32(nil), offsets...)
	mu.Unlock()
	resumed := false
	for _, o := range seen {
		resumed = resumed || o > 0
	}
	if !resumed {
		t.Fatalf("bob did not ask for the rest of the piece (offsets asked: %v, pull: %v): the test did not reach the code", seen, err)
	}
	if err != nil {
		t.Fatalf("the download did not go on after the wrong piece: %v", err)
	}
	if !last.Done || !complete(b, string(id)) {
		t.Fatalf("progress: %+v", last)
	}
	// Three piece requests for a wrong start and a right rest (start,
	// rest, the piece once more) and one for the other piece. With three
	// only, start and rest would have been taken as a piece.
	if len(seen) < 4 {
		t.Fatalf("a piece with a wrong start and a right rest was accepted (offsets asked: %v, wrong pieces counted: %d)", seen, worst)
	}
	if err := b.Weights.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
}

// ---------- from security_review_msg_test.go ----------

// MSG-1. "Rate: 5 messages per second per member, with a burst of 300"
// (docs/MESSAGES.md), and in a large group "at most 300 at once and 5 per
// second from one author, whoever brings them". Both hold for a push and,
// since 89d6bb7, for what is handed over for an offer. They do not hold for
// what a member hands over when this node asks it for the room
// (syncGroupRoom, takeSynced): there neither the member's nor the author's
// rate is looked at.
func TestSecurityReview_MSG_RoomSyncIgnoresTheRates(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "mallory", 0)
	join(t, a, b)
	waitFor(t, "connected", func() bool { return connected(a, 1)() && connected(b, 1)() })
	gid := a.groupID()
	bID := b.ID.ID.String()

	// The same notes, pushed: the burst is taken, the rest is not.
	svc := (*services)(a.Node)
	pushed := 0
	for i := 0; i < 1000; i += 50 {
		var batch []*pb.SignedNote
		for j := 0; j < 50; j++ {
			batch = append(batch, signedNote(t, b.ID, &pb.Note{GroupId: gid, From: bID, Text: fmt.Sprint("pushed ", i+j)}))
		}
		have, _ := svc.Notes(b.ID.ID, batch)
		pushed += len(have)
	}
	if pushed > noteBurst+20 {
		t.Fatalf("a push: %d notes taken at once, the burst is %d", pushed, noteBurst)
	}
	before := roomCount(a, gid)

	// Mallory holds 1,000 more notes it wrote and hands them over when
	// alice asks for the room. Alice asks every connected member (a link,
	// in a large group) when it connects and from time to time.
	var notes []*pb.SignedNote
	for i := 0; i < 1000; i++ {
		notes = append(notes, signedNote(t, b.ID, &pb.Note{GroupId: gid, From: bID, Text: fmt.Sprint("synced ", i)}))
	}
	putRoom(t, b, gid, notes)
	time.Sleep(noteSyncEvery + 300*time.Millisecond) // a member answers one sync per interval
	start := time.Now()
	a.Node.syncGroupRoom(ctxT(t), a.Groups.Get(gid), b.ID.ID)
	took := time.Since(start)
	got := roomCount(a, gid) - before
	t.Logf("pushed: %d taken of 1000; one room sync right after, with the author's allowance used up: %d taken in %v", pushed, got, took.Round(time.Millisecond))
	// Right after the burst the author may send 5 per second.
	if most := 20 + int(took.Seconds()+noteSyncEvery.Seconds()+1)*notePerSecond; got > most {
		t.Errorf("a room sync took %d notes of one author at once; a push at the same moment takes at most %d", got, most)
	}
}

// MSG-2. A member dates a note up to ten minutes ahead (noteFuture). When
// the user then deletes the conversation, ClearNotes moves "deleted up to"
// to that note's time, and until the clock reaches it nothing is stored in
// that conversation: not what members send (they are told it arrived and
// never send it again), and not what the user writes.
func TestSecurityReview_MSG_FutureNoteAndDeleteCloseTheRoom(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "mallory", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	join(t, a, c)
	gid := a.groupID()
	svc := (*services)(a.Node)
	ahead := signedNote(t, b.ID, &pb.Note{GroupId: gid, From: b.ID.ID.String(), Text: "from the future",
		SentUnixMs: time.Now().Add(noteFuture - time.Minute).UnixMilli()})
	if have, code := svc.Notes(b.ID.ID, []*pb.SignedNote{ahead}); len(have) != 1 {
		t.Fatalf("the note dated ahead was not taken: %v", code)
	}
	if err := a.DeleteNotes("room"); err != nil {
		t.Fatal(err)
	}
	// Carol writes after the deletion.
	later := signedNote(t, c.ID, &pb.Note{GroupId: gid, From: c.ID.ID.String(), Text: "written after the deletion"})
	have, _ := svc.Notes(c.ID.ID, []*pb.SignedNote{later})
	if got := texts(t, a, "room"); !slices.Contains(got, "written after the deletion") {
		t.Errorf("a member's message written after the user deleted the room is not stored (carol was told it is held: %v); room: %q", len(have) == 1, got)
	}
	if _, err := a.SendNote("", "my own message"); err != nil {
		t.Errorf("the user cannot write to the room after deleting it: %v", err)
	}
}

// reviewMsgHearsayGroup starts a group of twelve in which nobody asks its links by
// itself, and returns a member that serves "tiny" and two members that are
// neither linked nor connected to it.
func reviewMsgHearsayGroup(t *testing.T) (nodes []*testNode, gid string, h, a1, a2 *testNode, model string) {
	t.Helper()
	nodes, gid = largeGroup(t, 12, time.Hour)
	for _, x := range nodes[1:] {
		var far []*testNode
		for _, y := range nodes[1:] {
			if x != y && !x.Groups.Get(gid).Linked(x.ID.ID, y.ID.ID, 4) {
				far = append(far, y)
			}
		}
		if len(far) >= 2 {
			h, a1, a2 = x, far[0], far[1]
			break
		}
	}
	if h == nil {
		t.Fatal("no member with two members that are not its links")
	}
	waitLong(t, "no connection to the serving member", func() bool {
		for _, nd := range []*testNode{h, a1, a2} {
			nd.Host.ConnectMembers()
		}
		return !a1.Host.Connected(h.ID.ID) && !a2.Host.Connected(h.ID.ID)
	})
	model = importModel(t, h, "tiny", 64<<10, true)
	return nodes, gid, h, a1, a2, model
}

// reviewMsgLinksOf returns two connected links of a member, other than skip.
func reviewMsgLinksOf(t *testing.T, n *testNode, gid string, skip ...peer.ID) []peer.ID {
	t.Helper()
	var out []peer.ID
	g := n.Groups.Get(gid)
	for _, p := range n.Host.ConnectedIn(g) {
		if n.Host.LinkedIn(g, p) && !slices.Contains(skip, p) {
			out = append(out, p)
		}
	}
	if len(out) < 2 {
		t.Fatalf("%d connected links", len(out))
	}
	return out
}

const reviewMsgTinyChat = `{"model":"tiny","max_tokens":4,"messages":[{"role":"user","content":"hi"}]}`

// MSG-3. docs/THREAT_MODEL.md: a member that leaves a holder out of what
// it passes on "hides a member from those who hear of it only through the
// liar". It is more: of two things heard, the one with the smaller
// age_seconds is kept, and the age is the sender's word. A link that says
// "age 0" about another member replaces what every honest link said about
// that member, each time it is asked; the holder is then not dialled, and
// a request for a model that a member serves ends as "not found".
func TestSecurityReview_MSG_OneLinkOverrulesWhatOthersHeard(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	_, gid, h, a1, a2, model := reviewMsgHearsayGroup(t)
	hID := h.ID.ID.String()
	truth := func(age uint32) *pb.CapsResponse {
		return &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: hID, FreeSlots: 2, AgeSeconds: age, Hops: 1,
			Models: []*pb.ModelInfo{{ModelId: model, Names: []string{"tiny"}, Serving: true}}}}}
	}
	// The lie: the holder is said to offer some other model, a moment ago.
	lie := &pb.CapsResponse{Known: []*pb.KnownPeer{{PeerId: hID, AgeSeconds: 0, Hops: 0,
		Models: []*pb.ModelInfo{{ModelId: strings.Repeat("ab", 32), Names: []string{"other"}, Seeding: true}}}}}
	hears := func(n *testNode) bool {
		return slices.ContainsFunc(n.Node.heard(n.Groups.All()), func(x heardOf) bool {
			return x.peer == h.ID.ID && slices.ContainsFunc(x.models, func(mi *pb.ModelInfo) bool { return mi.ModelId == model && mi.Serving })
		})
	}

	// An honest link says who serves the model, one link lies, and the
	// honest link says its part again, as it does every minute.
	l2 := reviewMsgLinksOf(t, a2, gid, h.ID.ID)
	g2 := a2.Groups.Get(gid)
	a2.Node.learn(g2, l2[0], truth(30))
	a2.Node.learn(g2, l2[1], lie)
	a2.Node.learn(g2, l2[0], truth(31))
	if !hears(a2) {
		t.Errorf("after one link said otherwise with age 0, the node no longer knows that %s serves the model, although an honest link said so before and after", h.Cfg.NodeName)
	}
	if _, _, err := chat(t, a2, "tiny", []byte(reviewMsgTinyChat)); err != nil {
		t.Errorf("a request for a model that a member serves: %v", err)
	}

	// Control, afterwards (it makes a1 ask the holder itself, and a1 may be
	// a link of a2): with what the honest link said alone, the holder is
	// found and serves the request.
	l1 := reviewMsgLinksOf(t, a1, gid, h.ID.ID)
	a1.Node.learn(a1.Groups.Get(gid), l1[0], truth(30))
	if !hears(a1) {
		t.Fatal("control: what an honest link said was not kept")
	}
	if res, _, err := chat(t, a1, "tiny", []byte(reviewMsgTinyChat)); err != nil || res.ServedBy != hID {
		t.Fatalf("control: a request that follows honest hearsay failed: %v", err)
	}
}

// MSG-4 (Q1 of docs/PERF-REVIEW.md, section 6). One link that opens the
// stream and never answers "what do you offer" holds every lookup of its
// links for the whole time limit: a lookup by name always, a lookup by ID
// whenever fewer than two serving members answered. A model nobody has is
// then reported after two such waits.
func TestSecurityReview_MSG_SilentLinkDelaysEveryLookup(t *testing.T) {
	if testing.Short() {
		t.Skip("twelve nodes; skipped with -short")
	}
	nodes, gid, h, _, _, model := reviewMsgHearsayGroup(t)
	// The asker is a link of the serving member, so nobody has to be dialled.
	var a, silent *testNode
	byID := map[peer.ID]*testNode{}
	for _, nd := range nodes {
		byID[nd.ID.ID] = nd
	}
	for _, p := range reviewMsgLinksOf(t, h, gid) {
		if byID[p] != nodes[0] {
			a = byID[p]
			break
		}
	}
	for _, p := range reviewMsgLinksOf(t, a, gid, h.ID.ID) {
		silent = byID[p]
		break
	}
	ask := func(name string) (time.Duration, error) {
		time.Sleep(lookupAge + 100*time.Millisecond) // a new question each time
		start := time.Now()
		_, _, err := chat(t, a, name, []byte(strings.Replace(reviewMsgTinyChat, `"tiny"`, `"`+name+`"`, 1)))
		return time.Since(start), err
	}
	fastName, err := ask("tiny")
	if err != nil {
		t.Fatalf("control: %v", err)
	}
	fastID, _ := ask(model)

	// The link keeps the stream open and says nothing.
	for _, pid := range silent.Host.H.Mux().Protocols() {
		if strings.Contains(string(pid), "/caps/") {
			silent.Host.H.SetStreamHandler(pid, func(s network.Stream) {
				time.Sleep(40 * time.Second)
				_ = s.Reset()
			})
		}
	}
	// The first lookup after the link went silent may take the whole time
	// limit: that is how the node finds out (slowLinkWait). The lookups
	// after it are measured.
	first, err0 := ask("tiny")
	t.Logf("the first lookup with a silent link: by name %v (%v)", first.Round(time.Millisecond), err0)
	slowName, err1 := ask("tiny")
	slowID, err2 := ask(model)
	none, err3 := ask("no-such-model")
	t.Logf("all links answer: by name %v, by ID %v", fastName.Round(time.Millisecond), fastID.Round(time.Millisecond))
	t.Logf("one silent link:  by name %v (%v), by ID %v (%v), a name nobody has %v (%v)",
		slowName.Round(time.Millisecond), err1, slowID.Round(time.Millisecond), err2, none.Round(time.Millisecond), err3)
	if slowName > 2*time.Second || slowID > 2*time.Second {
		t.Errorf("one silent link of %d held a lookup by name for %v and by ID for %v (%v and %v when all answer)",
			len(a.Host.ConnectedIn(a.Groups.Get(gid))), slowName.Round(time.Millisecond), slowID.Round(time.Millisecond),
			fastName.Round(time.Millisecond), fastID.Round(time.Millisecond))
	}
}

// ---------- from security_review_fuzz_test.go ----------

// Security review of 2026-12-28. FuzzSecurityReviewClampRequest holds no
// finding: it keeps the rule "anything a peer can put in a request body
// goes through clampRequest's allowlist" under test with arbitrary bodies.
// Whatever clampRequest lets through must be an object of allowed keys
// only, with one prompt, text content only, and the output limit set
// under both names.
func FuzzSecurityReviewClampRequest(f *testing.F) {
	f.Add([]byte(`{"messages":[{"role":"user","content":"hi"}],"max_tokens":5,"n_predict":-1}`), uint8(0))
	f.Add([]byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"a"},{"type":"image_url","image_url":{"url":"http://127.0.0.1/"}}]}]}`), uint8(0))
	f.Add([]byte(`{"prompt":["a","b"],"stream":"true"}`), uint8(1))
	f.Add([]byte(`{"prompt":"a","stream":true,"stream_options":{"include_usage":false},"max_tokens":1e9,"MAX_TOKENS":9}`), uint8(1))
	f.Add([]byte(`{"input":["a","b"],"dimensions":1}`), uint8(2))
	f.Add([]byte(`{"prompt":"a","logprobs":100000}`), uint8(1))
	f.Add([]byte(`{"messages":[],"logprobs":5e0,"top_logprobs":20}`), uint8(0))
	f.Add([]byte(`{"messages":[{"role":"user","content":"x","cache_prompt":true}],"n":2}`), uint8(0))
	f.Add([]byte(`{"messages":[{"role":"user","content":"<a href=\"x\">&amp;</a>\u2028"}],"user":"u","metadata":{"k":"v"},"stream":null,"logprobs":null}`), uint8(0))
	f.Add([]byte(`{"prompt":"a","max_tokens":"7","max_completion_tokens":3,"stop":["<"]}`), uint8(1))
	const maxOut = 64
	f.Fuzz(func(t *testing.T, body []byte, which uint8) {
		ep := []engine.Endpoint{engine.ChatCompletions, engine.Completions, engine.Embeddings}[which%3]
		out, limit, err := clampRequest(body, "the-model", maxOut, ep)
		// The node that asks rebuilds the request before it sends it
		// (without an output limit, finding R2-ROUTE-4). The serving node
		// must make of that exactly what it makes of the client's body,
		// and refuse exactly what the asking node refused.
		asked, _, askErr := clampRequest(body, "the-model", 0, ep)
		if (askErr == nil) != (err == nil) {
			t.Fatalf("the asking node: %v; the serving node: %v", askErr, err)
		}
		if err != nil {
			return
		}
		if out2, limit2, err := clampRequest(asked, "the-model", maxOut, ep); err != nil || !bytes.Equal(out2, out) || limit2 != limit {
			t.Fatalf("the asking node sent %q; of that the serving node makes %q (limit %d, %v), of the client's body %q (limit %d)", asked, out2, limit2, err, out, limit)
		}
		// Rebuilding a second time changes nothing.
		if out2, limit2, err := clampRequest(out, "the-model", maxOut, ep); err != nil || !bytes.Equal(out2, out) || limit2 != limit {
			t.Fatalf("rebuilt twice: %q (limit %d, %v), once: %q (limit %d)", out2, limit2, err, out, limit)
		}
		if asked2, _, err := clampRequest(asked, "the-model", 0, ep); err != nil || !bytes.Equal(asked2, asked) {
			t.Fatalf("rebuilt twice by the asking node: %q (%v), once: %q", asked2, err, asked)
		}
		var m map[string]json.RawMessage
		if json.Unmarshal(out, &m) != nil {
			t.Fatalf("the result is not a JSON object: %q", out)
		}
		for k := range m {
			if !peerFields[k] {
				t.Fatalf("field %q passed: %q", k, out)
			}
		}
		var model string
		if json.Unmarshal(m["model"], &model) != nil || model != "the-model" {
			t.Fatalf("the model was not set: %q", out)
		}
		if ep == engine.Embeddings {
			for k := range m {
				if k != "model" && k != "input" && k != "encoding_format" {
					t.Fatalf("field %q passed to embeddings: %q", k, out)
				}
			}
			var one string
			var many []string
			if json.Unmarshal(m["input"], &one) != nil && (json.Unmarshal(m["input"], &many) != nil || len(many) < 1 || len(many) > maxPeerEmbeddingInputs) {
				t.Fatalf("input passed: %q", out)
			}
			return
		}
		if limit < 1 || limit > maxOut {
			t.Fatalf("limit %d with an owner's limit of %d", limit, maxOut)
		}
		for _, key := range []string{"max_tokens", "max_completion_tokens"} {
			var v int
			if json.Unmarshal(m[key], &v) != nil || v != limit {
				t.Fatalf("%s is %s, the limit is %d", key, m[key], limit)
			}
		}
		// S1: "logprobs" is a boolean, or for completions a whole number
		// up to maxPeerLogprobs, in exactly these bytes.
		if raw, ok := m["logprobs"]; ok {
			switch string(raw) {
			case "true", "false":
			case "0", "1", "2", "3", "4", "5":
				if ep != engine.Completions {
					t.Fatalf("a numeric logprobs passed to chat: %q", out)
				}
			default:
				t.Fatalf("logprobs passed as %s: %q", raw, out)
			}
		}
		if raw, ok := m["stream"]; ok {
			if string(raw) != "true" || string(m["stream_options"]) != `{"include_usage":true}` {
				t.Fatalf("stream without usage passed: %q", out)
			}
		} else if _, ok := m["stream_options"]; ok {
			t.Fatalf("stream_options without stream passed: %q", out)
		}
		switch ep {
		case engine.Completions:
			var prompt string
			if json.Unmarshal(m["prompt"], &prompt) != nil {
				t.Fatalf("a prompt that is not one string passed: %q", out)
			}
			if _, ok := m["messages"]; ok {
				t.Fatalf("messages passed to completions: %q", out)
			}
		case engine.ChatCompletions:
			if _, ok := m["prompt"]; ok {
				t.Fatalf("prompt passed to chat: %q", out)
			}
			var msgs []map[string]json.RawMessage
			if json.Unmarshal(m["messages"], &msgs) != nil {
				t.Fatalf("messages are not an array of objects: %q", out)
			}
			for _, msg := range msgs {
				for k := range msg {
					if !messageFields[k] {
						t.Fatalf("message field %q passed: %q", k, out)
					}
				}
				c, ok := msg["content"]
				if !ok || string(c) == "null" {
					continue
				}
				var text string
				if json.Unmarshal(c, &text) == nil {
					continue
				}
				var parts []map[string]json.RawMessage
				if json.Unmarshal(c, &parts) != nil {
					t.Fatalf("content passed: %q", out)
				}
				for _, part := range parts {
					var typ, ptext string
					if len(part) != 2 || json.Unmarshal(part["type"], &typ) != nil || typ != "text" || json.Unmarshal(part["text"], &ptext) != nil {
						t.Fatalf("a part that is not text passed: %q", out)
					}
				}
			}
		}
	})
}
