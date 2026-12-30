package node

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Second security review, area ROUTE (inference, engine, limits).

// rev2RouteEngine is an engine whose answers the test chooses.
type rev2RouteEngine struct {
	slots int
	cache bool
	do    func(ctx context.Context, ep engine.Endpoint, body []byte) (*engine.Response, error)
}

func (e *rev2RouteEngine) Start(context.Context) error  { return nil }
func (e *rev2RouteEngine) Stop() error                  { return nil }
func (e *rev2RouteEngine) Health(context.Context) error { return nil }
func (e *rev2RouteEngine) Capabilities() engine.Caps {
	return engine.Caps{Name: "fake", Version: "1", Slots: e.slots, Context: 4096, PromptCache: e.cache}
}
func (e *rev2RouteEngine) Do(ctx context.Context, ep engine.Endpoint, body []byte) (*engine.Response, error) {
	return e.do(ctx, ep, body)
}

// R2-ROUTE-1 (S8 is reduced, not closed). This is the proof of S8 as it
// was written by the first review, without the two lines the fix added to
// its setup (the silent member does not repeat "accepted"; bob waits 2 s
// for a sign instead of 45 s). The member here is a whole node of this
// build whose engine never answers: it says "accepted" at once and again
// every 20 seconds, as ADR 0012 asks, and so bob waits for it up to
// p2p.headWait (10 minutes) although alice is free. A member with changed
// software gets the same by sending the frame; an honest member whose
// engine hangs does it without meaning to.
func TestSecurityReview2_Route_MemberThatSaysAcceptedStallsARequest(t *testing.T) {
	a := newNode(t, "alice", 0)
	silent := newNode(t, "silent", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, silent)
	join(t, a, b)
	if err := silent.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	var taken atomic.Int64
	silent.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
		return &rev2RouteEngine{slots: 2, do: func(ctx context.Context, _ engine.Endpoint, _ []byte) (*engine.Response, error) {
			taken.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
	}
	if err := silent.SetServe(ctxT(t), "tiny", true); err != nil {
		t.Fatal(err)
	}
	silent.noteSpeed(manifest.ID(id), 200) // its own claim; it is asked first
	waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := time.Now()
	res, err := b.Route(ctx, RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)})
	if err != nil {
		t.Fatalf("after %s bob has no answer (%v), though alice is free: the member took the request %d time(s), said \"accepted\" and is waited for",
			time.Since(start).Round(time.Second), err, taken.Load())
	}
	res.Body.Close()
	if res.ServedBy != a.ID.ID.String() {
		t.Fatalf("served by %s", hostLabel(res.ServedBy))
	}
}

// R2-ROUTE-2 (section 4: "an inference stream has no total time limit").
// A slot is held until the last frame of the answer was written, and each
// frame of 32 kB has 30 seconds of its own. A member that reads its
// answer slowly keeps the slot long after the engine has finished: here
// the engine answers at once with 2 MiB (an answer with "top_logprobs":20
// has about 2 kB for each token) and the member reads one frame every two
// seconds. With the default limits a node has one slot for members.
func TestSecurityReview2_Route_SlowReaderHoldsTheSlot(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	var engineDone atomic.Int64
	answer, _ := json.Marshal(map[string]any{"id": "x", "object": "chat.completion",
		"choices": []any{map[string]any{"index": 0, "finish_reason": "length", "message": map[string]any{"role": "assistant", "content": strings.Repeat("word ", (2<<20)/5)}}},
		"usage":   map[string]any{"prompt_tokens": 5, "completion_tokens": 64, "total_tokens": 69}})
	a.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
		return &rev2RouteEngine{slots: 2, do: func(context.Context, engine.Endpoint, []byte) (*engine.Response, error) {
			engineDone.Store(time.Now().UnixNano())
			return &engine.Response{Status: 200, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(string(answer)))}, nil
		}}
	}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	join(t, a, c)

	s, err := b.Host.H.NewStream(ctxT(t), a.ID.ID, reviewP2PPID(a, "infer"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Reset()
	start := time.Now()
	if _, err := protodelim.MarshalTo(s, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: a.groupID(),
		Body: []byte(`{"model":"x","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`)}); err != nil {
		t.Fatal(err)
	}
	rd := bufio.NewReaderSize(s, 4<<10)
	got, frames := 0, 0
	const watch = 40 * time.Second
	for time.Since(start) < watch {
		var f pb.InferFrame
		_ = s.SetReadDeadline(time.Now().Add(20 * time.Second))
		if err := (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(rd, &f); err != nil {
			t.Fatalf("after %s and %d bytes: %v", time.Since(start).Round(time.Second), got, err)
		}
		if f.GetDone() != nil || f.GetError() != nil {
			t.Fatalf("the answer ended after %s: %v", time.Since(start).Round(time.Second), f.GetError())
		}
		if d := f.GetData(); d != nil {
			got += len(d)
			frames++
			time.Sleep(2 * time.Second)
		}
	}
	if engineDone.Load() == 0 {
		t.Fatal("the engine was not asked")
	}
	engineTook := time.Unix(0, engineDone.Load()).Sub(start)
	_, remote := a.Limits.Active(id)
	// Carol, another member, asks meanwhile.
	_, cerr := c.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Policy: PolicyGroup,
		Body: []byte(`{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)})
	if remote != 0 {
		t.Fatalf("the engine had answered after %s; %s later bob has read %d of %d bytes and still holds %d slot; carol is told: %v. "+
			"At one frame of 32 kB every 29 s an answer of 8 MiB holds the slot for about two hours",
			engineTook.Round(time.Millisecond), watch, got, len(answer), remote, cerr)
	}
}

// R2-ROUTE-4 (section 4: "the requester sends its client's whole request
// body to the serving member"). What the client sent goes to the member
// as it came, also what the member's own allowlist drops and what it
// refuses: a "user" name, "metadata", a picture. The member has it before
// it refuses.
func TestSecurityReview2_Route_WholeBodyGoesToTheMember(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	// The serving member's side of the wire: the request as it arrives.
	got := make(chan []byte, 4)
	a.Host.H.SetStreamHandler(reviewP2PPID(a, "infer"), func(s network.Stream) {
		defer s.Reset()
		_ = s.SetReadDeadline(time.Now().Add(10 * time.Second))
		var req pb.InferRequest
		if (protodelim.UnmarshalOptions{MaxSize: 8 << 20}).UnmarshalFrom(bufio.NewReader(s), &req) == nil {
			got <- req.Body
		}
	})
	body := `{"model":"x","max_tokens":2,"user":"mary@example.org","metadata":{"ticket":"4711"},` +
		`"messages":[{"role":"user","content":[{"type":"text","text":"hi"},{"type":"image_url","image_url":{"url":"data:image/png;base64,UElDVFVSRQ=="}}]}]}`
	res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(body)})
	if err == nil {
		res.Body.Close()
	}
	select {
	case sent := <-got:
		var leaked []string
		for _, s := range []string{"mary@example.org", "4711", "UElDVFVSRQ=="} {
			if strings.Contains(string(sent), s) {
				leaked = append(leaked, s)
			}
		}
		if len(leaked) > 0 {
			t.Fatalf("the member was sent %v of the client's request; its answer to bob: %v", leaked, err)
		}
	case <-time.After(5 * time.Second):
		// Changed with the fix: a request with a picture is now refused
		// by bob's own node, as the member would refuse it, and is not
		// sent at all. That nothing arrived is then what is wanted.
		if err != nil && strings.Contains(err.Error(), "only text content is accepted") && strings.Contains(err.Error(), "not sent") {
			return
		}
		t.Fatal("the member was not asked")
	}
}

// rev2RouteLlamaServer starts a llama-server of the test's own on a free
// loopback port, the way an owner would who runs one beside the node and
// names it as engine kind "openai".
func rev2RouteLlamaServer(t *testing.T) (baseURL, key string) {
	t.Helper()
	gguf := os.Getenv("PIEDPEER_TEST_GGUF")
	if gguf == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; this proof needs a real llama-server and model")
	}
	bin, err := exec.LookPath("llama-server")
	if err != nil {
		t.Skip("llama-server is not on PATH")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	key = "rev2-route-test-key"
	cmd := exec.Command(bin, "-m", gguf, "--host", "127.0.0.1", "--port", strconv.Itoa(port), "--no-webui", "--offline", "-np", "2", "-a", "upstream")
	cmd.Env = append(os.Environ(), "LLAMA_API_KEY="+key)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })
	baseURL = "http://127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(60 * time.Second)
	for {
		resp, err := http.Get(baseURL + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return baseURL, key
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("llama-server did not become ready")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// R2-ROUTE-5 (S2 is not closed for engine kind "openai"). The rule of
// promptcache.go applies only to an engine that says it knows
// "cache_prompt" and "id_slot" (engine.Caps.PromptCache); the engine of
// kind "openai" (node.go, defaultEngine) does not say so, whatever server
// is behind its URL. Here that server is a llama-server: the proof of S2
// holds as before, only the member is no longer sent the number and has
// to take the time instead. The number is read here from the engine's own
// answer, on the serving node.
func TestSecurityReview2_Route_PromptCacheWithEngineKindOpenAI(t *testing.T) {
	a := newNode(t, "alice", 0)
	victim := newNode(t, "victim", 0)
	spy := newNode(t, "spy", 0)
	base, key := rev2RouteLlamaServer(t)
	// Changed with the fix, in the setup only. The proof built the engine
	// of kind "openai" by hand (NewEngine below) on a node whose config
	// said kind "fake". The fix goes by the config, as the node does when
	// it builds its engine itself (defaultEngine), so the config now says
	// what the owner of such an engine has in it. The owner's statement
	// engine.upstream_keeps_no_prompts is left at its default, false:
	// with a llama-server behind the URL it would be untrue.
	a.Node.Cfg.Engine.Kind = "openai"
	var mu sync.Mutex
	var seen []int
	var sentCache atomic.Int64
	a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, _ string) engine.Engine {
		// As defaultEngine builds kind "openai".
		return &fixReqEngine{
			Engine: &engine.HTTP{BaseURL: base + "/v1", APIKey: key, UpstreamModel: "upstream",
				Caps: engine.Caps{Name: "openai-compatible", Slots: 2, Context: int(m.ContextLength), Features: []string{"streaming"}}},
			sent: func(body []byte) {
				if strings.Contains(string(body), "cache_prompt") || strings.Contains(string(body), "id_slot") {
					sentCache.Add(1)
				}
			},
			answered: func(answer []byte) {
				var r struct {
					Timings *struct {
						CacheN int `json:"cache_n"`
					} `json:"timings"`
				}
				k := -1
				if json.Unmarshal(answer, &r) == nil && r.Timings != nil {
					k = r.Timings.CacheN
				}
				mu.Lock()
				seen = append(seen, k)
				mu.Unlock()
			}}
	}
	id := importModel(t, a, "tiny", 64<<10, true)
	g1 := newGroup(t, a, "one", true)
	g2 := newGroup(t, a, "two", true)
	joinGroup(t, a, g1, victim, false)
	joinGroup(t, a, g2, spy, false)

	secret := strings.Repeat("The project is called BLUE HERON and it starts on March 9. ", 6)
	other := "A text about cooking pasta with tomato sauce and basil, and a long walk in the hills behind the village."
	other2 := "Notes on repairing a bicycle: the chain, the brakes, the tyres and the saddle, in that order, with tools."
	guess := secret[:200] + " and now something else entirely"
	ask := func(n *testNode, system string) (cacheN int, took time.Duration) {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"model": "x", "max_tokens": 1, "messages": []map[string]string{
			{"role": "system", "content": system}, {"role": "user", "content": "hello"}}})
		start := time.Now()
		// Changed with the fix: alice no longer offers this engine to
		// members (and refuses a request sent all the same, which
		// TestFix3ReqUpstreamEngineIsSharedOnlyOnTheOwnersWord shows),
		// so the member's node finds no host. That is taken here as
		// "nothing of anybody's prompt was used" (-1); the engine must
		// then not have been asked. Any other failure fails the test as
		// before (it was reviewRouteDo, which is written out here).
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		res, err := n.Route(ctx, RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: body})
		var noHost *RouteError
		if errors.As(err, &noHost) && noHost.Code == "no_host_available" {
			mu.Lock()
			defer mu.Unlock()
			if len(seen) != 0 {
				t.Fatalf("%s was refused, but the engine was asked %d time(s)", n.Cfg.NodeName, len(seen))
			}
			return -1, time.Since(start)
		}
		if err != nil {
			t.Fatalf("%s: %v", n.Cfg.NodeName, err)
		}
		if _, err := io.ReadAll(res.Body); err != nil {
			t.Fatalf("%s: reading the answer: %v", n.Cfg.NodeName, err)
		}
		res.Body.Close()
		took = time.Since(start)
		if res.ServedBy != a.ID.ID.String() || res.Status != 200 {
			t.Fatalf("%s: served by %s, status %d", n.Cfg.NodeName, res.ServedBy, res.Status)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 1 || seen[0] < 0 {
			t.Fatalf("the engine reported %v for one request", seen)
		}
		cacheN, seen = seen[0], nil
		return cacheN, took
	}
	ask(spy, other2)
	common, _ := ask(spy, other)
	ask(victim, secret)
	n, _ := ask(spy, guess)
	if sentCache.Load() == 0 && n > common+2 {
		t.Fatalf("engine kind \"openai\" with a llama-server behind it: no request carried \"cache_prompt\" or \"id_slot\"; "+
			"the spy's guess, right after the victim's request in another group, used %d tokens of the victim's work "+
			"(two unrelated prompts of the spy: %d)", n, common)
	}
}
