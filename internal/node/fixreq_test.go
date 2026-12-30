package node

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Tests added with the fixes of the security review of 2026-12-28 for
// requests and inference between members (S1, S2, S8, S19, S20).

// S2, first part. The engine's answer says how much of the prompt it had
// already computed ("timings.cache_n", "usage.prompt_tokens_details"). A
// member is sent the answer without these; the three token counts stay,
// and the serving node's accounting is what it was.
func TestPeerAnswersCarryNoCacheFigures(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	a.fake(id).CacheFigures.Store(true)

	// The speed the engine reports in "timings" still reaches the serving
	// node, which reads the answer before it is rewritten.
	reviewRouteDo(t, b, engine.ChatCompletions, id, `{"model":"x","max_tokens":40,"messages":[{"role":"user","content":"hi"}]}`)
	// (The serving node notes it after the last frame is sent.)
	waitFor(t, "alice to note the engine's speed of 100", func() bool { return a.speed(manifest.ID(id)) == 100 })
	for _, c := range []struct {
		name string
		ep   engine.Endpoint
		body string
	}{
		{"chat", engine.ChatCompletions, `{"model":"x","max_tokens":40,"messages":[{"role":"user","content":"hi"}]}`},
		{"chat, streamed", engine.ChatCompletions, `{"model":"x","max_tokens":40,"stream":true,"messages":[{"role":"user","content":"hi"}]}`},
		{"completion", engine.Completions, `{"model":"x","max_tokens":40,"prompt":"hi"}`},
		{"completion, streamed", engine.Completions, `{"model":"x","max_tokens":40,"stream":true,"prompt":"hi"}`},
	} {
		// The owner's own request: the engine's answer as it is.
		_, own := reviewRouteDo(t, a, c.ep, id, c.body)
		if !strings.Contains(string(own), `"cache_n"`) || !strings.Contains(string(own), `"cached_tokens"`) {
			t.Fatalf("%s: the fake engine did not add the figures: %s", c.name, own)
		}
		servedBefore, _ := a.Store.ServedTokensToday(a.groupID(), b.ID.ID.String())
		res, out := reviewRouteDo(t, b, c.ep, id, c.body)
		if res.ServedBy != a.ID.ID.String() || res.Status != 200 {
			t.Fatalf("%s: served by %s with status %d", c.name, res.ServedBy, res.Status)
		}
		for _, word := range []string{"timings", "cache_n", "cached_tokens", "prompt_tokens_details", "predicted_per_second"} {
			if strings.Contains(string(out), word) {
				t.Errorf("%s: the answer to a member holds %q: %s", c.name, word, out)
			}
		}
		// The text and the three counts arrive.
		if !strings.Contains(string(out), "tok39") {
			t.Errorf("%s: the text is not whole: %s", c.name, out)
		}
		last := out
		if strings.Contains(c.body, `"stream"`) {
			if !strings.HasSuffix(string(out), "data: [DONE]\n\n") {
				t.Errorf("%s: the stream does not end as the engine ended it: %q", c.name, out[max(0, len(out)-40):])
			}
			lines := strings.Split(strings.TrimSpace(string(out)), "\n\n")
			last = []byte(strings.TrimPrefix(lines[len(lines)-2], "data: "))
		}
		var r struct {
			Usage map[string]json.RawMessage `json:"usage"`
		}
		if err := json.Unmarshal(last, &r); err != nil {
			t.Fatalf("%s: %v: %s", c.name, err, last)
		}
		if len(r.Usage) != 3 || string(r.Usage["prompt_tokens"]) != "3" || string(r.Usage["completion_tokens"]) != "40" || string(r.Usage["total_tokens"]) != "43" {
			t.Errorf("%s: usage sent to the member: %v", c.name, r.Usage)
		}
		// Both sides counted the request from the engine's own numbers.
		waitFor(t, c.name+": alice to charge bob 43 tokens", func() bool {
			servedAfter, _ := a.Store.ServedTokensToday(a.groupID(), b.ID.ID.String())
			return servedAfter-servedBefore == 43
		})
	}
	if used, _ := b.Store.UsageTotals(); len(used) != 1 || used[0].UsedRequests != 5 || used[0].UsedTokens != 200 {
		t.Errorf("bob's accounting: %+v", used)
	}
}

func TestCleanAnswer(t *testing.T) {
	for _, c := range []struct{ name, in, want string }{
		{"engine's own fields dropped", `{"id":"x","choices":[],"timings":{"cache_n":7},"__verbose":{"prompt":"p"},"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7,"prompt_tokens_details":{"cached_tokens":4}}}`,
			`{"choices":[],"id":"x","usage":{"completion_tokens":2,"prompt_tokens":5,"total_tokens":7}}`},
		{"embeddings usage kept", `{"object":"list","data":[],"usage":{"prompt_tokens":1,"total_tokens":1}}`, `{"data":[],"object":"list","usage":{"prompt_tokens":1,"total_tokens":1}}`},
		{"an error stays", `{"error":{"code":400,"message":"m"}}`, `{"error":{"code":400,"message":"m"}}`},
		{"usage null stays", `{"choices":[],"usage":null}`, `{"choices":[],"usage":null}`},
		{"not an object", `[1]`, ""},
		{"usage that is not an object", `{"usage":7}`, ""},
		{"cut off", `{"choices":[`, ""},
	} {
		out, err := cleanAnswer([]byte(c.in))
		if (err != nil) != (c.want == "") || string(out) != c.want {
			t.Errorf("%s: %s, %v; want %s", c.name, out, err, c.want)
		}
	}
	// A stream in pieces that do not end at line ends.
	a := newPeerAnswer("text/event-stream; charset=utf-8")
	var got []byte
	for _, piece := range []string{"data: {\"choices\":[],\"tim", "ings\":{\"cache_n\":3}}\n\ndata: [DO", "NE]\n\n"} {
		out, err := a.Write([]byte(piece))
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, out...)
	}
	rest, err := a.End()
	if err != nil || string(append(got, rest...)) != "data: {\"choices\":[]}\n\ndata: [DONE]\n\n" {
		t.Errorf("stream: %q, %v", append(got, rest...), err)
	}
	if _, err := newPeerAnswer("text/event-stream").Write([]byte("data: {\"timings\":\n")); err == nil {
		t.Error("a data line that is not a JSON object passed")
	}
}

// fixReqEngine is an engine that shows the test every request body it is
// sent and, if answered is set, every answer it gave.
type fixReqEngine struct {
	engine.Engine
	sent     func(body []byte)
	answered func(answer []byte)
	// instead, if set, may give the answer in place of the engine.
	instead func(body []byte) (*engine.Response, error, bool)
	// before is how long the engine takes before its answer begins.
	before time.Duration
}

func (e *fixReqEngine) Do(ctx context.Context, ep engine.Endpoint, body []byte) (*engine.Response, error) {
	if e.sent != nil {
		e.sent(body)
	}
	if e.before > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(e.before):
		}
	}
	if e.instead != nil {
		if resp, err, ok := e.instead(body); ok {
			return resp, err
		}
	}
	resp, err := e.Engine.Do(ctx, ep, body)
	if err != nil || e.answered == nil {
		return resp, err
	}
	resp.Body = &fixReqTee{rc: resp.Body, done: e.answered}
	return resp, nil
}

type fixReqTee struct {
	rc   io.ReadCloser
	all  []byte
	done func([]byte)
	once sync.Once
}

func (r *fixReqTee) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	r.all = append(r.all, p[:n]...)
	if err != nil {
		r.once.Do(func() { r.done(r.all) })
	}
	return n, err
}

func (r *fixReqTee) Close() error {
	r.once.Do(func() { r.done(r.all) })
	return r.rc.Close()
}

// fixReqCacheLog notes what every request told the engine about its
// prompt cache: "T0" is cache_prompt true in slot 0, "F1" false in slot 1.
type fixReqCacheLog struct {
	mu   sync.Mutex
	seen []string
}

func (l *fixReqCacheLog) sent(body []byte) {
	var m struct {
		Cache *bool `json:"cache_prompt"`
		Slot  *int  `json:"id_slot"`
	}
	entry := "none"
	if json.Unmarshal(body, &m) == nil && m.Cache != nil && m.Slot != nil {
		entry = fmt.Sprintf("%s%d", map[bool]string{true: "T", false: "F"}[*m.Cache], *m.Slot)
	}
	l.mu.Lock()
	l.seen = append(l.seen, entry)
	l.mu.Unlock()
}

func (l *fixReqCacheLog) take() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := strings.Join(l.seen, " ")
	l.seen = nil
	return out
}

// S2, second part. The node tells the engine for every request whether it
// may use what it kept of the prompt before, and in which slot: only where
// the last whole answer of the slot was for the same requester.
func TestPromptCacheOnlyForTheSameRequester(t *testing.T) {
	// What a member writes into these fields does not count.
	const body = `{"model":"x","max_tokens":2,"cache_prompt":true,"id_slot":1,"messages":[{"role":"user","content":"hi"}]}`
	for _, slots := range []int{1, 2} {
		setup := func() (a, b, c *testNode, id string, log *fixReqCacheLog) {
			a = newNode(t, "alice", 0, func(c *config.Config, _ *Options) {
				c.Engine.Parallel, c.Limits.OwnerReservedSlots = slots, 0
			})
			b, c = newNode(t, "bob", 0), newNode(t, "carol", 0)
			log = &fixReqCacheLog{}
			inner := a.Node.NewEngine
			a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
				return &fixReqEngine{Engine: inner(id, m, path), sent: log.sent}
			}
			id = importModel(t, a, "tiny", 64<<10, true)
			join(t, a, b)
			join(t, a, c)
			return
		}
		ask := func(n *testNode, id string) {
			t.Helper()
			if res, _ := reviewRouteDo(t, n, engine.ChatCompletions, id, body); res.Status != 200 {
				t.Fatalf("status %d", res.Status)
			}
		}
		want := func(log *fixReqCacheLog, what string, one, two string) {
			t.Helper()
			w := map[int]string{1: one, 2: two}[slots]
			if got := log.take(); got != w {
				t.Errorf("%d slot(s), %s: the engine was told %q, want %q", slots, what, got, w)
			}
		}

		a, b, c, id, log := setup()
		ask(b, id)
		ask(b, id)
		ask(c, id)
		ask(b, id)
		// With one slot carol's prompt took the place of bob's. With two,
		// carol was given the other slot and bob's is still his.
		want(log, "bob, bob, carol, bob", "F0 T0 F0 F0", "F0 T0 F1 T0")

		a, b, _, id, log = setup()
		ask(a, id)
		ask(b, id)
		ask(a, id)
		want(log, "owner, bob, owner", "F0 F0 F0", "F0 F1 T0")
		_ = c

		// The same member in another group is another requester.
		a, b, _, id, log = setup()
		g2 := newGroup(t, a, "two", true)
		joinGroup(t, a, g2, b, false)
		for _, g := range []string{a.groupID(), a.groupID(), g2.ID(), g2.ID()} {
			res, err := b.Route(ctxT(t), RouteRequest{Model: id, Group: g, Endpoint: engine.ChatCompletions, Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.ReadAll(res.Body)
			res.Body.Close()
		}
		want(log, "bob in one group twice, then in another twice", "F0 T0 F0 T0", "F0 T0 F1 T1")

		// A request that did not end with a whole answer leaves the slot
		// with nobody's name: the prompt before may still be in it.
		a, b, _, id, log = setup()
		ask(b, id)
		a.fake(id).TokenDelay = 50 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		res, err := b.Route(ctx, RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
			Body: []byte(`{"model":"x","max_tokens":200,"stream":true,"messages":[{"role":"user","content":"hi"}]}`)})
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		res.Body.Close()
		waitFor(t, "the cancelled request to end", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
		a.fake(id).TokenDelay = 0
		ask(b, id)
		ask(b, id)
		want(log, "bob, bob cancelled, bob, bob", "F0 T0 F0 T0", "F0 T0 F1 T1")
	}
}

// fixReqRealEngine makes n load the real model with llama-server, started
// the way the node starts it, and notes for every request what the engine
// itself reported as taken from its prompt cache ("timings.cache_n").
func fixReqRealEngine(t *testing.T, n *testNode, slots int, extraArgs ...string) (cacheN func() []int) {
	t.Helper()
	gguf := os.Getenv("PIEDPEER_TEST_GGUF")
	if gguf == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; this test needs a real llama-server and model")
	}
	var mu sync.Mutex
	var seen []int
	n.Node.NewEngine = func(id manifest.ID, _ *manifest.Manifest, _ string) engine.Engine {
		return &fixReqEngine{
			Engine: &engine.Llama{ModelPath: gguf, Alias: string(id), Parallel: slots, Sandbox: true, Log: n.Log, ExtraArgs: extraArgs},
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
	return func() []int {
		mu.Lock()
		defer mu.Unlock()
		out := seen
		seen = nil
		return out
	}
}

// S2, second part, with the real engine. What the engine itself reports
// (the members are not sent it any more) shows whose work a request used.
func TestPromptCacheRealEngineKeepsRequestersApart(t *testing.T) {
	a := newNode(t, "alice", 0)
	victim := newNode(t, "victim", 0)
	spy := newNode(t, "spy", 0)
	cacheN := fixReqRealEngine(t, a, 2)
	id := importModel(t, a, "tiny", 64<<10, true)
	g1 := newGroup(t, a, "one", true)
	g2 := newGroup(t, a, "two", true)
	joinGroup(t, a, g1, victim, false)
	joinGroup(t, a, g2, spy, false)

	secret := strings.Repeat("The project is called BLUE HERON and it starts on March 9. ", 6)
	other := "A text about cooking pasta with tomato sauce and basil, and a long walk in the hills behind the village."
	guess := secret[:200] + " and now something else entirely"
	ask := func(n *testNode, system string) int {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"model": "x", "max_tokens": 1, "messages": []map[string]string{
			{"role": "system", "content": system}, {"role": "user", "content": "hello"}}})
		var res *RouteResult
		if n == a {
			// The owner's own request stays on this node.
			res, _ = reviewRouteDo(t, n, engine.ChatCompletions, id, string(body))
		} else {
			res, _ = reviewRouteDo(t, n, engine.ChatCompletions, id, string(body))
			if res.ServedBy != a.ID.ID.String() {
				t.Fatalf("%s was served by %s", n.Cfg.NodeName, res.ServedBy)
			}
		}
		if res.Status != 200 {
			t.Fatalf("%s: status %d", n.Cfg.NodeName, res.Status)
		}
		got := cacheN()
		if len(got) != 1 || got[0] < 0 {
			t.Fatalf("the engine reported %v for one request", got)
		}
		return got[0]
	}
	other2 := "Notes on repairing a bicycle: the chain, the brakes, the tyres and the saddle, in that order, with tools."
	// What two unrelated prompts of one requester have in common: the
	// beginning the chat template gives every prompt.
	ask(spy, other2)
	base := ask(spy, other)
	// The same member's next turn uses its own work again.
	ask(victim, secret)
	if again := ask(victim, secret); again < 40 {
		t.Errorf("the victim's second request with the same prompt used %d tokens again; the cache of the same requester is lost", again)
	}
	// 1. The spy guesses right after the victim.
	if n := ask(spy, guess); n > base+2 {
		t.Errorf("a guess right after the victim's request used %d tokens of earlier work (two unrelated prompts: %d)", n, base)
	}
	// 2. The spy first makes a slot its own with unrelated prompts, then
	// guesses with the cache allowed. The engine's second cache
	// (--cache-ram) would hand it the victim's state here.
	ask(victim, secret)
	ask(spy, other)
	ask(spy, other2)
	if n := ask(spy, guess); n > base+2 {
		t.Errorf("a guess in the spy's own slot used %d tokens of earlier work (two unrelated prompts: %d)", n, base)
	}
	// 3. The owner's own prompt is kept from a member as well, and a
	// member's from the owner.
	ask(spy, other)
	ask(spy, other2)
	ask(a, secret)
	if n := ask(spy, guess); n > base+2 {
		t.Errorf("a guess after the owner's request used %d tokens of earlier work (two unrelated prompts: %d)", n, base)
	}
	ask(a, other)
	ask(a, other2)
	ask(victim, secret)
	ask(victim, secret)
	if n := ask(a, guess); n > base+2 {
		t.Errorf("the owner's request used %d tokens of a member's work (two unrelated prompts: %d)", n, base)
	}
	t.Logf("two unrelated prompts of one requester have %d tokens in common", base)
}

// S2, second part: the ways around the rule. A requester is the holder
// of a slot only when the engine demonstrably read its prompt there.
func TestPromptCacheSlotIsHeldOnlyAfterAReadPrompt(t *testing.T) {
	const body = `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	const marked = `{"model":"x","max_tokens":2,"seed":77,"messages":[{"role":"user","content":"hi"}]}`
	json200 := func(answer string) (*engine.Response, error, bool) {
		return &engine.Response{Status: 200, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(answer))}, nil, true
	}
	for _, c := range []struct {
		name    string
		instead func() (*engine.Response, error, bool)
	}{
		{"the engine refuses the request", func() (*engine.Response, error, bool) {
			return &engine.Response{Status: 400, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(`{"error":{"code":400,"message":"no"}}`))}, nil, true
		}},
		{"the engine cannot be reached", func() (*engine.Response, error, bool) { return nil, engine.ErrNotReady, true }},
		{"the engine answers 200 and read no prompt", func() (*engine.Response, error, bool) {
			return json200(`{"choices":[{"index":0,"message":{"role":"assistant","content":""}}],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`)
		}},
		{"the engine answers 200 without token counts", func() (*engine.Response, error, bool) {
			return json200(`{"choices":[{"index":0,"message":{"role":"assistant","content":"x"}}]}`)
		}},
		{"the engine's answer breaks off", func() (*engine.Response, error, bool) {
			return json200(`{"choices":[{"index":0,"message":{"role":"assistant","content":"x"}}],"usage":{"prompt_tokens":5,"comp`)
		}},
	} {
		for _, slots := range []int{1, 2} {
			a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) {
				c.Engine.Parallel, c.Limits.OwnerReservedSlots = slots, 0
			})
			victim, spy := newNode(t, "victim", 0), newNode(t, "spy", 0)
			log := &fixReqCacheLog{}
			inner := a.Node.NewEngine
			a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
				return &fixReqEngine{Engine: inner(id, m, path), sent: log.sent, instead: func(body []byte) (*engine.Response, error, bool) {
					if strings.Contains(string(body), `"seed":77`) {
						return c.instead()
					}
					return nil, nil, false
				}}
			}
			id := importModel(t, a, "tiny", 64<<10, true)
			join(t, a, victim)
			join(t, a, spy)
			// With two slots the spy has had the other one before, so
			// its request goes where the victim's prompt is not; with
			// one slot it goes where it is. Both must end the same way.
			reviewRouteDo(t, victim, engine.ChatCompletions, id, body)
			log.take()
			// The spy's request that the engine does not read. It may
			// be tried again by the spy's node; every try counts here.
			if res, err := spy.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(marked)}); err == nil {
				_, _ = io.ReadAll(res.Body)
				res.Body.Close()
			}
			waitFor(t, "the spy's request to end", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
			if got := log.take(); got == "" || strings.Contains(got, "T") {
				t.Fatalf("%s, %d slot(s): the spy's first request was sent as %q", c.name, slots, got)
			}
			// The spy's guess: no slot is the spy's.
			reviewRouteDo(t, spy, engine.ChatCompletions, id, body)
			if got := log.take(); !strings.HasPrefix(got, "F") || strings.Contains(got, " ") {
				t.Errorf("%s, %d slot(s): the request after it was sent to the engine as %q; the slot may still hold the prompt of the requester before, so it must be sent without the cache", c.name, slots, got)
			}
			// And after a read prompt the slot is the spy's.
			reviewRouteDo(t, spy, engine.ChatCompletions, id, body)
			if got := log.take(); !strings.HasPrefix(got, "T") {
				t.Errorf("%s, %d slot(s): the spy's next request was sent as %q, want its own cache", c.name, slots, got)
			}
		}
	}
}

// A request of the owner with "n" or "n_cmpl" other than 1 puts its
// prompt into more than one slot (llama-server: a copy in another slot).
// No slot is anybody's while it runs or after it.
func TestPromptCacheRequestWithSeveralCompletions(t *testing.T) {
	const body = `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	for _, key := range []string{"n", "n_cmpl"} {
		wide := `{"model":"x","max_tokens":2,"` + key + `":2,"messages":[{"role":"user","content":"hi"}]}`
		for slots, want := range map[int]string{1: "F0 F0 T0 F0 F0 T0", 2: "F0 F1 T1 F0 F1 T1"} {
			a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) {
				c.Engine.Parallel, c.Limits.OwnerReservedSlots = slots, 0
			})
			b := newNode(t, "bob", 0)
			log := &fixReqCacheLog{}
			inner := a.Node.NewEngine
			a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
				return &fixReqEngine{Engine: inner(id, m, path), sent: log.sent}
			}
			id := importModel(t, a, "tiny", 64<<10, true)
			join(t, a, b)
			reviewRouteDo(t, a, engine.ChatCompletions, id, wide)
			reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			// Bob holds a slot now. The owner's next such request takes
			// it from him, whichever slot it names.
			reviewRouteDo(t, a, engine.ChatCompletions, id, wide)
			reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			if got := log.take(); got != want {
				t.Errorf("%q, %d slot(s): owner with several completions, bob, bob, and again: the engine was told %q, want %q", key, slots, got, want)
			}
			// The same while bob's request runs: when the owner's ends
			// after bob's, bob is not the holder either. (With one slot
			// bob's request waits until the owner's has ended.)
			if slots == 1 {
				continue
			}
			a.fake(id).TokenDelay = 20 * time.Millisecond
			done := make(chan struct{})
			go func() {
				defer close(done)
				reviewRouteDo(t, a, engine.ChatCompletions, id, `{"model":"x","max_tokens":30,"`+key+`":2,"messages":[{"role":"user","content":"hi"}]}`)
			}()
			waitFor(t, "the owner's request to run", func() bool { local, _ := a.Limits.Active(id); return local == 1 })
			reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			<-done
			a.fake(id).TokenDelay = 0
			log.take()
			reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			if got := log.take(); !strings.HasPrefix(got, "F") {
				t.Errorf("%q, %d slot(s): bob's request after the owner's, which ran beside bob's own, was sent as %q", key, slots, got)
			}
		}
	}
}

// Two requesters at the same time are given two slots, and each keeps its own.
func TestPromptCacheTwoRequestersAtOnce(t *testing.T) {
	a := newNode(t, "alice", 10*time.Millisecond, func(c *config.Config, _ *Options) { c.Limits.OwnerReservedSlots = 0 })
	b, c := newNode(t, "bob", 0), newNode(t, "carol", 0)
	log := &fixReqCacheLog{}
	inner := a.Node.NewEngine
	a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
		return &fixReqEngine{Engine: inner(id, m, path), sent: log.sent}
	}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	join(t, a, c)
	const body = `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	done := make(chan struct{})
	go func() {
		defer close(done)
		reviewRouteDo(t, b, engine.ChatCompletions, id, `{"model":"x","max_tokens":60,"messages":[{"role":"user","content":"hi"}]}`)
	}()
	waitFor(t, "bob's request to run", func() bool { _, remote := a.Limits.Active(id); return remote == 1 })
	reviewRouteDo(t, c, engine.ChatCompletions, id, body) // beside bob's
	reviewRouteDo(t, c, engine.ChatCompletions, id, body)
	<-done
	reviewRouteDo(t, b, engine.ChatCompletions, id, body)
	reviewRouteDo(t, c, engine.ChatCompletions, id, body)
	if got := log.take(); got != "F0 F1 T1 T0 T1" {
		t.Errorf("bob (long), carol beside it, carol, then bob, carol: the engine was told %q, want %q", got, "F0 F1 T1 T0 T1")
	}
}

// The same ways around the rule with the real engine: what the engine
// itself reports as used again, read on the serving side.
func TestPromptCacheRealEngineWaysAround(t *testing.T) {
	secret := strings.Repeat("The project is called BLUE HERON and it starts on March 9. ", 6)
	guess := secret[:200] + " and now something else entirely"
	chatBody := func(system string, extra map[string]any) string {
		m := map[string]any{"model": "x", "max_tokens": 1, "messages": []map[string]string{
			{"role": "system", "content": system}, {"role": "user", "content": "hello"}}}
		for k, v := range extra {
			m[k] = v
		}
		b, _ := json.Marshal(m)
		return string(b)
	}
	var cacheN func() []int // of the last setup
	setup := func(slots int) (a, victim, spy *testNode, id string, used func(n *testNode, body string) int) {
		a = newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.Limits.OwnerReservedSlots = 0 })
		victim, spy = newNode(t, "victim", 0), newNode(t, "spy", 0)
		cacheN = fixReqRealEngine(t, a, slots)
		id = importModel(t, a, "tiny", 64<<10, true)
		join(t, a, victim)
		join(t, a, spy)
		// used sends one request and returns the largest number of
		// prompt tokens the engine took from its cache for it (-1: the
		// engine gave no figure, or was not asked).
		used = func(n *testNode, body string) int {
			res, err := n.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(body)})
			if err == nil {
				_, _ = io.ReadAll(res.Body)
				res.Body.Close()
			}
			waitFor(t, "the request to end", func() bool { local, remote := a.Limits.Active(id); return local+remote == 0 })
			most := -1
			for _, k := range cacheN() {
				most = max(most, k)
			}
			return most
		}
		return
	}
	// One slot, so the spy's requests go where the victim's prompt is.
	for _, c := range []struct{ name, body string }{
		// llama-server answers this with 200 and "prompt_tokens":0.
		{"a request the engine answers without reading a prompt", `{"model":"x","max_tokens":1,"messages":[{"role":"assistant","content":null,"tool_calls":[]}]}`},
		// 400: "top_logprobs requires logprobs to be set to true".
		{"a request the engine refuses", `{"model":"x","max_tokens":1,"top_logprobs":3,"messages":[{"role":"user","content":"x"}]}`},
	} {
		_, victim, spy, _, used := setup(1)
		used(victim, chatBody(secret, nil))
		if n := used(victim, chatBody(secret, nil)); n < 40 {
			t.Fatalf("the victim's second request used %d tokens again; the test needs the victim's prompt in the slot", n)
		}
		if n := used(spy, c.body); n > 0 {
			t.Errorf("%s: it used %d tokens of earlier work itself", c.name, n)
		}
		if n := used(spy, chatBody(guess, nil)); n > 0 {
			t.Errorf("%s, then a guess: the guess used %d tokens of the victim's work", c.name, n)
		}
	}
	// A request that is cancelled at once.
	a, victim, spy, id, used := setup(1)
	used(victim, chatBody(secret, nil))
	used(victim, chatBody(secret, nil))
	ctx, cancel := context.WithCancel(context.Background())
	res, err := spy.Route(ctx, RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(chatBody("x", map[string]any{"stream": true, "max_tokens": 200}))})
	cancel()
	if err == nil {
		res.Body.Close()
	}
	waitFor(t, "the cancelled request to end", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
	if n := used(spy, chatBody(guess, nil)); n > 0 {
		t.Errorf("a cancelled request, then a guess: the guess used %d tokens of the victim's work", n)
	}

	// Two slots. The owner's request with two completions leaves its
	// prompt in both; neither member's guess finds it.
	a, victim, spy, id, used = setup(2)
	if n := used(a, chatBody(secret, map[string]any{"n": 2})); n > 0 {
		t.Errorf("the owner's first request used %d tokens again", n)
	}
	for _, n := range []*testNode{spy, victim} {
		if k := used(n, chatBody(guess, nil)); k > 0 {
			t.Errorf("the owner's request with two completions, then a guess of %s: the guess used %d tokens of the owner's work", n.Cfg.NodeName, k)
		}
	}
	// Two requesters at the same time: the spy's guess runs beside the
	// victim's long request, in the other slot.
	a, victim, spy, id, used = setup(2)
	used(victim, chatBody(secret, nil))
	done := make(chan struct{})
	go func() {
		defer close(done)
		reviewRouteDo(t, victim, engine.ChatCompletions, id, chatBody(secret, map[string]any{"max_tokens": 400}))
	}()
	waitFor(t, "the victim's request to run", func() bool { _, remote := a.Limits.Active(id); return remote == 1 })
	res, err = spy.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(chatBody(guess, nil))})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(res.Body)
	res.Body.Close()
	// The victim's long request has not ended, so the one figure the
	// engine has given by now is the guess's.
	if got := cacheN(); len(got) != 1 || got[0] != 0 {
		t.Errorf("a guess beside the victim's running request: the engine reported %v tokens used again, want [0]", got)
	}
	<-done
	if n := used(spy, chatBody(guess+" once more", nil)); n < 40 {
		t.Errorf("the spy's second guess used %d tokens of its own first guess; it was expected to keep its own slot", n)
	}
	_ = a
}

// S8 (ADR 0012). A member whose engine needs a long time before its answer
// begins is still waited for, because it goes on saying "accepted". The
// times are a twentieth of the real ones: the engine takes 3 s (60 s),
// the sign is repeated every 1 s (20 s), the requester waits 2.25 s (45 s)
// for it.
func TestSlowHonestMemberIsWaitedFor(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	inner := a.Node.NewEngine
	a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
		return &fixReqEngine{Engine: inner(id, m, path), before: 3 * time.Second}
	}
	a.inferWaits = inferWaits{every: time.Second}
	b.inferWaits = inferWaits{accept: 2 * time.Second, alive: 2250 * time.Millisecond}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	for _, body := range []string{
		`{"model":"x","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"x","max_tokens":3,"stream":true,"messages":[{"role":"user","content":"hi"}]}`,
	} {
		start := time.Now()
		res, out := reviewRouteDo(t, b, engine.ChatCompletions, id, body)
		if res.ServedBy != a.ID.ID.String() || res.Status != 200 || !strings.Contains(string(out), "tok2") {
			t.Fatalf("served by %s with status %d: %s", res.ServedBy, res.Status, out)
		}
		if took := time.Since(start); took < 3*time.Second {
			t.Fatalf("the answer came after %s; the engine was to take 3 s", took)
		}
	}
	// The same member without its signs of life is given up: the control.
	a.inferWaits = inferWaits{every: time.Hour}
	start := time.Now()
	if res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"x","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`)}); err == nil {
		res.Body.Close()
		t.Fatalf("a member that said \"accepted\" once and nothing for 3 s was waited for (%s)", time.Since(start))
	} else if !strings.Contains(err.Error(), "no sign of life") {
		t.Fatalf("the request failed with: %v", err)
	}
}

// S8 (ADR 0012). "accepted" is required: a member that answers without
// it, says it once and no more, or says nothing at all has failed before
// the first token, and the next member is asked.
func TestMemberThatDoesNotSayAcceptedIsLeft(t *testing.T) {
	head := &pb.InferFrame{Kind: &pb.InferFrame_Head{Head: &pb.InferHead{Status: 200, ContentType: "application/json"}}}
	data := &pb.InferFrame{Kind: &pb.InferFrame_Data{Data: []byte(`{"choices":[{"message":{"role":"assistant","content":"from the other one"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)}}
	done := &pb.InferFrame{Kind: &pb.InferFrame_Done{Done: &pb.InferDone{}}}
	accepted := &pb.InferFrame{Kind: &pb.InferFrame_Accepted{Accepted: &pb.InferAccepted{}}}
	for _, c := range []struct {
		name   string
		frames []*pb.InferFrame
	}{
		{"a whole answer without \"accepted\" (a node of an older build)", []*pb.InferFrame{head, data, done}},
		{"nothing at all", nil},
		{"\"accepted\" once and nothing more", []*pb.InferFrame{accepted}},
		{"\"accepted\" after the head", []*pb.InferFrame{accepted, head, accepted, data, done}},
	} {
		a := newNode(t, "alice", 0)
		other := newNode(t, "other", 0)
		b := newNode(t, "bob", 0)
		b.inferWaits = inferWaits{accept: time.Second, alive: time.Second}
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, other)
		join(t, a, b)
		if err := other.Pull(ctxT(t), "tiny", nil); err != nil {
			t.Fatal(err)
		}
		if err := other.SetServe(ctxT(t), "tiny", true); err != nil {
			t.Fatal(err)
		}
		// It says it is fast, so it is asked first.
		other.noteSpeed(manifest.ID(id), 200)
		asked := make(chan struct{}, 8)
		for _, pid := range other.Host.H.Mux().Protocols() {
			if strings.Contains(string(pid), "/infer/") {
				other.Host.H.SetStreamHandler(pid, func(s network.Stream) {
					var req pb.InferRequest
					if protodelim.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
						_ = s.Reset()
						return
					}
					asked <- struct{}{}
					for _, f := range c.frames {
						if _, err := protodelim.MarshalTo(s, f); err != nil {
							return
						}
					}
					if len(c.frames) > 0 && c.frames[len(c.frames)-1] == done {
						_ = s.Close()
						return
					}
					time.Sleep(20 * time.Second)
					_ = s.Reset()
				})
			}
		}
		waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
		start := time.Now()
		res, out := reviewRouteDo(t, b, engine.ChatCompletions, id, `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)
		select {
		case <-asked:
		default:
			t.Fatalf("%s: the member was not asked first; the test shows nothing", c.name)
		}
		if res.ServedBy != a.ID.ID.String() || strings.Contains(string(out), "from the other one") {
			t.Errorf("%s: served by %s: %s", c.name, hostLabel(res.ServedBy), out)
		}
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("%s: the answer of the next member came after %s", c.name, took.Round(time.Millisecond))
		}
		if b.failures.Count(other.ID.ID.String()) == 0 {
			t.Errorf("%s: the member is not counted as failing", c.name)
		}
	}
}

// Whatever an engine answers, what a member is sent of it has no top-level
// field outside answerFields and no usage field outside usageFields, and
// a stream gives the same bytes however it is cut into pieces.
func FuzzFixReqPeerAnswer(f *testing.F) {
	f.Add([]byte(`{"choices":[],"usage":{"prompt_tokens":1,"prompt_tokens_details":{"cached_tokens":1}},"timings":{"cache_n":1}}`), false, uint8(3))
	f.Add([]byte("data: {\"choices\":[],\"timings\":{\"cache_n\":3}}\n\ndata: [DONE]\n\n"), true, uint8(7))
	f.Add([]byte("data: {\"usage\":7}\r\n: note\ndata:{\"timings\":1}"), true, uint8(1))
	f.Fuzz(func(t *testing.T, answer []byte, stream bool, cut uint8) {
		contentType := "application/json"
		if stream {
			contentType = "text/event-stream"
		}
		run := func(step int) ([]byte, bool) {
			a := newPeerAnswer(contentType)
			var out []byte
			for rest := answer; len(rest) > 0; {
				k := min(step, len(rest))
				o, err := a.Write(rest[:k])
				if err != nil {
					return nil, false
				}
				out, rest = append(out, o...), rest[k:]
			}
			o, err := a.End()
			if err != nil {
				return nil, false
			}
			return append(out, o...), true
		}
		whole, ok := run(len(answer) + 1)
		pieces, ok2 := run(int(cut)%16 + 1)
		if ok != ok2 || string(whole) != string(pieces) {
			t.Fatalf("cut into pieces: %q (%v), whole: %q (%v)", pieces, ok2, whole, ok)
		}
		if !ok {
			return
		}
		check := func(obj []byte) {
			var m map[string]json.RawMessage
			if json.Unmarshal(obj, &m) != nil {
				t.Fatalf("not a JSON object: %q", obj)
			}
			for k := range m {
				if !answerFields[k] {
					t.Fatalf("field %q passed: %q", k, obj)
				}
			}
			var usage map[string]json.RawMessage
			if raw, ok := m["usage"]; ok && string(raw) != "null" {
				if json.Unmarshal(raw, &usage) != nil {
					t.Fatalf("usage passed: %q", obj)
				}
			}
			for k := range usage {
				if k != "prompt_tokens" && k != "completion_tokens" && k != "total_tokens" {
					t.Fatalf("usage field %q passed: %q", k, obj)
				}
			}
		}
		if !stream {
			check(whole)
			return
		}
		for _, line := range strings.Split(string(whole), "\n") {
			if data, ok := strings.CutPrefix(strings.TrimSpace(line), "data:"); ok && strings.HasPrefix(strings.TrimSpace(data), "{") {
				check([]byte(strings.TrimSpace(data)))
			}
		}
	})
}
