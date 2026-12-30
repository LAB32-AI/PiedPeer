package node

// Third round of fixes, area FILES.

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// R2-FILES-4, the node's part, with the real engine. A model whose
// engine takes more memory than its limit is stopped by the engine's
// watch (internal/engine tests show that with a hostile chat template;
// here the limit of one model is set below what the real model needs, so
// the same stop happens). The node then:
//   - tells the owner why (the error of the load, and the model's view);
//   - switches the model off, so it is not loaded when the node starts;
//   - keeps running, and its other model keeps answering;
//   - tries again only when the owner asks.
func TestFix3Files_ModelAboveItsMemoryLimitIsSwitchedOff(t *testing.T) {
	gguf := os.Getenv("PIEDPEER_TEST_GGUF")
	if gguf == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; this test needs a real llama-server and model")
	}
	a := newNode(t, "alice", 0)
	good := importModel(t, a, "good", 64<<10, false)
	bad := importModel(t, a, "bad", 96<<10, false)
	limitOfBad := int64(64 << 20) // the real model needs about 256 MiB
	starts := 0
	a.Node.NewEngine = func(id manifest.ID, _ *manifest.Manifest, _ string) engine.Engine {
		l := &engine.Llama{ModelPath: gguf, Alias: string(id), Parallel: 1, Context: 2048, Sandbox: true, Log: a.Log,
			OnMemoryLimit: func(err error, serving bool) { a.engineOverLimit(id, err, serving) }}
		if string(id) == bad {
			starts++
			l.MemoryLimit = limitOfBad
		}
		return l
	}
	if err := a.SetServe(ctxT(t), good, true); err != nil {
		t.Fatal(err)
	}
	ask := func(model string) error {
		res, body, err := chat(t, a, model, []byte(`{"model":"`+model+`","max_tokens":8,"messages":[{"role":"user","content":"Say hello"}]}`))
		if err != nil {
			return err
		}
		if res.Status != 200 || !strings.Contains(body, "choices") {
			return errors.New("status " + res.ContentType + ": " + body[:min(len(body), 200)])
		}
		return nil
	}
	if err := ask("good"); err != nil {
		t.Fatalf("the good model does not answer: %v", err)
	}

	began := time.Now()
	err := a.SetServe(ctxT(t), bad, true)
	t.Logf("loading the model above its limit: %v after %s", err, time.Since(began).Round(10*time.Millisecond))
	if !errors.Is(err, engine.ErrMemoryLimit) {
		t.Fatalf("the load did not end with the memory limit: %v", err)
	}
	if time.Since(began) > 10*time.Second {
		t.Errorf("stopped only after %s", time.Since(began))
	}
	rec, _ := a.Store.GetModel(bad)
	v, _ := a.modelView(manifest.ID(bad))
	if rec == nil || rec.Serve || v == nil || v.State != "" || v.Serving || !strings.Contains(v.Refused, "memory limit") {
		t.Fatalf("the model is not switched off with its reason: serve %v, view %+v", rec != nil && rec.Serve, v)
	}
	if _, ok := a.readyEngine(manifest.ID(bad)); ok {
		t.Fatal("the model above its limit has an engine")
	}
	// The node is up and the other model answers.
	if err := ask("good"); err != nil {
		t.Fatalf("the good model does not answer after the other was stopped: %v", err)
	}
	if err := ask("bad"); err == nil {
		t.Fatal("the stopped model answered")
	}
	// Not loaded when the node starts its models again.
	a.StartEngines()
	time.Sleep(300 * time.Millisecond)
	if starts != 1 {
		t.Fatalf("the model was started %d times; the owner asked once", starts)
	}
	// The owner asks again, with room: it loads, and the reason is gone.
	limitOfBad = 0 // from the file
	if err := a.SetServe(ctxT(t), bad, true); err != nil {
		t.Fatalf("the owner's second try: %v", err)
	}
	if v, _ := a.modelView(manifest.ID(bad)); v == nil || !v.Serving || v.Refused != "" {
		t.Fatalf("view after the second try: %+v", v)
	}
	if err := ask("bad"); err != nil {
		t.Fatal(err)
	}
	if err := ask("good"); err != nil {
		t.Fatal(err)
	}
}

func init() { testutil.FakeEngine() }

// R2-FILES-4 while the model is answering, with the stand-in engine (a
// real process whose memory is measured; no model needed). A member's
// request makes the engine take 1 GiB (its limit here: 400 MiB). Then:
//   - the engine is stopped and comes back by itself; the model stays
//     switched on and offered, with no reason against it;
//   - that member is refused for 15 minutes; another member is served;
//   - only the third such stop within 10 minutes (here: by the owner's
//     own requests) switches the model off, with the reason shown, until
//     the owner loads it again or removes it.
func TestFix3Files_MemoryHitWhileAnsweringDoesNotTakeTheModelAway(t *testing.T) {
	t.Setenv(testutil.FakeEngineEnv, t.TempDir())
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, false)
	other := importModel(t, a, "other", 96<<10, false)
	var engines sync.Map
	a.Node.NewEngine = func(id manifest.ID, _ *manifest.Manifest, path string) engine.Engine {
		l := &engine.Llama{Binary: os.Args[0], ModelPath: path, Alias: string(id), Parallel: 2, Log: a.Log, MemoryLimit: 400 << 20,
			OnMemoryLimit: func(err error, serving bool) { a.engineOverLimit(id, err, serving) }}
		engines.Store(string(id), l)
		return l
	}
	for _, m := range []string{id, other} {
		if err := a.SetServe(ctxT(t), m, true); err != nil {
			t.Fatal(err)
		}
	}
	join(t, a, b)
	join(t, a, c)
	body := func(content string) []byte {
		return []byte(`{"model":"tiny","messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	ask := func(n *testNode, model, content string) error {
		res, text, err := chat(t, n, model, body(content))
		if err == nil && (res.Status != 200 || !strings.Contains(text, "choices")) {
			err = errors.New("no answer: " + text[:min(len(text), 200)])
		}
		return err
	}
	health := func() error {
		l, _ := engines.Load(id)
		return l.(*engine.Llama).Health(ctxT(t))
	}
	back := func(what string) {
		t.Helper()
		began := time.Now()
		for health() != nil {
			if time.Since(began) > 30*time.Second {
				t.Fatalf("%s: the engine did not come back in 30 s", what)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	for _, n := range []*testNode{b, c} {
		if err := ask(n, "tiny", "hello"); err != nil {
			t.Fatalf("%s is not served: %v", n.Cfg.NodeName, err)
		}
	}

	// bob's request takes the memory.
	if err := ask(b, "tiny", "boom"); err == nil {
		t.Fatal("the request that takes the engine's memory was answered")
	}
	waitFor(t, "the engine to be stopped", func() bool { return health() != nil || a.Limits.RefusedFor(b.ID.ID.String()) > 0 })
	if left := a.Limits.RefusedFor(b.ID.ID.String()); left < 14*time.Minute || left > memHitRefusal {
		t.Fatalf("bob is refused for %s, want %s", left, memHitRefusal)
	}
	if left := a.Limits.RefusedFor(c.ID.ID.String()); left != 0 {
		t.Fatalf("carol, who had no request running, is refused for %s", left)
	}
	back("after bob's request")
	rec, _ := a.Store.GetModel(id)
	v, _ := a.modelView(manifest.ID(id))
	if rec == nil || !rec.Serve || !v.Serving || v.Refused != "" {
		t.Fatalf("after one stop while answering the model is not as it was: serve %v, view %+v", rec != nil && rec.Serve, v)
	}
	if err := ask(c, "tiny", "hello"); err != nil {
		t.Fatalf("carol is not served after the engine came back: %v", err)
	}
	err := ask(b, "tiny", "hello")
	if err == nil || !strings.Contains(err.Error(), "again in 15 minutes") {
		t.Fatalf("bob's next request: %v; want a refusal that names the time", err)
	}
	if err := ask(b, "other", "hello"); err == nil {
		t.Fatal("bob is served another model while he is refused")
	}
	if err := ask(a, "other", "hello"); err != nil {
		t.Fatalf("the other model does not answer: %v", err)
	}

	// The owner's own requests: the second stop leaves the model, the
	// third switches it off.
	_ = ask(a, "tiny", "boom")
	waitFor(t, "the second stop", func() bool { return health() != nil })
	back("after the second stop")
	if rec, _ := a.Store.GetModel(id); !rec.Serve {
		t.Fatal("the model was switched off at the second stop")
	}
	_ = ask(a, "tiny", "boom")
	waitFor(t, "the model to be switched off at the third stop", func() bool {
		rec, _ := a.Store.GetModel(id)
		return !rec.Serve
	})
	v, _ = a.modelView(manifest.ID(id))
	if v.State != "" || v.Serving || !strings.Contains(v.Refused, "memory limit") || !strings.Contains(v.Refused, "3. time in 10 minutes") {
		t.Fatalf("view after the third stop: %+v", v)
	}
	if err := ask(c, "tiny", "hello"); err == nil {
		t.Fatal("the model that was switched off answered")
	}
	if err := ask(c, "other", "hello"); err != nil {
		t.Fatalf("the other model does not answer carol: %v", err)
	}
	// Removing the model removes the reason.
	if _, err := a.RemoveModel(id); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Store.GetKV(refusedKey(manifest.ID(id))); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the reason of a removed model is still kept: %v", err)
	}
}

// A member cannot get out of it by cancelling: it sends the request that
// makes the engine take memory and cancels it at once; the engine goes
// over its limit more than a second later. That member is refused all
// the same (its request ended early less than 30 s before). The member's
// second and third such request never reach the engine, so one member
// does not switch the model off.
//
// carol's request was running beside bob's. She is refused by this node
// for 15 minutes as well. That is a deliberate change of what this test
// said before ("a member whose request the engine was already answering
// is not refused"): from outside the engine it cannot be told which
// request took the memory, and every rule that spared some running
// request was a way for the one that did it to be spared (Node.blamed).
// A member that had no request running, dave, is served.
func TestFix3Files_CancellingDoesNotEscapeTheRefusal(t *testing.T) {
	t.Setenv(testutil.FakeEngineEnv, t.TempDir())
	// Both of the engine's slots may go to members: carol's long request
	// and bob's run at the same time.
	a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.Limits.OwnerReservedSlots = 0 })
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	d := newNode(t, "dave", 0)
	id := importModel(t, a, "tiny", 64<<10, false)
	var eng *engine.Llama
	a.Node.NewEngine = func(id manifest.ID, _ *manifest.Manifest, path string) engine.Engine {
		eng = &engine.Llama{Binary: os.Args[0], ModelPath: path, Alias: string(id), Parallel: 2, Log: a.Log, MemoryLimit: 400 << 20,
			OnMemoryLimit:    func(err error, serving bool) { a.engineOverLimit(id, err, serving) },
			BeforeMemoryStop: func() { a.engineBeforeStop(id) }}
		return eng
	}
	if err := a.SetServe(ctxT(t), id, true); err != nil {
		t.Fatal(err)
	}
	join(t, a, b)
	join(t, a, c)
	join(t, a, d)
	body := func(content string) []byte {
		return []byte(`{"model":"tiny","messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	flightOf := func(n *testNode) *flight {
		a.Node.mu.Lock()
		defer a.Node.mu.Unlock()
		for f := range a.flights[manifest.ID(id)] {
			if f.peer == n.ID.ID.String() {
				return f
			}
		}
		return nil
	}
	hits := func() int {
		a.Node.mu.Lock()
		defer a.Node.mu.Unlock()
		return len(a.memHits[manifest.ID(id)])
	}
	// carol's long request, running when bob's comes.
	carolDone := make(chan struct{})
	go func() {
		defer close(carolDone)
		if res, err := c.Route(context.Background(), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: body("hang")}); err == nil {
			_, _ = io.ReadAll(res.Body)
			res.Body.Close()
		}
	}()
	waitFor(t, "carol's request to reach the engine", func() bool { return flightOf(c) != nil })

	// bob sends, and cancels as soon as the engine has the request.
	cancelled := func() error {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errc := make(chan error, 1)
		go func() {
			res, err := b.Route(ctx, RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions, Body: body("wait boom")})
			if err == nil {
				_, err = io.ReadAll(res.Body)
				res.Body.Close()
			}
			errc <- err
		}()
		began := time.Now()
		for flightOf(b) == nil && time.Since(began) < 3*time.Second {
			select {
			case err := <-errc: // refused before the engine
				return err
			case <-time.After(5 * time.Millisecond):
			}
		}
		cancel()
		return <-errc
	}
	_ = cancelled()
	waitFor(t, "bob's cancelled request to be noted as ended", func() bool {
		f := flightOf(b)
		a.Node.mu.Lock()
		defer a.Node.mu.Unlock()
		return f != nil && !f.ended.IsZero()
	})
	began := time.Now()
	waitFor(t, "the engine to be stopped", func() bool { return hits() == 1 })
	t.Logf("the engine was stopped %s after bob cancelled", time.Since(began).Round(10*time.Millisecond))
	if left := a.Limits.RefusedFor(b.ID.ID.String()); left < 14*time.Minute {
		t.Fatalf("bob cancelled his request and is refused for %s; want %s", left, memHitRefusal)
	}
	if left := a.Limits.RefusedFor(c.ID.ID.String()); left < 14*time.Minute {
		t.Fatalf("carol, whose request was running at the stop, is refused for %s; want %s (see above)", left, memHitRefusal)
	}
	if left := a.Limits.RefusedFor(d.ID.ID.String()); left != 0 {
		t.Fatalf("dave, who had no request running, is refused for %s", left)
	}
	<-carolDone
	for began := time.Now(); eng.Health(ctxT(t)) != nil; time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatal("the engine did not come back in 30 s")
		}
	}
	// Twice more: refused before the engine.
	for i := 0; i < 2; i++ {
		began := time.Now()
		_, _, err := chat(t, b, "tiny", body("wait boom"))
		if err == nil || !strings.Contains(err.Error(), "again in 15 minutes") {
			t.Fatalf("bob's next request: %v; want the refusal", err)
		}
		t.Logf("bob's next request was refused after %s", time.Since(began).Round(10*time.Millisecond))
		_ = cancelled() // and one that he cancels
	}
	time.Sleep(3 * time.Second) // longer than the stand-in needs to go over its limit
	rec, _ := a.Store.GetModel(id)
	if hits() != 1 || !rec.Serve || eng.Health(ctxT(t)) != nil {
		t.Fatalf("after bob's three requests: %d stops, model switched on %v, engine %v; want 1 stop and the model on", hits(), rec.Serve, eng.Health(ctxT(t)))
	}
	if _, text, err := chat(t, d, "tiny", body("hello")); err != nil || !strings.Contains(text, "choices") {
		t.Fatalf("dave is not served afterwards: %v", err)
	}
}

// fix3FilesFlights puts requests into a node's table as if they had
// begun and ended at given times before now.
type fix3FilesFlights struct {
	a   *testNode
	id  manifest.ID
	now time.Time
}

// add notes a request of peer that began `began` ago. ended < 0: it is
// running; else it ended early that long ago.
func (x fix3FilesFlights) add(peer string, began, ended time.Duration) {
	done := x.a.flightBegin(x.id, peer, "g")
	if ended >= 0 {
		done(false)
	}
	x.a.Node.mu.Lock()
	for f := range x.a.flights[x.id] {
		if f.peer == peer {
			f.began = x.now.Add(-began)
			if !f.ended.IsZero() {
				f.ended = x.now.Add(-ended)
			}
		}
	}
	x.a.Node.mu.Unlock()
}

func (x fix3FilesFlights) held() map[string]bool {
	x.a.Node.mu.Lock()
	defer x.a.Node.mu.Unlock()
	got := map[string]bool{}
	for _, f := range x.a.blamed(x.id, x.now) {
		got[f.peer] = true
	}
	return got
}

// Who is held to a stop of the engine for its memory, row by row: every
// request that is running, and every one that ended early at most 30 s
// before. No exceptions.
func TestFix3Files_WhoIsHeldToAMemoryStop(t *testing.T) {
	a := newNode(t, "alice", 0)
	x := fix3FilesFlights{a, manifest.ID("m"), time.Now()}
	if got := x.held(); len(got) != 0 {
		t.Fatalf("nothing running: %v", got)
	}
	const running = -1
	rows := []struct {
		peer         string
		began, ended time.Duration
		wants        bool
	}{
		{"running, 1 s old", time.Second, running, true},
		{"running, 12 s old", 12 * time.Second, running, true},
		{"running, 30 min old", 30 * time.Minute, running, true},
		{"ended early 1 s ago", 3 * time.Second, time.Second, true},
		{"ended early 8 s ago, after 5 min", 5 * time.Minute, 8 * time.Second, true},
		{"ended early 29 s ago", 40 * time.Second, 29 * time.Second, true},
		{"ended early 31 s ago", 40 * time.Second, 31 * time.Second, false},
	}
	for _, r := range rows {
		x.add(r.peer, r.began, r.ended)
	}
	x.add("running, 1 s old", 2*time.Second, running) // two requests of one member: held once
	a.flightBegin(x.id, "answered", "g")(true)        // the whole answer: gone at once
	x.a.Node.mu.Lock()
	list := a.blamed(x.id, x.now)
	left := len(a.flights[x.id])
	x.a.Node.mu.Unlock()
	got := x.held()
	for _, r := range rows {
		if got[r.peer] != r.wants {
			t.Errorf("%s: held %v, want %v", r.peer, got[r.peer], r.wants)
		}
	}
	if got["answered"] {
		t.Error("a request that got its whole answer is held to the stop")
	}
	if len(list) != 6 {
		t.Errorf("%d members held, want 6 (one for each member)", len(list))
	}
	if left != 7 { // 6 rows and the second request of one member; the old one is dropped
		t.Errorf("%d requests kept, want 7", left)
	}
}

// A request that makes the engine take memory 12 s after it began: it is
// held to the stop however long it has been running, so the member is
// refused, its second and third tries never reach the engine (one member
// alone: one stop), and the model stays on.
func TestFix3Files_LateMemoryHitIsHeldToTheRunningRequest(t *testing.T) {
	t.Setenv(testutil.FakeEngineEnv, t.TempDir())
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, false)
	var eng *engine.Llama
	a.Node.NewEngine = func(id manifest.ID, _ *manifest.Manifest, path string) engine.Engine {
		eng = &engine.Llama{Binary: os.Args[0], ModelPath: path, Alias: string(id), Parallel: 2, Log: a.Log, MemoryLimit: 400 << 20,
			OnMemoryLimit:    func(err error, serving bool) { a.engineOverLimit(id, err, serving) },
			BeforeMemoryStop: func() { a.engineBeforeStop(id) }}
		return eng
	}
	if err := a.SetServe(ctxT(t), id, true); err != nil {
		t.Fatal(err)
	}
	join(t, a, b)
	join(t, a, c)
	body := func(content string) []byte {
		return []byte(`{"model":"tiny","messages":[{"role":"user","content":"` + content + `"}]}`)
	}
	hits := func() int {
		a.Node.mu.Lock()
		defer a.Node.mu.Unlock()
		return len(a.memHits[manifest.ID(id)])
	}
	// bob's request waits 12 s in the engine before it takes the memory.
	began := time.Now()
	if _, _, err := chat(t, b, "tiny", body("late boom")); err == nil {
		t.Fatal("the request that takes the engine's memory was answered")
	}
	waitFor(t, "the engine to be stopped", func() bool { return hits() == 1 })
	if d := time.Since(began); d < 12*time.Second {
		t.Fatalf("the engine was stopped %s after the request began; the test needs more than 10 s", d)
	}
	t.Logf("the engine was stopped %s after bob's request began", time.Since(began).Round(100*time.Millisecond))
	if left := a.Limits.RefusedFor(b.ID.ID.String()); left < 14*time.Minute {
		t.Fatalf("bob is refused for %s; want %s", left, memHitRefusal)
	}
	if left := a.Limits.RefusedFor(c.ID.ID.String()); left != 0 {
		t.Fatalf("carol, who had no request running, is refused for %s", left)
	}
	for began := time.Now(); eng.Health(ctxT(t)) != nil; time.Sleep(50 * time.Millisecond) {
		if time.Since(began) > 30*time.Second {
			t.Fatal("the engine did not come back in 30 s")
		}
	}
	for i := 0; i < 2; i++ {
		if _, _, err := chat(t, b, "tiny", body("late boom")); err == nil || !strings.Contains(err.Error(), "again in 15 minutes") {
			t.Fatalf("bob's next request: %v; want the refusal", err)
		}
	}
	rec, _ := a.Store.GetModel(id)
	if hits() != 1 || !rec.Serve || eng.Health(ctxT(t)) != nil {
		t.Fatalf("after bob's three requests: %d stops, model switched on %v, engine %v; want 1 stop and the model on", hits(), rec.Serve, eng.Health(ctxT(t)))
	}
	if _, text, err := chat(t, c, "tiny", body("hello")); err != nil || !strings.Contains(text, "choices") {
		t.Fatalf("carol is not served afterwards: %v", err)
	}
}

// What a peer may send as "response_format", "tools" and "tool_choice" is
// bounded in size, nesting and number; "grammar" and "json_schema" never
// reach the engine.
func TestFix3Files_SchemasOfPeersAreBounded(t *testing.T) {
	clamp := func(extra string) (string, error) {
		out, _, err := clampRequest([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]`+extra+`}`), "m", 100, engine.ChatCompletions)
		return string(out), err
	}
	deep := func(n int) string { return strings.Repeat(`{"a":`, n) + "1" + strings.Repeat("}", n) }
	tools := func(n int) string {
		return "[" + strings.TrimSuffix(strings.Repeat(`{"type":"function","function":{"name":"f","parameters":{"type":"object"}}},`, n), ",") + "]"
	}
	for name, extra := range map[string]string{
		"a large response_format":   `,"response_format":{"type":"json_schema","json_schema":{"description":"` + strings.Repeat("x", maxPeerSchemaBytes) + `"}}`,
		"a deep response_format":    `,"response_format":` + deep(maxPeerSchemaDepth+1),
		"deep tools":                `,"tools":[` + deep(maxPeerSchemaDepth) + `]`,
		"a deep tool_choice":        `,"tool_choice":` + deep(maxPeerSchemaDepth+1),
		"too many tools":            `,"tools":` + tools(maxPeerTools+1),
		"tools that are not a list": `,"tools":{"a":1}`,
	} {
		if _, err := clamp(extra); err == nil {
			t.Errorf("%s was passed on", name)
		}
	}
	for name, extra := range map[string]string{
		"an ordinary response_format": `,"response_format":{"type":"json_schema","json_schema":{"name":"x","schema":{"type":"object","properties":{"a":{"type":"string","description":"braces in text: {{{{[[[["}}}}}`,
		"nesting at the bound":        `,"response_format":` + deep(maxPeerSchemaDepth),
		"the most tools":              `,"tools":` + tools(maxPeerTools) + `,"tool_choice":"auto"`,
	} {
		if out, err := clamp(extra); err != nil || !strings.Contains(out, strings.Split(extra, `"`)[1]) {
			t.Errorf("%s was not passed on: %v", name, err)
		}
	}
	out, err := clamp(`,"grammar":"root ::= [a-z]+","json_schema":{"type":"object"}`)
	if err != nil || strings.Contains(out, "grammar") || strings.Contains(out, "json_schema") {
		t.Errorf("grammar or json_schema reached the engine: %s, %v", out, err)
	}
}

// The limit left under S16: a node whose speed cap is low (here 64 kB/s)
// never took a slot from a slow upload. Now it uses 3 of its 8 slots, so
// that each upload can get 21 kB/s, and an upload that takes less than
// one chunk (64 kB) in 15 s gives its slot to a member that asks.
// One member holds at most 2 of the 3.
//
// Four members ask for two pieces each and read 8 kB every 5 s. Stated
// bound: a member that asks once a second is given a slot within 45 s
// (what the stream's own buffers take at first counts as taken), and its
// piece of 512 kB arrives within 30 s more. Alone, the member gets the
// cap: 512 kB in 8.2 s.
func TestFix3Files_SlowReadersUnderALowSpeedCap(t *testing.T) {
	a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.Weights.UploadKBps = 64 })
	id := importModel(t, a, "big", 8<<20+512<<10, false) // two pieces and one of 512 kB
	var slow []*testNode
	for _, name := range []string{"m1", "m2", "m3", "m4"} {
		m := newNode(t, name, 0)
		join(t, a, m)
		slow = append(slow, m)
	}
	c := newNode(t, "carol", 0)
	join(t, a, c)
	g := a.groupID()
	piece := func(i uint32) *pb.WeightsRequest {
		return &pb.WeightsRequest{ModelId: id, GroupId: g, What: &pb.WeightsRequest_Piece{Piece: i}}
	}
	// ask asks for the last piece and reads it; it says how long the
	// piece took to arrive.
	ask := func() (pb.ErrorCode, time.Duration) {
		_, r := reviewP2PWeights(t, c, a, piece(2))
		var resp pb.WeightsResponse
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
			t.Fatalf("no answer to a piece request: %v", err)
		}
		began := time.Now()
		if resp.Error == 0 {
			if _, err := io.CopyN(io.Discard, r, int64(resp.PieceLen)); err != nil {
				t.Fatalf("carol's piece did not arrive: %v", err)
			}
		}
		return resp.Error, time.Since(began)
	}
	// Alone: the whole cap. 512 kB at 64 kB/s are 8.2 s; the first chunk
	// goes out at once, so a little less.
	code, took := ask()
	rate := float64(512<<10) / took.Seconds() / 1000
	t.Logf("alone: 512 kB in %s, %.0f kB/s of a cap of 64", took.Round(100*time.Millisecond), rate)
	if code != 0 || rate < 50 || rate > 80 {
		t.Fatalf("alone, carol was answered %s and sent %.0f kB/s; the cap is 64 kB/s", code, rate)
	}

	var cut, busy atomic.Int64
	stop := make(chan struct{})
	defer close(stop)
	for _, m := range slow {
		for i := 0; i < 2; i++ {
			s, r := reviewP2PWeights(t, m, a, piece(uint32(i)))
			_ = s.SetDeadline(time.Now().Add(5 * time.Minute))
			go func(r *bufio.Reader) {
				var resp pb.WeightsResponse
				if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil || resp.Error != 0 {
					busy.Add(1)
					return
				}
				buf := make([]byte, 8<<10)
				for {
					if _, err := io.ReadFull(r, buf); err != nil {
						cut.Add(1)
						return
					}
					select {
					case <-stop:
						return
					case <-time.After(5 * time.Second):
					}
				}
			}(r)
		}
	}
	time.Sleep(time.Second)
	if busy.Load() != 5 {
		t.Fatalf("%d of the 8 streams were refused at once; at a cap of 64 kB/s 3 slots are in use, so 5 should be", busy.Load())
	}
	began := time.Now()
	for {
		code, took = ask()
		if code == 0 {
			break
		}
		if time.Since(began) > 45*time.Second {
			t.Fatalf("four members that read 1.6 kB/s kept carol out for 45 s at a cap of 64 kB/s (answer %s; %d of their streams were cut)", code, cut.Load())
		}
		time.Sleep(time.Second)
	}
	t.Logf("with four slow members (%d of 8 streams refused at once, %d cut): carol got a slot after %s and her 512 kB in %s more",
		busy.Load(), cut.Load(), (time.Since(began) - took).Round(100*time.Millisecond), took.Round(100*time.Millisecond))
	if took > 30*time.Second {
		t.Errorf("carol's piece took %s", took)
	}
}

// Two honest members at a cap of 64 kB/s (3 slots, at most 2 for one
// member), each asking for pieces on two streams as a download does and
// reading as fast as they come. Stated bound: in 40 s each gets at least
// 400 kB (10 kB/s; an even split of the cap would be 1,280 kB each, and
// the member with one stream of three gets a third), and neither is ever
// without a stream that is being sent for more than 10 s.
func TestFix3Files_TwoMembersUnderALowSpeedCap(t *testing.T) {
	a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.Weights.UploadKBps = 64 })
	id := importModel(t, a, "big", 17<<20, false) // five pieces
	members := []*testNode{newNode(t, "bob", 0), newNode(t, "carol", 0)}
	for _, m := range members {
		join(t, a, m)
	}
	g := a.groupID()
	const d = 40 * time.Second
	var got [2]atomic.Int64
	var active [2]atomic.Int64
	var idle [2]atomic.Int64 // longest time with no stream being sent, ns
	stop := make(chan struct{})
	var wg sync.WaitGroup
	began := time.Now()
	for mi, m := range members {
		for w := 0; w < 2; w++ {
			wg.Add(1)
			go func(mi, w int, m *testNode) {
				defer wg.Done()
				for piece := uint32(mi*2 + w); time.Since(began) < d; {
					s, r := reviewP2PWeights(t, m, a, &pb.WeightsRequest{ModelId: id, GroupId: g, What: &pb.WeightsRequest_Piece{Piece: piece % 4}})
					_ = s.SetDeadline(began.Add(d))
					var resp pb.WeightsResponse
					if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil || resp.Error != 0 {
						_ = s.Close()
						select {
						case <-stop:
							return
						case <-time.After(time.Second): // BUSY: ask again
						}
						continue
					}
					active[mi].Add(1)
					buf := make([]byte, 16<<10)
					for {
						k, err := r.Read(buf)
						got[mi].Add(int64(k))
						if err != nil {
							break
						}
					}
					active[mi].Add(-1)
					_ = s.Reset()
				}
			}(mi, w, m)
		}
	}
	go func() {
		var since [2]time.Time
		for time.Since(began) < d {
			for mi := range members {
				if active[mi].Load() > 0 {
					since[mi] = time.Time{}
				} else if since[mi].IsZero() {
					since[mi] = time.Now()
				} else if gap := int64(time.Since(since[mi])); gap > idle[mi].Load() {
					idle[mi].Store(gap)
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	time.Sleep(d)
	close(stop)
	wg.Wait()
	total := got[0].Load() + got[1].Load()
	t.Logf("in %s at a cap of 64 kB/s: bob got %d kB, carol %d kB (%.0f kB/s together); longest time without a stream: bob %s, carol %s",
		d, got[0].Load()>>10, got[1].Load()>>10, float64(total)/d.Seconds()/1000,
		time.Duration(idle[0].Load()).Round(100*time.Millisecond), time.Duration(idle[1].Load()).Round(100*time.Millisecond))
	for mi, m := range members {
		if got[mi].Load() < 400<<10 {
			t.Errorf("%s got %d kB in %s", m.Cfg.NodeName, got[mi].Load()>>10, d)
		}
		if gap := time.Duration(idle[mi].Load()); gap > 10*time.Second {
			t.Errorf("%s was sent nothing on any stream for %s", m.Cfg.NodeName, gap)
		}
	}
	if rate := float64(total) / d.Seconds() / 1000; rate > 80 {
		t.Errorf("the two were sent %.0f kB/s together; the cap is 64 kB/s", rate)
	}
}
