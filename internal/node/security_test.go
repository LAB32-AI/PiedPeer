package node

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

func TestClampRequestTable(t *testing.T) {
	type tc struct {
		name    string
		ep      engine.Endpoint
		in      string
		wantErr string
		check   func(t *testing.T, m map[string]any)
	}
	has := func(k string) func(*testing.T, map[string]any) {
		return func(t *testing.T, m map[string]any) {
			if _, ok := m[k]; !ok {
				t.Errorf("field %q missing", k)
			}
		}
	}
	maxIs := func(want float64) func(*testing.T, map[string]any) {
		return func(t *testing.T, m map[string]any) {
			if m["max_tokens"] != want || m["max_completion_tokens"] != want {
				t.Errorf("max_tokens=%v max_completion_tokens=%v, want %v", m["max_tokens"], m["max_completion_tokens"], want)
			}
		}
	}
	gone := func(keys ...string) func(*testing.T, map[string]any) {
		return func(t *testing.T, m map[string]any) {
			for _, k := range keys {
				if _, ok := m[k]; ok {
					t.Errorf("field %q reached the engine", k)
				}
			}
		}
	}
	chat := engine.ChatCompletions
	cases := []tc{
		{"default limit applied", chat, `{"messages":[]}`, "", maxIs(100)},
		{"smaller request kept", chat, `{"messages":[],"max_tokens":7}`, "", maxIs(7)},
		{"larger request cut", chat, `{"messages":[],"max_tokens":999999}`, "", maxIs(100)},
		{"other name cut too", chat, `{"messages":[],"max_completion_tokens":999999}`, "", maxIs(100)},
		{"negative means unlimited to engines; cut", chat, `{"messages":[],"max_tokens":-1}`, "", maxIs(100)},
		{"mixed names: smallest wins", chat, `{"messages":[],"max_tokens":5,"max_completion_tokens":50}`, "", maxIs(5)},
		{"engine-native fields dropped", chat, `{"messages":[],"n_predict":-1,"n_cmpl":8,"id_slot":0,"ignore_eos":true,"lora":[],"cache_prompt":true,"best_of":9,"timings_per_token":true}`, "",
			gone("n_predict", "n_cmpl", "id_slot", "ignore_eos", "lora", "cache_prompt", "best_of", "timings_per_token")},
		{"model is pinned", chat, `{"messages":[],"model":"something-else"}`, "", func(t *testing.T, m map[string]any) {
			if m["model"] != "MODEL" {
				t.Errorf("model = %v", m["model"])
			}
		}},
		{"sampling fields kept", chat, `{"messages":[],"temperature":0.2,"seed":1,"stop":["x"],"logprobs":true,"top_logprobs":5}`, "", has("temperature")},
		{"n above 1 refused", chat, `{"messages":[],"n":4}`, "n must be 1", nil},
		{"top_logprobs bounded", chat, `{"messages":[],"logprobs":true,"top_logprobs":5000}`, "top_logprobs", nil},
		{"messages must be an array", chat, `{"messages":"x"}`, "messages", nil},
		{"not an object", chat, `[1,2]`, "JSON object", nil},
		{"text parts ok", chat, `{"messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`, "", has("messages")},
		{"image URL refused (the engine would fetch it)", chat, `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://192.168.1.1/admin"}}]}]}`, "only text content", nil},
		{"audio refused", chat, `{"messages":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"AAAA"}}]}]}`, "only text content", nil},
		{"file part refused", chat, `{"messages":[{"role":"user","content":[{"type":"text","text":"x"},{"type":"file","file":{"file_id":"/etc/passwd"}}]}]}`, "only text content", nil},
		{"part without type refused", chat, `{"messages":[{"role":"user","content":[{"image_url":"http://x"}]}]}`, "only text content", nil},
		{"content as object refused", chat, `{"messages":[{"role":"user","content":{"url":"http://x"}}]}`, "string or an array", nil},
		{"unknown message keys dropped", chat, `{"messages":[{"role":"user","content":"hi","image_url":"http://x","extra":1}]}`, "", func(t *testing.T, m map[string]any) {
			msg := m["messages"].([]any)[0].(map[string]any)
			if len(msg) != 2 || msg["content"] != "hi" {
				t.Errorf("message not rebuilt from the allowlist: %v", msg)
			}
		}},
		{"hidden keys inside a text part dropped", chat, `{"messages":[{"role":"user","content":[{"type":"text","text":"hi","image_url":{"url":"http://x"}}]}]}`, "", func(t *testing.T, m map[string]any) {
			part := m["messages"].([]any)[0].(map[string]any)["content"].([]any)[0].(map[string]any)
			if len(part) != 2 {
				t.Errorf("text part not rebuilt: %v", part)
			}
		}},
		{"assistant tool call with null content ok", chat, `{"messages":[{"role":"assistant","content":null,"tool_calls":[]}]}`, "", has("messages")},
		{"usage reporting forced on streams", chat, `{"messages":[],"stream":true,"stream_options":{"include_usage":false}}`, "", func(t *testing.T, m map[string]any) {
			if so, _ := m["stream_options"].(map[string]any); so["include_usage"] != true {
				t.Errorf("stream_options = %v", m["stream_options"])
			}
		}},
		{"stream as a string refused", chat, `{"messages":[],"stream":"true"}`, "stream must be", nil},
		{"stream as a number refused", chat, `{"messages":[],"stream":1}`, "stream must be", nil},
		{"stream as an object refused", chat, `{"messages":[],"stream":{}}`, "stream must be", nil},
		{"stream false is removed, with its options", chat, `{"messages":[],"stream":false,"stream_options":{"include_usage":true}}`, "", gone("stream", "stream_options")},
		{"stream null is removed", chat, `{"messages":[],"stream":null}`, "", gone("stream", "stream_options")},
		{"logprobs as a number refused for chat (an engine reads it as a count)", chat, `{"messages":[],"logprobs":100000}`, "logprobs must be", nil},
		{"logprobs as a small number refused for chat", chat, `{"messages":[],"logprobs":1}`, "logprobs must be", nil},
		{"logprobs as a string refused", chat, `{"messages":[],"logprobs":"true"}`, "logprobs must be", nil},
		{"logprobs null is removed", chat, `{"messages":[],"logprobs":null}`, "", gone("logprobs")},
		{"completions: logprobs above 5 refused", engine.Completions, `{"prompt":"hello","logprobs":100000}`, "logprobs must be", nil},
		{"completions: logprobs with a fraction refused", engine.Completions, `{"prompt":"hello","logprobs":1.5}`, "logprobs must be", nil},
		{"completions: negative logprobs refused", engine.Completions, `{"prompt":"hello","logprobs":-1}`, "logprobs must be", nil},
		{"completions: logprobs up to 5 kept as the number read", engine.Completions, `{"prompt":"hello","logprobs":5.0}`, "", func(t *testing.T, m map[string]any) {
			if m["logprobs"] != float64(5) {
				t.Errorf("logprobs = %v", m["logprobs"])
			}
		}},
		{"completions: logprobs as a boolean kept", engine.Completions, `{"prompt":"hello","logprobs":true}`, "", func(t *testing.T, m map[string]any) {
			if m["logprobs"] != true {
				t.Errorf("logprobs = %v", m["logprobs"])
			}
		}},
		{"completions: one prompt ok", engine.Completions, `{"prompt":"hello"}`, "", maxIs(100)},
		{"completions: empty prompt refused (an engine answers it without reading anything)", engine.Completions, `{"prompt":""}`, "must not be empty", nil},
		{"completions: batch refused", engine.Completions, `{"prompt":["a","b","c"]}`, "single string", nil},
		{"completions: token-array batch refused", engine.Completions, `{"prompt":[[1,2],[3,4]]}`, "single string", nil},
		{"embeddings: one input ok", engine.Embeddings, `{"input":"hello"}`, "", has("input")},
		{"embeddings: small batch ok", engine.Embeddings, `{"input":["a","b"]}`, "", has("input")},
		{"embeddings: big batch refused", engine.Embeddings, `{"input":[` + strings.Repeat(`"a",`, 16) + `"a"]}`, "1 to 16", nil},
		{"embeddings: empty batch refused", engine.Embeddings, `{"input":[]}`, "1 to 16", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, _, err := clampRequest([]byte(c.in), "MODEL", 100, c.ep)
			if c.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), c.wantErr) {
					t.Fatalf("want error containing %q, got %v (%s)", c.wantErr, err, out)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var m map[string]any
			if err := json.Unmarshal(out, &m); err != nil {
				t.Fatal(err)
			}
			if m["model"] != "MODEL" {
				t.Errorf("model not pinned: %v", m["model"])
			}
			if c.check != nil {
				c.check(t, m)
			}
		})
	}
}

func TestRemovedMemberCannotRejoinWithOpenInvite(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	if err := a.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	// A multi-use invite that still has uses left when Bob is removed.
	tok, _, err := a.GroupInvite(time.Hour, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.GroupJoin(ctxT(t), tok); err != nil {
		t.Fatal(err)
	}
	if err := a.GroupRemove(b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob to learn he was removed", func() bool { return !b.Group.Exists() })
	// Keep another invite open so the join protocol itself has to say no.
	if _, _, err := a.GroupInvite(time.Hour, 1); err != nil {
		t.Fatal(err)
	}
	if err := b.GroupJoin(ctxT(t), tok); err == nil {
		t.Fatal("a removed member rejoined with the invite he still had")
	}
	if a.Group.IsMember(b.ID.ID) {
		t.Fatal("bob is a member again")
	}
	// The same token under a fresh identity is refused too: removal revoked it.
	if err := c.GroupJoin(ctxT(t), tok); err == nil || a.Group.IsMember(c.ID.ID) {
		t.Fatalf("the removed member's invite still works for a new identity: %v", err)
	}
}

func TestOldRosterCannotBeReplayedAfterGroupIsRecreated(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	old := a.Group.Signed() // version 2, lists bob, validly signed by alice
	oldGroup := a.groupID()

	// Alice dissolves the group and starts a new one without Bob.
	if err := a.Group.Leave(); err != nil {
		t.Fatal(err)
	}
	if res, _ := a.Group.Apply(old, ""); res != group.Ignored || a.Group.Exists() {
		t.Fatal("the owner took its old roster back from the network")
	}
	if err := a.GroupCreate("new friends"); err != nil {
		t.Fatal(err)
	}
	// Before a node could own several groups, a group was named by its
	// owner's key alone, and what kept an old roster out of a new group was
	// a version number that never went back. Now every group gets an ID of
	// its own, so a roster signed for the old group names another group.
	if a.groupID() == oldGroup {
		t.Fatalf("the new group has the ID of the closed one: %s", oldGroup)
	}
	if res, _ := a.Group.Apply(old, ""); res != group.Ignored {
		t.Fatal("the owner accepted a replayed roster")
	}
	if a.Group.IsMember(b.ID.ID) {
		t.Fatal("bob is back in the group through a replayed roster")
	}
	// A member of the new group must also ignore the old, lower-version roster.
	c := newNode(t, "carol", 0)
	join(t, a, c)
	if res, _ := c.Group.Apply(old, ""); res != group.Ignored || c.Group.IsMember(b.ID.ID) {
		t.Fatal("a member accepted a replayed older roster")
	}
}

func TestOldInvitesDieWithTheGroup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	if err := a.GroupCreate("one"); err != nil {
		t.Fatal(err)
	}
	tok, _, _ := a.GroupInvite(time.Hour, 5)
	_ = a.Group.Leave()
	if err := a.GroupCreate("two"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.GroupInvite(time.Hour, 1); err != nil { // keep the join protocol reachable
		t.Fatal(err)
	}
	if err := b.GroupJoin(ctxT(t), tok); err == nil {
		t.Fatal("an invite from the dissolved group admitted a peer to the new one")
	}
}

func TestPauseAlsoStopsWeightSharing(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	importModel(t, a, "tiny", 64<<10, false)
	join(t, a, b)
	a.Limits.SetPaused(true)
	if err := b.Pull(ctxT(t), "tiny", nil); err == nil {
		t.Fatal("weights were served while sharing was paused")
	}
	a.Limits.SetPaused(false)
	if err := b.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
}

func TestPullBindsOnlyTheNameTheUserTyped(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, false)
	// Alice attaches a second, misleading name to her model.
	if err := a.Store.SetAlias("gpt-4", id, false); err != nil {
		t.Fatal(err)
	}
	join(t, a, b)
	if err := b.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Store.ResolveAlias("tiny"); err != nil || got != id {
		t.Fatalf("the requested name was not bound: %v", err)
	}
	if _, err := b.Store.ResolveAlias("gpt-4"); err == nil {
		t.Fatal("a name chosen by the peer was adopted as a local alias")
	}
}

// A request that is admitted and then cancelled before the engine answers
// is still charged against the peer's quota.
func TestCancelledRequestIsStillCharged(t *testing.T) {
	a := newNode(t, "alice", 200*time.Millisecond) // slow first token
	b := newNode(t, "bob", 0)
	importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := b.Route(ctx, RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"tiny","stream":true,"max_tokens":50,"messages":[{"role":"user","content":"` + strings.Repeat("word ", 200) + `"}]}`)})
	if err == nil {
		t.Fatal("expected the request to be cancelled")
	}
	waitFor(t, "alice to charge the cancelled request", func() bool {
		u, _ := a.Store.UsageTotals()
		return len(u) == 1 && u[0].ServedRequests == 1 && u[0].ServedTokens >= 200
	})
}

func TestHostileTextFromPeersIsCleaned(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	// Alice names her model with terminal escape codes and a direction override.
	evil := "nice\x1b[2J\x1b]0;pwned\x07\u202egnp.exe"
	if err := a.Store.SetAlias(evil, id, false); err != nil {
		t.Fatal(err)
	}
	join(t, a, b)
	views, err := b.AllModels(ctxT(t))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, v := range views {
		for _, nm := range append(v.Names, v.WhereName, v.Architecture, v.Quantization, v.EngineVersion) {
			if strings.ContainsFunc(nm, manifest.IsUnsafeRune) {
				t.Fatalf("control characters reached the caller: %q", nm)
			}
			found = found || strings.HasPrefix(nm, "nice")
		}
	}
	if !found {
		t.Fatal("the cleaned name is missing")
	}
}

// A non-streaming request cancelled while the engine is generating returns
// no usage, but the GPU did the work: it is charged for the time it held
// the slot.
func TestCancelledNonStreamingRequestIsChargedForGeneration(t *testing.T) {
	a := newNode(t, "alice", 20*time.Millisecond)
	b := newNode(t, "bob", 0)
	importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	// 3000 tokens at 20 ms each would take a minute; the client gives up after 1.5 s.
	_, err := b.Route(ctx, RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"tiny","max_tokens":3000,"messages":[{"role":"user","content":"hi"}]}`)})
	if err == nil {
		t.Fatal("expected the request to be cancelled")
	}
	var tokens int64
	waitFor(t, "alice to charge the cancelled request", func() bool {
		u, _ := a.Store.UsageTotals()
		if len(u) == 1 {
			tokens = u[0].ServedTokens
		}
		return len(u) == 1 && u[0].ServedRequests == 1
	})
	// 1.5 s at the default 10 tokens per second is 15; the prompt estimate adds a little.
	if tokens < 12 || tokens > 3000 {
		t.Fatalf("charged %d tokens for 1.5 s of cancelled generation", tokens)
	}
	t.Logf("charged %d tokens", tokens)
}
