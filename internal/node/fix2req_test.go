package node

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Tests of the repairs after the second security review, inference path.

// fix2ReqAnswer is an engine's whole answer of about size bytes that
// reports 5 prompt tokens and 64 generated ones.
func fix2ReqAnswer(size int) []byte {
	b, _ := json.Marshal(map[string]any{"id": "x", "object": "chat.completion",
		"choices": []any{map[string]any{"index": 0, "finish_reason": "length", "message": map[string]any{"role": "assistant", "content": strings.Repeat("word ", size/5)}}},
		"usage":   map[string]any{"prompt_tokens": 5, "completion_tokens": 64, "total_tokens": 69}})
	return b
}

// fix2ReqServe makes n answer every request at once with answer.
func fix2ReqServe(n *testNode, answer []byte) {
	n.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
		return &rev2RouteEngine{slots: 2, do: func(context.Context, engine.Endpoint, []byte) (*engine.Response, error) {
			return &engine.Response{Status: 200, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(string(answer)))}, nil
		}}
	}
}

const fix2ReqBody = `{"model":"x","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}`

// fix2ReqAsk sends a request from one node to another on a stream of the
// test's own, so that the test decides when the answer is read.
func fix2ReqAsk(t *testing.T, from, to *testNode, model string) (network.Stream, *bufio.Reader) {
	t.Helper()
	return fix2ReqAskIn(t, from, to, to.groupID(), model)
}

func fix2ReqAskIn(t *testing.T, from, to *testNode, groupID, model string) (network.Stream, *bufio.Reader) {
	t.Helper()
	s, err := from.Host.H.NewStream(ctxT(t), to.ID.ID, reviewP2PPID(to, "infer"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Reset() })
	if _, err := protodelim.MarshalTo(s, &pb.InferRequest{ModelId: model, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: groupID, Body: []byte(fix2ReqBody)}); err != nil {
		t.Fatal(err)
	}
	return s, bufio.NewReaderSize(s, 4<<10)
}

func fix2ReqFrame(s network.Stream, rd *bufio.Reader, wait time.Duration) (*pb.InferFrame, error) {
	var f pb.InferFrame
	_ = s.SetReadDeadline(time.Now().Add(wait))
	err := (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(rd, &f)
	return &f, err
}

// A member that does not read its answer: the request is charged in full
// when the engine has ended, the slot is free for another member, and the
// member itself has no second request until it took the first answer.
// Then it gets the whole answer.
func TestFix2ReqUnreadAnswerIsChargedAndKeepsOnlyTheMembersOwnPlace(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	answer := fix2ReqAnswer(600 << 10) // more than a stream takes unread; the usage scanner reads up to 1 MiB
	fix2ReqServe(a, answer)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	join(t, a, c)

	s, rd := fix2ReqAsk(t, b, a, id)
	for {
		f, err := fix2ReqFrame(s, rd, 10*time.Second)
		if err != nil || f.GetError() != nil {
			t.Fatalf("before the head: %v %v", err, f.GetError())
		}
		if f.GetHead() != nil {
			break
		}
	}
	waitFor(t, "the slot to be given back", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
	if got, _ := a.Store.ServedTokensToday(a.groupID(), b.ID.ID.String()); got != 69 {
		t.Fatalf("bob was charged %d tokens while its answer waits; the engine reported 69", got)
	}
	if n := a.unsent.Load(); n <= 0 || n > int64(len(answer)) {
		t.Fatalf("%d bytes are counted as waiting to be sent, of an answer of %d", n, len(answer))
	}
	// Bob's second request, while the first answer is on its way.
	s2, rd2 := fix2ReqAsk(t, b, a, id)
	f, err := fix2ReqFrame(s2, rd2, 10*time.Second)
	if err != nil || f.GetError() == nil || f.GetError().Code != pb.ErrorCode_BUSY || !strings.Contains(f.GetError().Message, "concurrency limit") {
		t.Fatalf("bob's second request: %v %v; it should be refused under bob's own limit of requests at once", err, f)
	}
	// Carol is served.
	res, err := c.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Policy: PolicyGroup, Body: []byte(fix2ReqBody)})
	if err != nil {
		t.Fatalf("carol, while bob does not read: %v", err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	// Bob reads now: the whole answer, as a member gets it.
	var got []byte
	for {
		f, err := fix2ReqFrame(s, rd, 10*time.Second)
		if err != nil || f.GetError() != nil {
			t.Fatalf("after %d bytes: %v %v", len(got), err, f.GetError())
		}
		if f.GetDone() != nil {
			break
		}
		got = append(got, f.GetData()...)
	}
	want, err := cleanAnswer(answer)
	if err != nil || string(got) != string(want) {
		t.Fatalf("bob read %d bytes, the answer for a member has %d (%v)", len(got), len(want), err)
	}
	_ = s.Close()
	waitFor(t, "bob's place to be free again", func() bool {
		res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Policy: PolicyGroup, Body: []byte(fix2ReqBody)})
		if err != nil {
			return false
		}
		res.Body.Close()
		return true
	})
	waitFor(t, "nothing to be counted as waiting", func() bool { return a.unsent.Load() == 0 })
}

// When the answers that wait after their slot went back have reached
// maxUnsentAnswers, the next one keeps its slot until it is sent.
func TestFix2ReqUnreadAnswerKeepsItsSlotWhenTooMuchWaits(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	fix2ReqServe(a, fix2ReqAnswer(600<<10))
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	a.unsent.Store(maxUnsentAnswers) // as if other answers waited

	s, rd := fix2ReqAsk(t, b, a, id)
	waitFor(t, "bob to be charged", func() bool {
		got, _ := a.Store.ServedTokensToday(a.groupID(), b.ID.ID.String())
		return got == 69
	})
	time.Sleep(500 * time.Millisecond)
	if _, remote := a.Limits.Active(id); remote != 1 {
		t.Fatalf("%d slots are held; the answer does not fit into what may wait, so it keeps its slot", remote)
	}
	for {
		f, err := fix2ReqFrame(s, rd, 10*time.Second)
		if err != nil || f.GetError() != nil {
			t.Fatalf("%v %v", err, f.GetError())
		}
		if f.GetDone() != nil {
			break
		}
	}
	waitFor(t, "the slot to be given back", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
	if n := a.unsent.Load(); n != maxUnsentAnswers {
		t.Fatalf("%d bytes counted as waiting, %d before", n, int64(maxUnsentAnswers))
	}
}

// A member that takes nothing of its answer is given up: after the 30
// seconds every answer has, and the time the bytes that were written take
// at 4 kB a second (about 256 kB fit into the stream's window).
func TestFix2ReqReaderBelowTheFloorIsCut(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about 110 s")
	}
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	fix2ReqServe(a, fix2ReqAnswer(2<<20))
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	s, rd := fix2ReqAsk(t, b, a, id)
	start := time.Now()
	if f, err := fix2ReqFrame(s, rd, 10*time.Second); err != nil || f.GetAccepted() == nil {
		t.Fatalf("%v %v", err, f)
	}
	waitFor(t, "the slot to be given back", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })
	// Nothing is read. The node ends the stream.
	deadline := time.Now().Add(4 * time.Minute)
	for a.unsent.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("after %s the answer still waits for a member that reads nothing", time.Since(start).Round(time.Second))
		}
		time.Sleep(200 * time.Millisecond)
	}
	took := time.Since(start)
	if took < 60*time.Second {
		t.Fatalf("the member was given up after %s: sooner than 30 s and what was written at 4 kB/s", took.Round(time.Second))
	}
	t.Logf("a member that reads nothing was given up after %s", took.Round(time.Second))
	read := 0
	for {
		f, err := fix2ReqFrame(s, rd, 5*time.Second)
		if err != nil {
			break
		}
		if f.GetDone() != nil {
			t.Fatal("the answer ended in order")
		}
		read += len(f.GetData())
	}
	if read >= 2<<20 {
		t.Fatalf("%d bytes were read after the node gave up", read)
	}
	// Bob's place is free again.
	waitFor(t, "bob's place to be free again", func() bool {
		s2, rd2 := fix2ReqAsk(t, b, a, id)
		f, err := fix2ReqFrame(s2, rd2, 5*time.Second)
		_ = s2.Reset()
		return err == nil && f.GetAccepted() != nil
	})
}

// fix2ReqHead reads up to the head of an answer.
func fix2ReqHead(t *testing.T, s network.Stream, rd *bufio.Reader) {
	t.Helper()
	for {
		f, err := fix2ReqFrame(s, rd, 10*time.Second)
		if err != nil || f.GetError() != nil {
			t.Fatalf("before the head: %v %v", err, f.GetError())
		}
		if f.GetHead() != nil {
			return
		}
	}
}

// A member that takes the first megabyte of its answer at once and then
// nothing is given up within the stall limit of two minutes; what it took
// before earns it no longer wait (30 s and 1.3 MB at 4 kB/s would be
// more than five minutes).
func TestFix2ReqReaderThatStopsIsCutWithinTheStallLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about 125 s")
	}
	t.Parallel()
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	fix2ReqServe(a, fix2ReqAnswer(3<<20))
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	s, rd := fix2ReqAsk(t, b, a, id)
	fix2ReqHead(t, s, rd)
	for read := 0; read < 1<<20; {
		f, err := fix2ReqFrame(s, rd, 10*time.Second)
		if err != nil || f.GetData() == nil {
			t.Fatalf("after %d bytes: %v %v", read, err, f)
		}
		read += len(f.GetData())
	}
	stopped := time.Now()
	deadline := stopped.Add(150 * time.Second)
	for a.unsent.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s after the member stopped reading its answer still waits for it", time.Since(stopped).Round(time.Second))
		}
		time.Sleep(200 * time.Millisecond)
	}
	if took := time.Since(stopped); took < 100*time.Second {
		t.Fatalf("the member was given up %s after it stopped reading; the stall limit is two minutes", took.Round(time.Second))
	} else {
		t.Logf("given up %s after it stopped reading", took.Round(time.Second))
	}
}

// A member that reads steadily at 8 kB a second, twice the floor, gets
// its whole answer: the writer waits several times for half a stream
// window to be read, 16 seconds each time.
func TestFix2ReqReaderAtTwiceTheFloorIsNotCut(t *testing.T) {
	if testing.Short() {
		t.Skip("takes about 90 s")
	}
	t.Parallel()
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	answer := fix2ReqAnswer(700 << 10)
	fix2ReqServe(a, answer)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	s, rd := fix2ReqAsk(t, b, a, id)
	// The frames are read from the stream in steps of 2 kB every quarter
	// of a second.
	slow := bufio.NewReaderSize(readerFunc(func(p []byte) (int, error) {
		time.Sleep(250 * time.Millisecond)
		return rd.Read(p[:min(len(p), 2<<10)])
	}), 2<<10)
	start := time.Now()
	var got []byte
	for {
		var f pb.InferFrame
		_ = s.SetReadDeadline(time.Now().Add(time.Minute))
		if err := (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(slow, &f); err != nil {
			t.Fatalf("after %s and %d bytes at 8 kB/s: %v", time.Since(start).Round(time.Second), len(got), err)
		}
		if f.GetError() != nil {
			t.Fatalf("after %d bytes: %v", len(got), f.GetError())
		}
		if f.GetDone() != nil {
			break
		}
		got = append(got, f.GetData()...)
	}
	want, _ := cleanAnswer(answer)
	if string(got) != string(want) {
		t.Fatalf("%d bytes read, the answer has %d", len(got), len(want))
	}
	t.Logf("%d bytes in %s", len(got), time.Since(start).Round(time.Second))
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// While a write of the answer waits for a member that takes nothing, the
// request ends at once when the member cancels it, and when the member
// is removed from the group: the stream, the goroutines and the answer
// that was held are gone.
func TestFix2ReqCancelEndsAWriteThatWaits(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	fix2ReqServe(a, fix2ReqAnswer(2<<20))
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	// Bob is in a second group of alice's, so that the connection stays
	// when bob is removed from the first: only the request is cancelled.
	first := a.groupID()
	joinGroup(t, a, newGroup(t, a, "second", true), b, false)
	inferStreams := func() int {
		k := 0
		for _, c := range a.Host.H.Network().Conns() {
			for _, st := range c.GetStreams() {
				if st.Protocol() == reviewP2PPID(a, "infer") {
					k++
				}
			}
		}
		return k
	}
	// One request from its beginning to its end, so that what starts with
	// the first request is not counted below.
	res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Policy: PolicyGroup, Body: []byte(fix2ReqBody)})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	waitFor(t, "the first request to end", func() bool { return inferStreams() == 0 && a.unsent.Load() == 0 })
	time.Sleep(time.Second)
	before := runtime.NumGoroutine()

	for _, how := range []string{"the member cancels", "the member is removed from the group"} {
		s, rd := fix2ReqAskIn(t, b, a, first, id)
		fix2ReqHead(t, s, rd)
		waitFor(t, "the answer to wait", func() bool { return a.unsent.Load() > 1<<20 })
		time.Sleep(time.Second) // the write waits now: the stream's window is full
		if inferStreams() != 1 {
			t.Fatalf("%d inference streams", inferStreams())
		}
		start := time.Now()
		if how == "the member cancels" {
			_ = s.Reset()
		} else {
			if err := a.Node.GroupRemove(first, b.ID.ID.String()); err != nil {
				t.Fatal(err)
			}
			if len(a.Host.H.Network().ConnsToPeer(b.ID.ID)) == 0 {
				t.Fatal("the connection was closed: this would not show that the write is ended")
			}
		}
		for a.unsent.Load() != 0 || inferStreams() != 0 || runtime.NumGoroutine() > before {
			if time.Since(start) > 5*time.Second {
				t.Fatalf("%s: 5 s later %d bytes of the answer are held, %d inference streams are open, %d goroutines run (%d before)",
					how, a.unsent.Load(), inferStreams(), runtime.NumGoroutine(), before)
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Logf("%s: all gone after %s", how, time.Since(start).Round(time.Millisecond))
	}
}

// Every part of a chat message that is not plain text is refused, at
// every role: an engine may fetch what such a part names (this build of
// llama-server fetches http(s) URLs of media). The same holds for the
// request a node sends to a member.
func TestFix2ReqOnlyTextPartsPass(t *testing.T) {
	parts := []string{
		`{"type":"image_url","image_url":{"url":"http://127.0.0.1:1/x.png"}}`,
		`{"type":"image_url","image_url":"http://127.0.0.1:1/x.png"}`,
		`{"type":"input_audio","input_audio":{"data":"AAAA","format":"wav"}}`,
		`{"type":"audio_url","audio_url":{"url":"http://127.0.0.1:1/x.wav"}}`,
		`{"type":"file","file":{"file_id":"f","file_data":"AAAA"}}`,
		`{"type":"video_url","video_url":{"url":"http://127.0.0.1:1/x.mp4"}}`,
		`{"type":"input_image","image_url":"http://127.0.0.1:1/x.png"}`,
		`{"type":"media_marker"}`,
		`{"type":"text"}`,
		`{"type":"text","text":{"url":"http://127.0.0.1:1/"}}`,
		`{"text":"no type"}`,
		`{"type":"TEXT","text":"a"}`,
		`{"type":["text"],"text":"a"}`,
		`"a string in the array"`,
	}
	for _, role := range []string{"system", "developer", "user", "assistant", "tool", "function", ""} {
		for _, part := range parts {
			contents := []string{`[` + part + `]`, `[{"type":"text","text":"a"},` + part + `]`}
			if part[0] == '{' {
				contents = append(contents, part) // the part in place of the content
			}
			for _, content := range contents {
				body := `{"messages":[{"role":"user","content":"first"},{"role":"` + role + `","content":` + content + `}]}`
				for _, maxOut := range []int{0, 64} {
					if out, _, err := clampRequest([]byte(body), "m", maxOut, engine.ChatCompletions); err == nil {
						t.Errorf("role %q, content %s: passed as %s", role, content, out)
					}
				}
			}
		}
	}
	// Text parts pass, and of a text part only its type and text.
	out, _, err := clampRequest([]byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"a","image_url":{"url":"http://127.0.0.1:1/"},"cache_control":{}}],"image_url":"x"}]}`), "m", 64, engine.ChatCompletions)
	if err != nil || strings.Contains(string(out), "image_url") || strings.Contains(string(out), "cache_control") {
		t.Fatalf("%s %v", out, err)
	}
	// Completions and embeddings take strings only.
	for _, c := range []struct {
		ep   engine.Endpoint
		body string
	}{
		{engine.Completions, `{"prompt":{"prompt_string":"<__media__>","multimodal_data":["AAAA"]}}`},
		{engine.Completions, `{"prompt":["a",{"type":"image_url"}]}`},
		{engine.Embeddings, `{"input":[{"type":"image_url","image_url":{"url":"http://127.0.0.1:1/"}}]}`},
		{engine.Embeddings, `{"input":{"image":"AAAA"}}`},
	} {
		if out, _, err := clampRequest([]byte(c.body), "m", 64, c.ep); err == nil {
			t.Errorf("%s: passed as %s", c.body, out)
		}
	}
}

// What a member would refuse is refused before it is sent, in the
// member's words; the node's own engine still gets the client's request
// as it came. A request that passes arrives without the fields a member
// drops, and markup in a prompt does not make it longer.
func TestFix2ReqRequestIsRebuiltBeforeItGoesToAMember(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	var got [][]byte
	a.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
		return &rev2RouteEngine{slots: 2, do: func(_ context.Context, _ engine.Endpoint, body []byte) (*engine.Response, error) {
			got = append(got, body)
			return &engine.Response{Status: 200, ContentType: "application/json", Body: io.NopCloser(strings.NewReader(string(fix2ReqAnswer(100))))}, nil
		}}
	}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	picture := `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,UElDVFVSRQ=="}}]}]}`
	_, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(picture)})
	if err == nil || !strings.Contains(err.Error(), "bad_request: message 0: only text content is accepted for requests served to peers") || !strings.Contains(err.Error(), "not sent") {
		t.Fatalf("a picture for a member: %v", err)
	}
	if len(got) != 0 {
		t.Fatal("the member's engine was asked")
	}
	// The owner's own engine gets the picture.
	res, err := a.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(picture)})
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if len(got) != 1 || !strings.Contains(string(got[0]), "UElDVFVSRQ==") {
		t.Fatalf("the node's own engine got %d requests", len(got))
	}
	// A request with markup: what bob sends is no longer than what its client sent.
	markup := strings.Repeat("<b>&</b>", 1000)
	body := []byte(`{"model":"x","max_tokens":2,"user":"mary","messages":[{"role":"user","content":"` + markup + `"}]}`)
	sent, _, err := clampRequest(body, id, 0, engine.ChatCompletions)
	if err != nil || len(sent) > len(body)+len(id) || strings.Contains(string(sent), "mary") {
		t.Fatalf("%d bytes from the client, %d to the member (%v)", len(body), len(sent), err)
	}
	res, err = b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: body})
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	var m struct {
		Messages []struct{ Content string }
	}
	if len(got) != 2 || json.Unmarshal(got[1], &m) != nil || len(m.Messages) != 1 || m.Messages[0].Content != markup || strings.Contains(string(got[1]), "mary") {
		t.Fatalf("the member's engine got %d requests; the last: %.200s", len(got), got[len(got)-1])
	}
}

// A node whose engine is of kind "openai" and that shares a model with a
// group says once at start that it cannot keep the other server's prompt
// cache apart (finding R2-ROUTE-5); the line names the kind and nothing
// else of the engine's settings.
func TestFix2ReqWarnsAboutASharedUpstreamEngine(t *testing.T) {
	a := newNode(t, "alice", 0)
	importModel(t, a, "tiny", 64<<10, false)
	importModel(t, a, "tiny2", 64<<10, false)
	log := &rev2P2PLog{}
	a.Node.Log = slog.New(slog.NewTextHandler(log, nil))
	a.Node.Cfg.Engine.BaseURL = "https://user:pass-in-url@upstream.example/v1"
	a.Node.Cfg.Engine.APIKey = "sk-key-of-upstream"
	const line = "cannot keep that server's prompt cache apart"

	a.Node.Cfg.Engine.Kind = "openai"
	a.StartEngines()
	if n, _ := log.lines(line); n != 0 {
		t.Fatal("warned although the node is in no group")
	}
	newGroup(t, a, "private", false) // nothing shared
	a.StartEngines()
	if n, _ := log.lines(line); n != 0 {
		t.Fatal("warned although no model is shared with a group")
	}
	newGroup(t, a, "one", true)
	newGroup(t, a, "two", true)
	a.Node.Cfg.Engine.Kind = "fake"
	a.StartEngines()
	if n, _ := log.lines(line); n != 0 {
		t.Fatal("warned for an engine the node runs itself")
	}
	a.Node.Cfg.Engine.Kind = "openai"
	a.StartEngines()
	if n, _ := log.lines(line); n != 1 {
		t.Fatalf("%d warning lines, want 1", n)
	}
	if n, _ := log.lines("engine_kind=openai"); n != 1 {
		t.Fatal("the line does not name the engine's kind")
	}
	for _, secret := range []string{"pass-in-url", "upstream.example", "sk-key-of-upstream", "user:"} {
		if n, _ := log.lines(secret); n != 0 {
			t.Fatalf("the log holds %q", secret)
		}
	}
}

// A large request that is still on its way when it was written: the
// member here takes it 6.5 seconds after bob's write returned (the body
// fits the stream's window, so the write returns at once), then accepts
// and answers. Bob waits for it: 5 s and 240 kB at 64 kB/s. A small
// request that is taken as late is given up after 5 s, as before.
func TestFix2ReqFirstAcceptedWaitsForALargeBody(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	a.Host.H.SetStreamHandler(reviewP2PPID(a, "infer"), func(s network.Stream) {
		defer s.Close()
		time.Sleep(6500 * time.Millisecond)
		_ = s.SetDeadline(time.Now().Add(20 * time.Second))
		var req pb.InferRequest
		if (protodelim.UnmarshalOptions{MaxSize: 8 << 20}).UnmarshalFrom(bufio.NewReader(s), &req) != nil {
			return
		}
		for _, f := range []*pb.InferFrame{
			{Kind: &pb.InferFrame_Accepted{Accepted: &pb.InferAccepted{}}},
			{Kind: &pb.InferFrame_Head{Head: &pb.InferHead{Status: 200, ContentType: "application/json"}}},
			{Kind: &pb.InferFrame_Data{Data: []byte(`{}`)}},
			{Kind: &pb.InferFrame_Done{Done: &pb.InferDone{}}},
		} {
			if _, err := protodelim.MarshalTo(s, f); err != nil {
				return
			}
		}
	})
	ask := func(prompt int) (time.Duration, error) {
		body := []byte(`{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"` + strings.Repeat("word ", prompt/5) + `"}]}`)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		start := time.Now()
		st, err := b.Host.Infer(ctx, a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: a.groupID(), Body: body})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Cancel()
		if wrote := time.Since(start); wrote > 2*time.Second {
			t.Fatalf("writing the request took %s: it did not fit the stream's window, the test shows nothing", wrote)
		}
		f, err := st.Recv()
		if err == nil && f.GetHead() == nil {
			t.Fatalf("first frame: %v", f)
		}
		return time.Since(start), err
	}
	if took, err := ask(100); err == nil || !strings.Contains(err.Error(), "did not accept the request in time") || took < 4*time.Second || took > 6*time.Second {
		t.Fatalf("a small request that is taken after 6.5 s: %v after %s (want given up after 5 s)", err, took)
	}
	if took, err := ask(240 << 10); err != nil {
		t.Fatalf("a request of 240 kB that is taken after 6.5 s: %v after %s", err, took.Round(time.Millisecond))
	}
}
