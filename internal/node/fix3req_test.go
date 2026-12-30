package node

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Third round, area ROUTE (requests): the findings the second review left
// open, closed by the owner's word of 2026-12-28.

// R2-ROUTE-5. A model whose engine is of kind "openai" is not offered to
// members and their requests are refused in plain words, while the owner
// uses it as before; with the owner's statement in the config
// (engine.upstream_keeps_no_prompts) it is shared like any other.
func TestFix3ReqUpstreamEngineIsSharedOnlyOnTheOwnersWord(t *testing.T) {
	const body = `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	for _, stated := range []bool{false, true} {
		a := newNode(t, "alice", 0, func(cfg *config.Config, _ *Options) {
			cfg.Engine.Kind = "openai"
			cfg.Engine.UpstreamKeepsNoPrompts = stated
		})
		b := newNode(t, "bob", 0)
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, b)

		caps := (*services)(a.Node).Caps(a.groupID(), b.ID.ID, false, false, nil)
		offered := false
		for _, mi := range caps.Models {
			if mi.Serving {
				offered = true
			}
			if !mi.Serving && !mi.Seeding {
				t.Fatalf("stated=%v: a model is listed that members can neither use nor copy", stated)
			}
		}
		if offered != stated || (caps.FreeSlots > 0) != stated {
			t.Fatalf("stated=%v: offered for use: %v, free slots: %d", stated, offered, caps.FreeSlots)
		}

		res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions, Body: []byte(body)})
		a.mu.Lock()
		fake := a.fakes[manifest.ID(id)]
		a.mu.Unlock()
		if stated {
			if err != nil {
				t.Fatalf("with the owner's statement bob is refused: %v", err)
			}
			out, _ := io.ReadAll(res.Body)
			res.Body.Close()
			if res.ServedBy != a.ID.ID.String() || res.Status != 200 || !strings.Contains(string(out), "tok1") {
				t.Fatalf("served by %s with status %d: %s", hostLabel(res.ServedBy), res.Status, out)
			}
		} else {
			if err == nil {
				res.Body.Close()
				t.Fatalf("without the owner's statement bob was served by %s", hostLabel(res.ServedBy))
			}
			if n := fake.Completed.Load() + fake.Active.Load() + fake.Cancelled.Load(); n != 0 {
				t.Fatalf("bob was refused (%v), but the engine was asked %d time(s)", err, n)
			}
			// Bob's own node does not ask a member that does not offer
			// the model. A request sent all the same gets the reason.
			st, err := b.Host.Infer(ctxT(t), a.ID.ID, &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: a.groupID(), Body: []byte(body)})
			if err != nil {
				t.Fatal(err)
			}
			f, err := st.Recv()
			st.Cancel()
			if err != nil || f.GetError() == nil || f.GetError().Message != notApartMessage {
				t.Fatalf("a request sent to alice all the same: %v, %v", f, err)
			}
			if n := fake.Completed.Load() + fake.Active.Load() + fake.Cancelled.Load(); n != 0 {
				t.Fatalf("the engine was asked %d time(s) for a member", n)
			}
		}

		// The owner's own use is the same in both cases.
		own, out := reviewRouteDo(t, a, engine.ChatCompletions, id, body)
		if own.ServedBy != "local" || own.Status != 200 || !strings.Contains(string(out), "tok1") {
			t.Fatalf("stated=%v: the owner's own request: served by %s with status %d: %s", stated, own.ServedBy, own.Status, out)
		}
	}
}

// fix3ReqSecond makes a third node that has alice's model, serves it with
// the engine given and says that it is fast, so that bob asks it first.
func fix3ReqSecond(t *testing.T, a *testNode, name, id string, eng func(inner engine.Engine) engine.Engine) *testNode {
	t.Helper()
	n := newNode(t, name, 0)
	join(t, a, n)
	if err := n.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	inner := n.Node.NewEngine
	n.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine { return eng(inner(id, m, path)) }
	if err := n.SetServe(ctxT(t), "tiny", true); err != nil {
		t.Fatal(err)
	}
	n.noteSpeed(manifest.ID(id), 200)
	return n
}

// R2-ROUTE-1. An honest member whose answer begins late is still the one
// that answers: it is asked first and needs 3 seconds, at a tenth of the
// real times the next member is asked as well after 1 second, and that
// one needs a minute. The first member's answer is taken, streamed or
// not, nothing counts against it, and the other one is told to stop.
// With no other member to ask, the slow one is simply waited for. (When
// the member asked second is the faster one and gives a whole answer,
// the slow one is marked as outrun and asked after the others for 5
// minutes, and that is intended: the row "slow, answers" of
// TestFix3ReqAskingMembersRowByRow.)
func TestFix3ReqSlowHonestMemberStillAnswers(t *testing.T) {
	const second = time.Second
	for _, alone := range []bool{false, true} {
		a := newNode(t, "alice", 0)
		b := newNode(t, "bob", 0)
		b.inferWaits = inferWaits{second: second}
		var slowerAsked, slowerStopped atomic.Int64
		a.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
			return &rev2RouteEngine{slots: 2, do: func(ctx context.Context, _ engine.Endpoint, _ []byte) (*engine.Response, error) {
				slowerAsked.Add(1)
				select {
				case <-ctx.Done():
					slowerStopped.Add(1)
					return nil, ctx.Err()
				case <-time.After(time.Minute):
					return nil, engine.ErrNotReady
				}
			}}
		}
		id := importModel(t, a, "tiny", 64<<10, !alone)
		join(t, a, b)
		slow := fix3ReqSecond(t, a, "slow", id, func(inner engine.Engine) engine.Engine {
			return &fixReqEngine{Engine: inner, before: 3 * second}
		})
		waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
		for i, body := range []string{
			`{"model":"x","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`,
			`{"model":"x","max_tokens":3,"stream":true,"messages":[{"role":"user","content":"hi"}]}`,
		} {
			start := time.Now()
			res, out := reviewRouteDo(t, b, engine.ChatCompletions, id, body)
			if res.ServedBy != slow.ID.ID.String() || res.Status != 200 || !strings.Contains(string(out), "tok2") {
				t.Fatalf("alone=%v: served by %s with status %d: %s", alone, hostLabel(res.ServedBy), res.Status, out)
			}
			if took := time.Since(start); took < 3*second {
				t.Fatalf("alone=%v: the answer came after %s; the engine was to take %s", alone, took, 3*second)
			}
			if n := b.failures.Count(slow.ID.ID.String()); n != 0 {
				t.Fatalf("alone=%v: the slow member that answered has %d failure(s) counted", alone, n)
			}
			if !alone {
				waitFor(t, "the other member to be told to stop", func() bool { return slowerStopped.Load() == int64(i+1) })
			}
			want := i + 1
			if alone {
				want = 0 // alice has the files and does not serve
			}
			if got := int(slowerAsked.Load()); got != want {
				t.Fatalf("alone=%v: the other member's engine was asked %d time(s) after %d request(s)", alone, got, i+1)
			}
		}
		if n := b.failures.Count(a.ID.ID.String()); n != 0 {
			t.Fatalf("alone=%v: the member that was asked later and was not the first to answer has %d failure(s) counted", alone, n)
		}
	}
}

// R2-ROUTE-1. A member that takes every request, goes on saying
// "accepted" and never answers holds a request for secondHostAfter and no
// longer (here a tenth of it), and it is told to stop. A member asked
// after it gave a whole answer in less time: the first is marked as
// outrun. That is no failure; it has one mark however often it is outrun
// meanwhile, and for 5 minutes it is asked after the
// others, so the next request is answered without the wait. Then it is
// the first choice again (it says it is the fastest). This is the
// scenario of TestSecurityReview2_Route_MemberThatSaysAcceptedStallsARequest
// with further requests.
func TestFix3ReqMemberThatWasOutrunIsStopped(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	b.inferWaits = inferWaits{second: time.Second}
	var clock atomic.Int64 // added to bob's time for the marks
	b.outrun.Now = func() time.Time { return time.Now().Add(time.Duration(clock.Load())) }
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	var taken, stopped atomic.Int64
	silent := fix3ReqSecond(t, a, "silent", id, func(engine.Engine) engine.Engine {
		return &rev2RouteEngine{slots: 2, do: func(ctx context.Context, _ engine.Endpoint, _ []byte) (*engine.Response, error) {
			taken.Add(1)
			<-ctx.Done()
			stopped.Add(1)
			return nil, ctx.Err()
		}}
	})
	waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
	ask := func(text string) (string, time.Duration) {
		start := time.Now()
		res, _ := reviewRouteDo(t, b, engine.ChatCompletions, id, `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"`+text+`"}]}`)
		return res.ServedBy, time.Since(start)
	}
	if by, took := ask("one"); by != a.ID.ID.String() || took < time.Second || took > 4*time.Second {
		t.Fatalf("served by %s after %s, want alice after a little over 1 s", hostLabel(by), took.Round(time.Millisecond))
	}
	if taken.Load() != 1 {
		t.Fatalf("the member that says nothing took %d request(s), want 1; the test shows nothing", taken.Load())
	}
	waitFor(t, "the member to be told to stop", func() bool { return stopped.Load() == 1 })
	// Outrun again while it has its mark (as by a request that was under
	// way): it still has one.
	b.markOutrun(manifest.ID(id), []string{silent.ID.ID.String()})
	b.markOutrun(manifest.ID(id), []string{silent.ID.ID.String()})
	if f, o := b.failures.Count(silent.ID.ID.String()), b.outrun.Count(silent.ID.ID.String()); f != 0 || o != 1 {
		t.Fatalf("the member that was outrun: %d failure(s) and %d mark(s), want 0 and 1", f, o)
	}
	// The next request asks alice first.
	time.Sleep(lookupAge + 100*time.Millisecond)
	if by, took := ask("two"); by != a.ID.ID.String() || took > 700*time.Millisecond || taken.Load() != 1 {
		t.Fatalf("the next request: served by %s after %s; the member that says nothing took %d request(s) in all, want 1",
			hostLabel(by), took.Round(time.Millisecond), taken.Load())
	}
	// Five minutes later the mark is gone.
	clock.Store(int64(5*time.Minute + time.Second))
	if o := b.outrun.Count(silent.ID.ID.String()); o != 0 {
		t.Fatalf("%d mark(s) after more than 5 minutes", o)
	}
	time.Sleep(lookupAge + 100*time.Millisecond)
	if by, took := ask("three"); by != a.ID.ID.String() || took < time.Second || taken.Load() != 2 {
		t.Fatalf("after the mark: served by %s after %s; the member that says nothing took %d request(s) in all, want 2",
			hostLabel(by), took.Round(time.Millisecond), taken.Load())
	}
}

// First bytes mark nobody. An honest member is asked first and needs 3 s;
// the member asked as well after 1 s begins an answer at once and breaks
// it off. The client has that broken answer (nothing can be done about
// it once it began). The honest member is neither marked as outrun nor
// counted as failed; the member whose answer broke off is counted.
func TestFix3ReqABrokenAnswerMarksNobody(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	b.inferWaits = inferWaits{second: time.Second}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	honest := fix3ReqSecond(t, a, "honest", id, func(inner engine.Engine) engine.Engine {
		return &fixReqEngine{Engine: inner, before: 3 * time.Second}
	})
	for _, pid := range a.Host.H.Mux().Protocols() {
		if strings.Contains(string(pid), "/infer/") {
			a.Host.H.SetStreamHandler(pid, func(s network.Stream) {
				var req pb.InferRequest
				if protodelim.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
					_ = s.Reset()
					return
				}
				for _, f := range []*pb.InferFrame{
					{Kind: &pb.InferFrame_Accepted{Accepted: &pb.InferAccepted{}}},
					{Kind: &pb.InferFrame_Head{Head: &pb.InferHead{Status: 200, ContentType: "application/json"}}},
					{Kind: &pb.InferFrame_Data{Data: []byte(`{"choices":[{"message":{"role":"assistant","content":"I am fa`)}},
				} {
					if _, err := protodelim.MarshalTo(s, f); err != nil {
						return
					}
				}
				time.Sleep(300 * time.Millisecond)
				_ = s.Reset()
			})
		}
	}
	waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
	res, err := b.Route(ctxT(t), RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"x","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`)})
	if err != nil {
		t.Fatal(err)
	}
	_, rerr := io.ReadAll(res.Body)
	res.Body.Close()
	if res.ServedBy != a.ID.ID.String() || !errors.Is(rerr, ErrMidStream) {
		t.Fatalf("served by %s, reading the answer: %v; want the answer that breaks off", hostLabel(res.ServedBy), rerr)
	}
	if f, o := b.failures.Count(honest.ID.ID.String()), b.outrun.Count(honest.ID.ID.String()); f != 0 || o != 0 {
		t.Fatalf("the honest member: %d failure(s) and %d mark(s), want none", f, o)
	}
	if f := b.failures.Count(a.ID.ID.String()); f != 1 {
		t.Fatalf("%d failure(s) counted for the member whose answer broke off, want 1", f)
	}
}

// R2-ROUTE-1. "accepted" is taken as often as an honest member sends it:
// once, and once more for every 20 seconds that have passed since the
// request was written. A member that sends more has failed before the
// first token, whatever follows: it is left at once (not after
// secondHostAfter), counted as failing, and the next member is asked.
func TestFix3ReqMoreAcceptedFramesThanAMemberSends(t *testing.T) {
	head := &pb.InferFrame{Kind: &pb.InferFrame_Head{Head: &pb.InferHead{Status: 200, ContentType: "application/json"}}}
	data := &pb.InferFrame{Kind: &pb.InferFrame_Data{Data: []byte(`{"choices":[{"message":{"role":"assistant","content":"from the other one"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)}}
	done := &pb.InferFrame{Kind: &pb.InferFrame_Done{Done: &pb.InferDone{}}}
	accepted := &pb.InferFrame{Kind: &pb.InferFrame_Accepted{Accepted: &pb.InferAccepted{}}}
	for _, c := range []struct {
		name   string
		frames []*pb.InferFrame
		flood  bool
	}{
		{"two at once, then a whole answer", []*pb.InferFrame{accepted, accepted, head, data, done}, false},
		{"one after the other without end", nil, true},
	} {
		a := newNode(t, "alice", 0)
		b := newNode(t, "bob", 0)
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, b)
		other := fix3ReqSecond(t, a, "other", id, func(inner engine.Engine) engine.Engine { return inner })
		asked := make(chan struct{}, 8)
		for _, pid := range other.Host.H.Mux().Protocols() {
			if strings.Contains(string(pid), "/infer/") {
				other.Host.H.SetStreamHandler(pid, func(s network.Stream) {
					defer s.Reset()
					var req pb.InferRequest
					if protodelim.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
						return
					}
					asked <- struct{}{}
					for _, f := range c.frames {
						if _, err := protodelim.MarshalTo(s, f); err != nil {
							return
						}
					}
					for c.flood {
						_ = s.SetWriteDeadline(time.Now().Add(10 * time.Second))
						if _, err := protodelim.MarshalTo(s, accepted); err != nil {
							return
						}
						time.Sleep(10 * time.Millisecond)
					}
					time.Sleep(10 * time.Second)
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
		if b.failures.Count(other.ID.ID.String()) != 1 {
			t.Errorf("%s: %d failure(s) counted for the member, want 1", c.name, b.failures.Count(other.ID.ID.String()))
		}
	}
}

// A member whose answer lists the model eight times was a candidate eight
// times: when it took a request and said nothing, the "next member" asked
// after secondHostAfter was the same member again, seven times, each time
// after twice the wait. It is a candidate once: the honest member is asked
// after one step (here 1 s).
func TestFix3ReqMemberListedSeveralTimesIsOneCandidate(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	b.inferWaits = inferWaits{second: time.Second}
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	var taken atomic.Int64
	silent := fix3ReqSecond(t, a, "silent", id, func(engine.Engine) engine.Engine {
		return &rev2RouteEngine{slots: 8, do: func(ctx context.Context, _ engine.Endpoint, _ []byte) (*engine.Response, error) {
			taken.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
	})
	var listed atomic.Int64
	for _, pid := range silent.Host.H.Mux().Protocols() {
		if strings.Contains(string(pid), "/caps/") {
			silent.Host.H.SetStreamHandler(pid, func(s network.Stream) {
				defer s.Close()
				_ = s.SetDeadline(time.Now().Add(10 * time.Second))
				var req pb.CapsRequest
				if protodelim.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
					_ = s.Reset()
					return
				}
				caps := (*services)(silent.Node).Caps(req.GroupId, s.Conn().RemotePeer(), false, false, nil)
				for i, k := 0, len(caps.Models); i < 7; i++ {
					caps.Models = append(caps.Models, caps.Models[:k]...)
				}
				caps.FreeSlots = 8
				listed.Store(int64(len(caps.Models)))
				_, _ = protodelim.MarshalTo(s, caps)
			})
		}
	}
	waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
	start := time.Now()
	res, _ := reviewRouteDo(t, b, engine.ChatCompletions, id, `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)
	took := time.Since(start)
	if listed.Load() != 8 {
		t.Fatalf("the member listed the model %d time(s); the test shows nothing", listed.Load())
	}
	if res.ServedBy != a.ID.ID.String() || taken.Load() != 1 {
		t.Fatalf("served by %s; the silent member took the request %d time(s), want 1", hostLabel(res.ServedBy), taken.Load())
	}
	if took > 1900*time.Millisecond {
		t.Fatalf("the honest member's answer came after %s, want one step of 1 s", took.Round(time.Millisecond))
	}
}

// A member whose engine answers at once with a status other than 200 does
// not win against a member that is at work. The honest member is asked
// first and needs 3 s; after 1 s the other is asked as well and answers
// "429" (taken as an answer) or "500" (taken as a failure) at once. The
// client gets the honest member's answer, nothing counts against the
// honest member, the refusal counts against the member that refused what
// another then answered, and the next turn of the conversation goes to
// the honest member. With
// nobody else at work the 429 is what the client gets, as before.
func TestFix3ReqARefusalDoesNotBeatAMemberAtWork(t *testing.T) {
	const body = `{"model":"x","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`
	for _, status := range []int{429, 500} {
		a := newNode(t, "alice", 0)
		b := newNode(t, "bob", 0)
		b.inferWaits = inferWaits{second: time.Second}
		var asked atomic.Int64
		a.Node.NewEngine = func(manifest.ID, *manifest.Manifest, string) engine.Engine {
			return &rev2RouteEngine{slots: 2, do: func(context.Context, engine.Endpoint, []byte) (*engine.Response, error) {
				asked.Add(1)
				return &engine.Response{Status: status, ContentType: "application/json",
					Body: io.NopCloser(strings.NewReader(`{"error":{"message":"no","type":"server_error","code":"no"}}`))}, nil
			}}
		}
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, b)
		honest := fix3ReqSecond(t, a, "honest", id, func(inner engine.Engine) engine.Engine {
			return &fixReqEngine{Engine: inner, before: 3 * time.Second}
		})
		waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
		res, out := reviewRouteDo(t, b, engine.ChatCompletions, id, body)
		if asked.Load() != 1 {
			t.Fatalf("status %d: the other member was asked %d time(s); the test shows nothing", status, asked.Load())
		}
		if res.ServedBy != honest.ID.ID.String() || res.Status != 200 || !strings.Contains(string(out), "tok2") {
			t.Fatalf("status %d: served by %s with status %d: %s", status, hostLabel(res.ServedBy), res.Status, out)
		}
		if n := b.failures.Count(honest.ID.ID.String()); n != 0 {
			t.Fatalf("status %d: %d failure(s) counted for the honest member", status, n)
		}
		if n := b.failures.Count(a.ID.ID.String()); n != 1 {
			t.Fatalf("status %d: %d failure(s) counted for the member that refused or failed, want 1", status, n)
		}
		key, ok := conversationKey(manifest.ID(id), engine.ChatCompletions, []byte(body))
		if got := b.affinity.Get(key); !ok || got != honest.ID.ID.String() {
			t.Fatalf("status %d: the next turn would go to %q", status, hostLabel(got))
		}
		if status != 429 {
			continue
		}
		// Nobody else at work: the honest member has left.
		honest.Close()
		waitFor(t, "bob to see that the honest member is gone", func() bool { return len(b.Host.ConnectedMembers()) == 1 })
		time.Sleep(lookupAge + 100*time.Millisecond)
		res, _ = reviewRouteDo(t, b, engine.ChatCompletions, id, body)
		if res.ServedBy != a.ID.ID.String() || res.Status != 429 {
			t.Fatalf("alone, the refusing member's answer: served by %s with status %d", hostLabel(res.ServedBy), res.Status)
		}
	}
}

// An answer has begun when its first bytes have come, not with its head:
// a member that sends the head and then nothing, the head and data frames
// without data, or the head and the end is not "answering". The first is
// treated like a member that is at work and does not answer (the next
// member is asked after secondHostAfter, here 1 s; being outrun is a
// mark, not a failure), the others have failed before the first
// token: the next member is asked at once and it counts against them.
func TestFix3ReqAnAnswerBeginsWithItsFirstBytes(t *testing.T) {
	head := &pb.InferFrame{Kind: &pb.InferFrame_Head{Head: &pb.InferHead{Status: 200, ContentType: "application/json"}}}
	empty := &pb.InferFrame{Kind: &pb.InferFrame_Data{Data: []byte{}}}
	done := &pb.InferFrame{Kind: &pb.InferFrame_Done{Done: &pb.InferDone{}}}
	accepted := &pb.InferFrame{Kind: &pb.InferFrame_Accepted{Accepted: &pb.InferAccepted{}}}
	for _, c := range []struct {
		name     string
		frames   []*pb.InferFrame
		min, max time.Duration
		failed   int
	}{
		{"the head and nothing more", []*pb.InferFrame{accepted, head}, time.Second, 1900 * time.Millisecond, 0},
		{"the head and data frames without data", []*pb.InferFrame{accepted, head, empty, empty, empty}, 0, 900 * time.Millisecond, 1},
		{"the head and the end", []*pb.InferFrame{accepted, head, done}, 0, 900 * time.Millisecond, 1},
	} {
		a := newNode(t, "alice", 0)
		b := newNode(t, "bob", 0)
		b.inferWaits = inferWaits{second: time.Second}
		id := importModel(t, a, "tiny", 64<<10, true)
		join(t, a, b)
		other := fix3ReqSecond(t, a, "other", id, func(inner engine.Engine) engine.Engine { return inner })
		asked := make(chan struct{}, 8)
		for _, pid := range other.Host.H.Mux().Protocols() {
			if strings.Contains(string(pid), "/infer/") {
				other.Host.H.SetStreamHandler(pid, func(s network.Stream) {
					defer s.Reset()
					var req pb.InferRequest
					if protodelim.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
						return
					}
					asked <- struct{}{}
					for _, f := range c.frames {
						if _, err := protodelim.MarshalTo(s, f); err != nil {
							return
						}
					}
					if c.frames[len(c.frames)-1] == done {
						_ = s.Close()
					}
					time.Sleep(10 * time.Second)
				})
			}
		}
		waitFor(t, "bob to connect to both", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == 2 })
		start := time.Now()
		res, out := reviewRouteDo(t, b, engine.ChatCompletions, id, `{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)
		took := time.Since(start)
		select {
		case <-asked:
		default:
			t.Fatalf("%s: the member was not asked first; the test shows nothing", c.name)
		}
		if res.ServedBy != a.ID.ID.String() || !strings.Contains(string(out), "tok1") {
			t.Errorf("%s: served by %s: %s", c.name, hostLabel(res.ServedBy), out)
		}
		if took < c.min || took > c.max {
			t.Errorf("%s: the answer of the next member came after %s, want %s to %s", c.name, took.Round(time.Millisecond), c.min, c.max)
		}
		if n := b.failures.Count(other.ID.ID.String()); n != c.failed {
			t.Errorf("%s: %d failure(s) counted for the member, want %d", c.name, n, c.failed)
		}
	}
}

// The rules of asking members (the comment in Route), row by row: what
// the member asked first does, what the second does, and whether a third
// one that answers is there. One step (secondHostAfter) is 1 s here, bob
// gives a member 3.5 s for its first "accepted", and bob's client gives
// up after 5 s.
//
//	answers: its engine answers at once
//	slow:    it says "accepted" and its engine answers after 2.5 s
//	working: it says "accepted" and never answers
//	silent:  it takes the request and sends nothing at all
//	refuses: its engine answers 429 at once
//	fails:   its engine gives an error at once
func TestFix3ReqAskingMembersRowByRow(t *testing.T) {
	const step = time.Second
	const giveUp = 5 * step
	const (
		answers = "answers"
		slow    = "slow"
		working = "working"
		silent  = "silent"
		refuses = "refuses"
		fails   = "fails"
	)
	type row struct {
		first, second string
		third         bool
		// from is who serves: 1, 2, 3; -1 or -2 the refusal of the first
		// or second member; 0 an error (503, or the client gave up).
		from int
		// after is when, in steps.
		after float64
		// What counts against the first and second member afterwards.
		failed1, failed2 int
		// Which of the two are marked as outrun afterwards: "", "1", "2", "12".
		outrun string
	}
	rows := []row{
		// The first answers: nobody else is asked.
		{answers, answers, false, 1, 0, 0, 0, ""},
		{answers, working, true, 1, 0, 0, 0, ""},
		{answers, refuses, false, 1, 0, 0, 0, ""},
		{answers, fails, true, 1, 0, 0, 0, ""},
		{answers, answers, true, 1, 0, 0, 0, ""},
		{answers, working, false, 1, 0, 0, 0, ""},
		{answers, refuses, true, 1, 0, 0, 0, ""},
		{answers, fails, false, 1, 0, 0, 0, ""},
		// The first is at work and does not answer: the second is asked
		// after one step. Nothing counts against a member at work; it is
		// marked when a member asked after it gives a whole answer.
		{working, answers, false, 2, 1, 0, 0, "1"}, // outrun by a member asked later: a mark, no failure
		{working, answers, true, 2, 1, 0, 0, "1"},
		{working, working, false, 0, 5, 0, 0, ""},  // the client gives up
		{working, working, true, 3, 3, 0, 0, "12"}, // the third after one step and two more; both were outrun
		{working, refuses, false, 0, 5, 0, 0, ""},  // a refusal does not end a try at work: the client gives up
		{working, refuses, true, 3, 1, 0, 1, "1"},  // nor does it stop the search; it counts when another answers
		{working, fails, false, 0, 5, 0, 1, ""},
		{working, fails, true, 3, 1, 0, 1, "1"},
		// The first is slow and honest.
		{slow, refuses, false, 1, 2.5, 0, 1, ""}, // its answer, not the refusal that came first
		{slow, working, false, 1, 2.5, 0, 0, ""},
		{slow, answers, false, 2, 1, 0, 0, "1"}, // the second is faster: the first is asked later for 5 minutes
		// The first says nothing at all.
		{silent, answers, false, 2, 1, 1, 0, "1"},
		{silent, refuses, false, -2, 2, 1, 0, ""}, // the refusal, one step after the last member was asked
		{silent, refuses, true, 3, 1, 1, 1, "1"},
		{silent, fails, true, 3, 1, 1, 1, "1"},
		// The first refuses: the second is asked at once.
		{refuses, answers, false, 2, 0, 1, 0, ""},
		{refuses, answers, true, 2, 0, 1, 0, ""},
		{refuses, working, false, 0, 5, 0, 0, ""}, // the second is at work: the client gives up
		{refuses, working, true, 3, 1, 1, 0, "2"},
		{refuses, silent, false, -1, 1, 0, 1, ""},  // the refusal, one step after the last member was asked
		{refuses, refuses, false, -1, 0, 0, 0, ""}, // the first refusal is the one given
		{refuses, refuses, true, 3, 0, 1, 1, ""},
		{refuses, fails, false, -1, 0, 0, 1, ""},
		{refuses, fails, true, 3, 0, 1, 1, ""},
		// The first fails: the second is asked at once.
		{fails, answers, false, 2, 0, 1, 0, ""},
		{fails, answers, true, 2, 0, 1, 0, ""},
		{fails, working, false, 0, 5, 1, 0, ""}, // the client gives up
		{fails, working, true, 3, 1, 1, 0, "2"},
		{fails, refuses, false, -2, 0, 1, 0, ""},
		{fails, refuses, true, 3, 0, 1, 1, ""},
		{fails, fails, false, 0, 0, 1, 1, ""}, // 503
		{fails, fails, true, 3, 0, 1, 1, ""},
	}
	behave := func(what string) func(inner engine.Engine) engine.Engine {
		return func(inner engine.Engine) engine.Engine {
			switch what {
			case slow:
				return &fixReqEngine{Engine: inner, before: 5 * step / 2}
			case working, silent: // a silent member's engine is never asked (below)
				return &rev2RouteEngine{slots: 2, do: func(ctx context.Context, _ engine.Endpoint, _ []byte) (*engine.Response, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}}
			case refuses:
				return &rev2RouteEngine{slots: 2, do: func(context.Context, engine.Endpoint, []byte) (*engine.Response, error) {
					return &engine.Response{Status: 429, ContentType: "application/json",
						Body: io.NopCloser(strings.NewReader(`{"error":{"message":"no","type":"server_error","code":"no"}}`))}, nil
				}}
			case fails:
				return &rev2RouteEngine{slots: 2, do: func(context.Context, engine.Endpoint, []byte) (*engine.Response, error) {
					return nil, engine.ErrNotReady
				}}
			}
			return inner
		}
	}
	for _, r := range rows {
		name := r.first + ", " + r.second
		if r.third {
			name += ", and a third that answers"
		}
		t.Run(name, func(t *testing.T) {
			m1 := newNode(t, "first", 0)
			inner := m1.Node.NewEngine
			m1.Node.NewEngine = func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
				return behave(r.first)(inner(id, m, path))
			}
			b := newNode(t, "bob", 0)
			b.inferWaits = inferWaits{second: step, accept: 7 * step / 2, alive: 45 * time.Second}
			id := importModel(t, m1, "tiny", 64<<10, true)
			join(t, m1, b)
			m1.noteSpeed(manifest.ID(id), 200) // asked first
			m2 := fix3ReqSecond(t, m1, "second", id, behave(r.second))
			m2.fix3ReqSpeed(manifest.ID(id), 100) // asked second
			members := []*testNode{nil, m1, m2}
			for i, what := range []string{r.first, r.second} {
				if what != silent {
					continue
				}
				m := members[i+1]
				for _, pid := range m.Host.H.Mux().Protocols() {
					if strings.Contains(string(pid), "/infer/") {
						m.Host.H.SetStreamHandler(pid, func(s network.Stream) {
							defer s.Reset()
							var req pb.InferRequest
							_ = protodelim.UnmarshalFrom(bufio.NewReader(s), &req)
							time.Sleep(10 * time.Second)
						})
					}
				}
			}
			if r.third {
				m3 := fix3ReqSecond(t, m1, "third", id, behave(answers))
				m3.fix3ReqSpeed(manifest.ID(id), 1)
				// With three members that say they have a free slot the
				// order starts with a draw (router.Spread). The third
				// says it has none and is asked last; it has one.
				for _, pid := range m3.Host.H.Mux().Protocols() {
					if strings.Contains(string(pid), "/caps/") {
						m3.Host.H.SetStreamHandler(pid, func(s network.Stream) {
							defer s.Close()
							_ = s.SetDeadline(time.Now().Add(10 * time.Second))
							var req pb.CapsRequest
							if protodelim.UnmarshalFrom(bufio.NewReader(s), &req) != nil {
								_ = s.Reset()
								return
							}
							caps := (*services)(m3.Node).Caps(req.GroupId, s.Conn().RemotePeer(), false, false, nil)
							caps.FreeSlots = 0
							_, _ = protodelim.MarshalTo(s, caps)
						})
					}
				}
				members = append(members, m3)
			}
			waitFor(t, "bob to connect to all", func() bool { b.Host.ConnectMembers(); return len(b.Host.ConnectedMembers()) == len(members)-1 })

			ctx, cancel := context.WithTimeout(context.Background(), giveUp)
			defer cancel()
			start := time.Now()
			res, err := b.Route(ctx, RouteRequest{Model: id, Endpoint: engine.ChatCompletions,
				Body: []byte(`{"model":"x","max_tokens":2,"messages":[{"role":"user","content":"hi"}]}`)})
			took := time.Since(start)
			from, status := 0, 0
			if err == nil {
				status = res.Status
				_, _ = io.ReadAll(res.Body) // to its end: only a whole answer marks the members it outran
				res.Body.Close()
				for i, m := range members {
					if m != nil && res.ServedBy == m.ID.ID.String() {
						from = i
					}
				}
				if status != 200 {
					from = -from
				}
			}
			if from != r.from {
				t.Errorf("served by %d with status %d (error: %v), want %d", from, status, err, r.from)
			}
			want := time.Duration(r.after * float64(step))
			if took < want-50*time.Millisecond || took > want+450*time.Millisecond {
				t.Errorf("ended after %s, want about %s", took.Round(10*time.Millisecond), want)
			}
			if f1, f2 := b.failures.Count(m1.ID.ID.String()), b.failures.Count(m2.ID.ID.String()); f1 != r.failed1 || f2 != r.failed2 {
				t.Errorf("failures counted: %d for the first and %d for the second, want %d and %d", f1, f2, r.failed1, r.failed2)
			}
			marked := ""
			for i, m := range []*testNode{m1, m2} {
				if b.outrun.Count(m.ID.ID.String()) > 0 {
					marked += strconv.Itoa(i + 1)
				}
			}
			if marked != r.outrun {
				t.Errorf("marked as outrun: %q, want %q", marked, r.outrun)
			}
			if r.third {
				if o3 := b.outrun.Count(members[3].ID.ID.String()); o3 != 0 {
					t.Errorf("the third is marked as outrun")
				}
				if f3 := b.failures.Count(members[3].ID.ID.String()); f3 != 0 {
					t.Errorf("%d failure(s) counted for the third", f3)
				}
			}
		})
	}
}

// fix3ReqSpeed sets the speed a node says its engine has for a model.
func (t *testNode) fix3ReqSpeed(id manifest.ID, tps float64) {
	t.Node.mu.Lock()
	if r := t.Node.engines[id]; r != nil {
		r.tps = tps
	}
	t.Node.mu.Unlock()
}
