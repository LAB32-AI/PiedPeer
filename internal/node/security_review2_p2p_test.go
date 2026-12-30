package node

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

func rev2P2PClaims(from, n int) []*pb.ModelInfo {
	var out []*pb.ModelInfo
	for i := 0; i < n; i++ {
		out = append(out, &pb.ModelInfo{ModelId: fmt.Sprintf("%064x", from<<8|i), Serving: true, Names: []string{"a", "b"}})
	}
	return out
}

// What a node passes on about one member (knownPeer.byAge) can be one
// entry with knownClaims = 32 models: 16 claims that one link brought, and,
// from a second link in one answer, the same 16 again and 16 more, all
// with one age (learn hands each entry of an answer to add with the same
// time). 128 such entries are 12,416 entries of repeated fields; the node
// that asks counts at most 8,192 (internal/p2p capsEntries) and refuses
// the whole answer, see TestSecurityReview2_P2P_HeardAnswerAboveCount in
// internal/p2p.
func TestSecurityReview2_P2P_OneMemberPassedOnWith32Claims(t *testing.T) {
	now := time.Now()
	first, second := peer.ID("link-one"), peer.ID("link-two")
	a, b := offered(rev2P2PClaims(1, 16)), offered(rev2P2PClaims(2, 16))
	// As learn does for a member it hears of first from a link.
	t1 := now.Add(-30 * time.Second)
	e := &knownPeer{models: a, at: t1, hops: 2, sid: "member"}
	e.spread(first)
	// The second link's answer names the member twice, age 0 both times.
	e.add(second, offered(rev2P2PClaims(1, 16)), now)
	e.add(second, b, now)
	parts := e.byAge(now)
	most := 0
	for _, p := range parts {
		most = max(most, len(p.Models))
	}
	if most > knownModels {
		t.Fatalf("one member is passed on in %d entries, one of them with %d models of 2 names each (the count of the node that asks allows for %d a member)", len(parts), most, knownModels)
	}
}

// Section 4 of the first review, "an inference stream has no total time
// limit, only 30 s for each frame". A member asks for the longest answer
// it may have and reads it slowly: nothing at first, then a little every
// 20 s (with the library's own stream settings a sender goes on once half
// of 256 kB was read). The engine is done in a moment; the slot for peers
// stays taken as long as the member likes to read, and another member is
// not served meanwhile.
func TestSecurityReview2_P2P_SlowReaderKeepsTheSlot(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 70 s")
	}
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	id := importModel(t, a, "tiny", 1<<20, true)
	if err := a.SetGroupModel(a.groupID(), id, true, false); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	body := []byte(fmt.Sprintf(`{"max_tokens":%d,"stream":true,"messages":[]}`, a.Cfg.Limits.MaxOutputTokens))
	req := &pb.InferRequest{ModelId: id, Endpoint: pb.Endpoint_CHAT_COMPLETIONS, GroupId: a.groupID(), Body: body}

	// Read at once: how long the answer takes and how long it is.
	start := time.Now()
	st, err := b.Host.Infer(ctx, a.ID.ID, req)
	if err != nil {
		t.Fatal(err)
	}
	whole := 0
	for {
		f, err := st.Recv()
		if err != nil {
			t.Fatalf("the answer read at once: %v", err)
		}
		whole += proto.Size(f)
		if f.GetDone() != nil || f.GetError() != nil {
			break
		}
	}
	st.Close()
	fast := time.Since(start)
	waitFor(t, "the slot to be free", func() bool { _, remote := a.Limits.Active(id); return remote == 0 })

	// The same request, read slowly.
	start = time.Now()
	st, err = b.Host.Infer(ctx, a.ID.ID, req)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Cancel()
	read, ended := 0, false
	for time.Since(start) < 62*time.Second && !ended {
		time.Sleep(20 * time.Second)
		for part := 0; part < 140<<10; {
			f, err := st.Recv()
			if err != nil {
				t.Fatalf("after %s and %d bytes the stream ended: %v (the node gave the slow reader up: sound)", time.Since(start).Round(time.Second), read, err)
			}
			part += proto.Size(f)
			read += proto.Size(f)
			if f.GetDone() != nil || f.GetError() != nil {
				ended = true
				break
			}
		}
	}
	held := time.Since(start)
	_, remote := a.Limits.Active(id)
	if remote > 0 && !ended {
		t.Fatalf("an answer of %d bytes that takes %s when it is read at once: a member that reads it slowly has read %d bytes after %s and still holds the slot (requests of peers running: %d)",
			whole, fast.Round(time.Millisecond), read, held.Round(time.Second), remote)
	}
	t.Logf("answer of %d bytes, %s read at once; slow reader: %d bytes in %s, ended=%v, running=%d", whole, fast, read, held, ended, remote)
}

// rev2P2PLog is a log that is kept in memory and counted.
type rev2P2PLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *rev2P2PLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *rev2P2PLog) lines(part string) (n, size int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range bytes.Split(l.buf.Bytes(), []byte("\n")) {
		if bytes.Contains(line, []byte(part)) {
			n++
			size += len(line) + 1
		}
	}
	return n, size
}

// Section 4 of the first review: "every refused join writes a warning
// line; a stranger can write log lines while an invite is open". How many:
// a stranger that connects once sends join requests with an invite that is
// no invite, one after another, until the node closes the connection (half
// a second after the first refusal).
func TestSecurityReview2_P2P_StrangerWritesLogLines(t *testing.T) {
	cfg := config.Default()
	cfg.DataDir = t.TempDir()
	cfg.NodeName = "alice"
	cfg.P2P.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	cfg.P2P.MDNS = false
	cfg.Engine.Kind = "fake"
	out := &rev2P2PLog{}
	n, err := New(cfg, slog.New(slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo})), Options{
		NewEngine: func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
			return &engine.Fake{Model: string(id), Slots: 1}
		}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	g, err := n.GroupCreate("friends", true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := n.GroupInvite(g.ID(), time.Hour, 5); err != nil {
		t.Fatal(err)
	}
	s := reviewP2PStranger(t)
	if err := s.Connect(ctxT(t), peer.AddrInfo{ID: n.ID.ID, Addrs: n.Host.H.Addrs()}); err != nil {
		t.Fatal(err)
	}
	pid := protocol.ID("/" + cfg.ProtocolPrefix + "/join/" + p2p.ProtocolVersion)
	sent := 0
	start := time.Now()
	for time.Since(start) < 5*time.Second {
		st, err := s.NewStream(ctxT(t), n.ID.ID, pid)
		if err != nil {
			break
		}
		_ = st.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := protodelim.MarshalTo(st, &pb.JoinRequest{Invite: &pb.SignedInvite{Invite: []byte("x"), Signature: []byte("y")}, Name: "s"}); err != nil {
			_ = st.Reset()
			break
		}
		buf := make([]byte, 256)
		if _, err := st.Read(buf); err != nil {
			_ = st.Reset()
			break
		}
		_ = st.Close()
		sent++
	}
	took := time.Since(start)
	time.Sleep(300 * time.Millisecond)
	lines, size := out.lines("join refused")
	if lines > 4 {
		t.Fatalf("one stranger, one connection of %s: %d join requests answered, %d warning lines (%d bytes) written to the node's log", took.Round(time.Millisecond), sent, lines, size)
	}
	t.Logf("%d requests, %d lines", sent, lines)
}
