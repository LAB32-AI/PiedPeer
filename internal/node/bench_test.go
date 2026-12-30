package node

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

// Benchmarks of one node's own work per piece, per request and per look at
// the control page. No network: the functions the protocol handlers call
// are called directly.
//
//	go test ./internal/node/ -run xxx -bench 'Benchmark' -benchmem

func benchNode(b *testing.B) *Node {
	b.Helper()
	cfg := config.Default()
	cfg.DataDir = b.TempDir()
	cfg.NodeName = "bench"
	cfg.P2P.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	cfg.P2P.MDNS = false
	cfg.Engine.Kind = "fake"
	o := Options{NewEngine: func(id manifest.ID, m *manifest.Manifest, path string) engine.Engine {
		return &engine.Fake{Model: string(id), Slots: 2}
	}}
	n, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), o)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(n.Close)
	return n
}

// benchMembers makes a group on n with the given number of members; the
// others are identities without a node.
func benchMembers(b *testing.B, n *Node, members int, shareAll bool) *group.Group {
	b.Helper()
	g, err := n.GroupCreate("bench", shareAll)
	if err != nil {
		b.Fatal(err)
	}
	var req *pb.JoinRequest
	for i := 1; i < members; i++ {
		if (i-1)%1000 == 0 {
			tok, _, err := n.GroupInvite(g.ID(), time.Hour, 1000)
			if err != nil {
				b.Fatal(err)
			}
			si, _, err := group.ParseInvite(tok)
			if err != nil {
				b.Fatal(err)
			}
			req = &pb.JoinRequest{Invite: si, Name: "member"}
		}
		_, pub, _ := crypto.GenerateEd25519Key(rand.Reader)
		p, err := peer.IDFromPublicKey(pub)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := g.AcceptJoin(p, req, []string{"/ip4/192.0.2.9/tcp/4001"}); err != nil {
			b.Fatal(err)
		}
	}
	return g
}

func benchModel(b *testing.B, n *Node, size int) string {
	b.Helper()
	p := filepath.Join(b.TempDir(), "model.gguf")
	if err := testutil.WriteGGUF(p, size, 42); err != nil {
		b.Fatal(err)
	}
	v, err := n.Import(context.Background(), ImportRequest{Path: p, Alias: "m"})
	if err != nil {
		b.Fatal(err)
	}
	return v.ID
}

// One piece (4 MiB) handed to a member, without the network: the checks,
// the read from disk and the counters. "chosen" is a group that shares only
// chosen models, where what was chosen is read from the database each time.
func BenchmarkServePiece(b *testing.B) {
	for _, all := range []bool{true, false} {
		name := "share-all"
		if !all {
			name = "chosen"
		}
		b.Run(name, func(b *testing.B) {
			n := benchNode(b)
			g := benchMembers(b, n, 2, all)
			id := benchModel(b, n, 4*manifest.PieceSize)
			if !all {
				if err := n.SetGroupModel(g.ID(), id, true, true); err != nil {
					b.Fatal(err)
				}
			}
			s := (*services)(n)
			b.SetBytes(manifest.PieceSize)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				data, code := s.Piece(g.ID(), id, 0, i%4, 0)
				if code != 0 {
					b.Fatal(code)
				}
				weights.PutPiece(data) // as the sender does once the piece is written out
			}
		})
	}
}

// The same without the read from disk: what the checks and the counters
// cost for every piece.
func BenchmarkServePieceChecks(b *testing.B) {
	n := benchNode(b)
	g := benchMembers(b, n, 2, false)
	id := benchModel(b, n, manifest.PieceSize)
	if err := n.SetGroupModel(g.ID(), id, true, true); err != nil {
		b.Fatal(err)
	}
	s := (*services)(n)
	b.Run("seedable", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, code := s.seedable(g.ID(), id); code != 0 {
				b.Fatal(code)
			}
		}
	})
	b.Run("countGroup", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			n.countGroup(g.ID(), map[string]int64{StatSentBytes: manifest.PieceSize})
		}
	})
}

// Status is what the control page asks for every three seconds.
func BenchmarkStatus(b *testing.B) {
	for _, members := range []int{32, 1000} {
		b.Run(fmt.Sprintf("members=%d", members), func(b *testing.B) {
			n := benchNode(b)
			benchMembers(b, n, members, true)
			raw, err := json.Marshal(n.Status())
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if st := n.Status(); len(st.Groups) != 1 {
					b.Fatal("no group")
				}
			}
			b.ReportMetric(float64(len(raw)), "json-bytes")
		})
	}
}

// clampRequest runs once for every request a member sends.
func BenchmarkClampRequest(b *testing.B) {
	msg := make([]byte, 0, 9000)
	msg = append(msg, `{"model":"m","stream":true,"max_tokens":512,"temperature":0.7,"messages":[`...)
	for i := 0; i < 20; i++ {
		if i > 0 {
			msg = append(msg, ',')
		}
		msg = append(msg, `{"role":"user","content":"`...)
		for j := 0; j < 40; j++ {
			msg = append(msg, "some words. "...)
		}
		msg = append(msg, `"}`...)
	}
	msg = append(msg, `]}`...)
	b.SetBytes(int64(len(msg)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := clampRequest(msg, "m", 1024, engine.ChatCompletions); err != nil {
			b.Fatal(err)
		}
	}
}
