package group

import (
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/identity"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// Benchmarks of what a node does with a roster: once for every join, every
// roster it receives and every roster exchange. Run with a fixed count,
// because a group grows with every join:
//
//	go test ./internal/group/ -run xxx -bench . -benchtime 100x -benchmem

func benchSet(b *testing.B) (*Set, *identity.Identity) {
	b.Helper()
	dir := b.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		b.Fatal(err)
	}
	st, err := store.Open(dir)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { st.Close() })
	s, err := Load(id, st, nil, nil)
	if err != nil {
		b.Fatal(err)
	}
	return s, id
}

func benchPeer(b *testing.B) peer.ID {
	_, pub, err := crypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		b.Fatal(err)
	}
	id, err := peer.IDFromPublicKey(pub)
	if err != nil {
		b.Fatal(err)
	}
	return id
}

// benchGroup makes a group of n members on its owner's node. With member
// set, that identity is one of the members.
func benchGroup(b *testing.B, n int, member *identity.Identity) (*Set, *Group, *pb.JoinRequest) {
	b.Helper()
	s, _ := benchSet(b)
	g, err := s.Create("bench", "owner", []string{"/ip4/192.0.2.1/tcp/4001"})
	if err != nil {
		b.Fatal(err)
	}
	if err := g.SetRelays([]string{
		"/ip4/192.0.2.7/tcp/4001/p2p/" + benchPeer(b).String(),
		"/ip4/192.0.2.7/udp/4001/quic-v1/p2p/" + benchPeer(b).String(),
	}); err != nil {
		b.Fatal(err)
	}
	req := benchInvite(b, g)
	for i := 1; i < n; i++ {
		p := benchPeer(b)
		if i == 1 && member != nil {
			p = member.ID
		}
		if i%1000 == 0 {
			req = benchInvite(b, g) // an invite has at most 1,000 uses
		}
		if _, err := g.AcceptJoin(p, req, []string{"/ip4/192.0.2.9/tcp/4001"}); err != nil {
			b.Fatal(err)
		}
	}
	return s, g, req
}

func benchInvite(b *testing.B, g *Group) *pb.JoinRequest {
	tok, _, err := g.CreateInvite(time.Hour, 1000, []string{"/ip4/192.0.2.1/tcp/4001"})
	if err != nil {
		b.Fatal(err)
	}
	si, _, err := ParseInvite(tok)
	if err != nil {
		b.Fatal(err)
	}
	return &pb.JoinRequest{Invite: si, Name: "member"}
}

var benchSizes = []int{32, 200, 1000}

// One join on the owner's node: the invite is checked and used, the roster
// and the list for relays are signed and stored, the ring is built again.
// The group's lock is held for all of it.
func BenchmarkAcceptJoin(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			_, g, req := benchGroup(b, n, nil)
			peers := make([]peer.ID, b.N)
			for i := range peers {
				peers[i] = benchPeer(b)
			}
			req = benchInvite(b, g)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := g.AcceptJoin(peers[i], req, []string{"/ip4/192.0.2.9/tcp/4001"}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// One roster that arrives at a member and is newer: checked, stored, the
// ring built again.
func BenchmarkApplyRoster(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			ms, mid := benchSet(b)
			_, g, req := benchGroup(b, n, mid)
			if res, err := ms.Apply(g.Signed(), g.ID()); err != nil || res != Updated {
				b.Fatalf("first roster: %v %v", res, err)
			}
			req = benchInvite(b, g)
			rosters := make([]*pb.SignedRoster, b.N)
			for i := range rosters {
				sr, err := g.AcceptJoin(benchPeer(b), req, nil)
				if err != nil {
					b.Fatal(err)
				}
				rosters[i] = sr
			}
			b.SetBytes(int64(len(rosters[0].Roster) + len(rosters[0].MemberList.GetList())))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if res, err := ms.Apply(rosters[i], ""); err != nil || res != Updated {
					b.Fatalf("%v %v", res, err)
				}
			}
		})
	}
}

// A roster that arrives and is not newer: every link sends its version of
// each change, so most arrivals are of this kind.
func BenchmarkApplyRosterKnown(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			ms, mid := benchSet(b)
			_, g, _ := benchGroup(b, n, mid)
			sr := g.Signed()
			if res, err := ms.Apply(sr, g.ID()); err != nil || res != Updated {
				b.Fatalf("first roster: %v %v", res, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if res, err := ms.Apply(sr, ""); err != nil || res != Ignored {
					b.Fatalf("%v %v", res, err)
				}
			}
		})
	}
}

// Stamp is read on both sides of every roster exchange.
func BenchmarkStamp(b *testing.B) {
	for _, n := range benchSizes {
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			_, g, _ := benchGroup(b, n, nil)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				g.Stamp()
			}
		})
	}
}

// Relays, and reading them as addresses, is done for every connection that
// is checked against the allowlist and for every dial.
func BenchmarkRelaysParsed(b *testing.B) {
	_, g, _ := benchGroup(b, 32, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ParseRelays(g.Relays()); err != nil {
			b.Fatal(err)
		}
	}
}

// IsMember is asked for every stream a member opens.
func BenchmarkIsMember(b *testing.B) {
	s, g, _ := benchGroup(b, 1000, nil)
	p := g.Peers()[0]
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if !s.IsMember(p) {
				b.Fatal("not a member")
			}
		}
	})
}

// Links of this node itself (kept) and of another member (worked out).
func BenchmarkLinks(b *testing.B) {
	_, g, _ := benchGroup(b, 1000, nil)
	peers := g.Peers()
	b.Run("self", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			g.Links(g.self.ID, 0)
		}
	})
	b.Run("others", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			g.Links(peers[i%len(peers)], 0)
		}
	})
}

// Untold is asked for every connection check and every member that is told
// while the owner closes a group; MarkTold stores the whole closing state.
func BenchmarkClosingGroup(b *testing.B) {
	for _, n := range []int{200, 1000} {
		b.Run(fmt.Sprintf("members=%d", n), func(b *testing.B) {
			s, g, _ := benchGroup(b, n, nil)
			id := g.ID()
			peers := g.Peers()
			if _, err := s.Close(id); err != nil {
				b.Fatal(err)
			}
			cg := s.ClosingGroup(id)
			for _, p := range peers[:len(peers)/2] {
				cg.MarkTold(p)
			}
			b.Run("Untold", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					cg.Untold()
				}
			})
			b.Run("NetPeer", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					s.NetPeer(peers[len(peers)-1])
				}
			})
			b.Run("MarkTold", func(b *testing.B) {
				rest := peers[len(peers)/2:]
				if b.N > len(rest) {
					b.Skipf("at most %d members are left to tell", len(rest))
				}
				for i := 0; i < b.N; i++ {
					cg.MarkTold(rest[i])
				}
			})
		})
	}
}
