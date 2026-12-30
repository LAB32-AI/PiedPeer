package api

import (
	"context"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/node"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// The addresses of a member are kept while it is in any group of this
// node, and deleted when the last such group is gone, here by removal.
func TestAddressesAreKeptForAMemberOfAnotherGroup(t *testing.T) {
	_, owner, member, _ := reviewPair(t, nil)
	ownerID := owner.ID.ID.String()
	second, err := owner.GroupCreate("second", false)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := owner.GroupInvite(second.ID(), time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := member.GroupJoin(ctx, tok, false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		if a, _ := member.Store.PeerAddrs(ownerID); len(a) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the member never stored the owner's address")
		}
		_ = member.Host.H.Network().ClosePeer(owner.ID.ID)
		time.Sleep(300 * time.Millisecond)
		member.Host.ConnectMembers()
		time.Sleep(700 * time.Millisecond)
	}
	var first string
	for _, g := range member.Status().Groups {
		if g.ID != second.ID() {
			first = g.ID
		}
	}
	if err := member.GroupLeave(first, true); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if a, _ := member.Store.PeerAddrs(ownerID); len(a) == 0 {
		t.Fatal("the address of a member of another group was deleted when one group was left")
	}
	// The owner removes the member from the second group. The member
	// learns it and has no group left with the owner.
	if err := owner.GroupRemove(second.ID(), member.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(30 * time.Second)
	for len(member.Status().Groups) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the member did not learn of its removal in 30s")
		}
		_ = owner.Host.SyncRoster(ctx, member.ID.ID)
		time.Sleep(300 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	if a, _ := member.Store.PeerAddrs(ownerID); len(a) > 0 {
		t.Errorf("removed from its last group, the node still keeps %d address(es) of the owner", len(a))
	}
}

// fixLocalNode is reviewNode without the cleanup, for a node that a test
// stops and starts again in the same directory.
func fixLocalNode(t *testing.T, name, dir string) *node.Node {
	t.Helper()
	cfg := config.Default()
	cfg.DataDir = dir
	cfg.NodeName = name
	cfg.API.Listen = "127.0.0.1:0"
	cfg.P2P.Listen = []string{"/ip4/127.0.0.1/tcp/0"}
	cfg.P2P.MDNS = false
	cfg.Engine.Kind = "fake"
	n, err := node.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), node.Options{
		NewEngine: func(id manifest.ID, m *manifest.Manifest, p string) engine.Engine {
			return &engine.Fake{Model: string(id), Slots: 2, TokenDelay: time.Millisecond}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// fixLocalStoreAddr makes n store the address of the member other: an
// address is stored when a node dials a member.
func fixLocalStoreAddr(t *testing.T, n, other *node.Node) {
	t.Helper()
	id := other.ID.ID.String()
	deadline := time.Now().Add(20 * time.Second)
	for {
		if a, _ := n.Store.PeerAddrs(id); len(a) > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the address of a member was never stored")
		}
		_ = n.Host.H.Network().ClosePeer(other.ID.ID)
		time.Sleep(300 * time.Millisecond)
		n.Host.ConnectMembers()
		time.Sleep(700 * time.Millisecond)
	}
}

// Rows that a crash, a failed delete or a build before the fix left in the
// database are deleted when the node starts; a member's row is kept.
func TestStartDeletesAddressesOfFormerMembers(t *testing.T) {
	owner := reviewNode(t, "owner", t.TempDir(), nil)
	stranger := reviewNode(t, "stranger", t.TempDir(), nil).ID.ID.String()
	if _, err := owner.GroupCreate("g", false); err != nil {
		t.Fatal(err)
	}
	tok, _, err := owner.GroupInvite("", time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	member := fixLocalNode(t, "member", dir)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := member.GroupJoin(ctx, tok, false); err != nil {
		member.Close()
		t.Fatal(err)
	}
	fixLocalStoreAddr(t, member, owner)
	member.Close()

	// With the node stopped, as an older build left them: a peer that is
	// in no group, and a row whose ID cannot be read.
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{stranger, "not a peer ID"} {
		if err := st.PutPeerAddrs(id, []string{"/ip4/192.0.2.7/tcp/4001"}); err != nil {
			t.Fatal(err)
		}
	}
	st.Close()

	member = fixLocalNode(t, "member", dir)
	t.Cleanup(member.Close)
	ids, err := member.Store.PeerIDs()
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != owner.ID.ID.String() {
		t.Errorf("after the start %d rows are stored (%d expected: the owner's)", len(ids), 1)
		for _, id := range ids {
			t.Logf("  row of a member: %v", id == owner.ID.ID.String())
		}
	}
}

// A member is removed while the owner connects to it, again and again. In
// the end, removed for good, no address of it is stored: storing an
// address and deleting those of former members exclude each other. Run
// with -race.
func TestRemovalAndConnectLeaveNoAddress(t *testing.T) {
	owner := reviewNode(t, "owner", t.TempDir(), nil)
	member := reviewNode(t, "member", t.TempDir(), nil)
	memberID := member.ID.ID.String()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	stored := 0
	for round := 0; round < 8; round++ {
		// A new group each round: a removed member cannot join again.
		g, err := owner.GroupCreate("g"+strconv.Itoa(round), false)
		if err != nil {
			t.Fatal(err)
		}
		tok, _, err := owner.GroupInvite(g.ID(), time.Hour, 1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := member.GroupJoin(ctx, tok, false); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		// The owner connects to the member over and over while it is removed.
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = owner.Host.H.Network().ClosePeer(member.ID.ID)
				owner.Host.ConnectMembers()
				time.Sleep(20 * time.Millisecond)
			}
		}()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if a, _ := owner.Store.PeerAddrs(memberID); len(a) > 0 {
				stored++
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := owner.GroupRemove(g.ID(), memberID); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		time.Sleep(100 * time.Millisecond) // connects go on after the removal
		close(stop)
		<-done
		if a, _ := owner.Store.PeerAddrs(memberID); len(a) > 0 {
			t.Fatalf("round %d: the owner keeps %d address(es) of the member it removed", round, len(a))
		}
		// The member forgets the group, so that it can join again.
		if len(member.Status().Groups) != 0 {
			if err := member.GroupLeave(g.ID(), true); err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
	}
	if stored == 0 {
		t.Fatal("the owner never stored the member's address; nothing was shown")
	}
	t.Logf("the address was stored in %d of 8 rounds before the removal", stored)
}
