package node

import (
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

// quickPulls makes downloads look for sources, and try again, much more
// often than a real node does.
func quickPulls(n *testNode) {
	n.pullOptions = weights.Options{Refresh: 300 * time.Millisecond, StallWait: 40 * time.Second,
		Backoff: 200 * time.Millisecond, BusyWait: 50 * time.Millisecond, Rest: time.Second}
}

func complete(n *testNode, id string) bool {
	rec, err := n.Store.GetModel(id)
	return err == nil && rec.Complete
}

// The worst case: nobody can be dialled, so every byte of a model goes
// member -> relay -> member. The relay cuts every connection after a few
// megabytes; the download has to connect again and go on from the pieces
// it has, as often as it takes.
func TestModelFilesGoThroughARelayThatCutsConnections(t *testing.T) {
	dir := t.TempDir()
	rid, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	alice := newNode(t, "alice", 0, natted)
	relay, err := p2p.NewRelay(rid, p2p.RelayOptions{
		Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{alice.ID.ID.String()}, StatePath: filepath.Join(dir, "relay-groups.state"),
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 9 << 20, // two pieces fit, the third is cut
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })
	_, relayAddrs := relay.Addrs()

	const size = 5*manifest.PieceSize + 1234 // six pieces: at least two cuts
	id := importModel(t, alice, "big", size, false)
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 0, natted)
	quickPulls(bob)
	joinRetry(t, bob, tok)
	if !bob.Host.IsRelayed(alice.ID.ID) {
		t.Fatal("bob should reach alice only through the relay")
	}
	var mu sync.Mutex
	relayed := 0
	start := time.Now()
	err = bob.Node.Pull(ctxT(t), "big", "", func(p PullProgress) {
		mu.Lock()
		relayed = max(relayed, p.Relayed)
		mu.Unlock()
	})
	if err != nil {
		t.Fatalf("download through the relay: %v", err)
	}
	if !complete(bob, id) {
		t.Fatal("bob's copy is not complete")
	}
	if relayed != 1 {
		t.Fatalf("the progress should say that the one source is behind a relay, got %d", relayed)
	}
	t.Logf("%d MB through a relay that cuts at 9 MB took %s", size>>20, time.Since(start).Round(100*time.Millisecond))
}

// A user can keep model files off relays. It counts on either side.
func TestRelayedWeightsCanBeSwitchedOff(t *testing.T) {
	for _, who := range []string{"the downloader", "the holder"} {
		t.Run(who, func(t *testing.T) {
			off := func(c *config.Config, o *Options) {
				natted(c, o)
				c.Weights.AllowRelayFetch = false
			}
			aliceOpt, bobOpt := natted, off
			if who == "the holder" {
				aliceOpt, bobOpt = off, natted
			}
			alice := newNode(t, "alice", 0, aliceOpt)
			_, relayAddrs := startRelay(t, alice.ID.ID.String())
			importModel(t, alice, "tiny", 64<<10, false)
			if err := alice.GroupCreate("friends"); err != nil {
				t.Fatal(err)
			}
			if err := alice.GroupRelayAdd(relayAddrs); err != nil {
				t.Fatal(err)
			}
			tok, _, err := alice.GroupInvite(time.Hour, 1)
			if err != nil {
				t.Fatal(err)
			}
			bob := newNode(t, "bob", 0, bobOpt)
			bob.pullOptions = weights.Options{Refresh: 200 * time.Millisecond, StallWait: time.Second, Backoff: 50 * time.Millisecond, Rest: time.Second}
			joinRetry(t, bob, tok)
			err = bob.Node.Pull(ctxT(t), "tiny", "", nil)
			if err == nil {
				t.Fatal("model files went through a relay although " + who + " switched that off")
			}
			if who == "the downloader" && !strings.Contains(err.Error(), "relay") {
				t.Fatalf("the refusal should name the relay: %v", err)
			}
		})
	}
}

// A model that is new in a group: one member has it and sends slowly, two
// others download it at the same time. Each of them passes on the pieces
// it already has, so the first holder does not have to send everything
// twice, and both downloads finish although it has one upload slot.
func TestDownloadersPassPiecesOn(t *testing.T) {
	const size = 7*manifest.PieceSize + 99 // eight pieces
	a := newNode(t, "alice", 0, func(c *config.Config, o *Options) {
		c.Weights.UploadSlots = 1
		c.Weights.UploadKBps = 6000 // about 0.7 s a piece
	})
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	quickPulls(b)
	quickPulls(c)
	id := importModel(t, a, "big", size, false)
	join(t, a, b)
	join(t, a, c)
	waitFor(t, "bob and carol to connect", func() bool {
		b.Host.ConnectMembers()
		return b.Host.Connected(c.ID.ID) && c.Host.Connected(b.ID.ID)
	})
	errs := make(chan error, 2)
	for _, n := range []*testNode{b, c} {
		go func(n *testNode) { errs <- n.Node.Pull(ctxT(t), "big", "", nil) }(n)
	}
	for i := 0; i < 2; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if !complete(b, id) || !complete(c, id) {
		t.Fatal("a copy is not complete")
	}
	sentA := a.Status().Totals[StatSentBytes]
	sentB, sentC := b.Status().Totals[StatSentBytes], c.Status().Totals[StatSentBytes]
	t.Logf("of 2 x %d MB: alice sent %d MB, bob %d MB, carol %d MB", size>>20, sentA>>20, sentB>>20, sentC>>20)
	if sentB+sentC == 0 {
		t.Fatal("neither downloader passed a piece on")
	}
	if sentA >= 2*size {
		t.Fatalf("alice sent the model twice (%d bytes) although the downloaders could help each other", sentA)
	}

	// Each downloader now offers the model to the group it came from,
	// for copying only: nobody gets the use of the computer that way.
	for _, n := range []*testNode{b, c} {
		g := n.Groups.All()[0].ID()
		if err := n.SetGroupSettings(g, GroupSettings{}); err != nil { // no longer "share everything"
			t.Fatal(err)
		}
		if sh := n.sharing(g); !sh.download(id) || sh.use(id) {
			t.Fatalf("after a download the model should be offered for copying only: download=%v use=%v", sh.download(id), sh.use(id))
		}
	}
}

// A relay's operator can bound what it passes on in a day. When that is
// used up the relay connects nobody; the next day it does again, and the
// download goes on from the pieces it has.
func TestRelayDailyBudget(t *testing.T) {
	dir := t.TempDir()
	rid, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	var clock sync.Mutex
	now := time.Now()
	alice := newNode(t, "alice", 0, natted)
	relay, err := p2p.NewRelay(rid, p2p.RelayOptions{
		Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{alice.ID.ID.String()}, StatePath: filepath.Join(dir, "relay-groups.state"),
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 9 << 20, DailyData: 12 << 20,
		Now: func() time.Time { clock.Lock(); defer clock.Unlock(); return now },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })
	_, relayAddrs := relay.Addrs()

	const size = 5*manifest.PieceSize + 1234
	id := importModel(t, alice, "big", size, false)
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	tok, _, err := alice.GroupInvite(time.Hour, 2)
	if err != nil {
		t.Fatal(err)
	}
	bob := newNode(t, "bob", 0, natted)
	bob.pullOptions = weights.Options{Refresh: 300 * time.Millisecond, StallWait: 4 * time.Second,
		Backoff: 200 * time.Millisecond, BusyWait: 50 * time.Millisecond, Rest: time.Second}
	joinRetry(t, bob, tok)

	if err := bob.Node.Pull(ctxT(t), "big", "", nil); err == nil {
		t.Fatal("20 MB went through a relay with a budget of 12 MB a day")
	}
	used, budget := relay.UsedToday()
	if used < budget {
		t.Fatalf("the download stopped although the relay had passed on %d of %d bytes", used, budget)
	}
	// The budget bounds what is passed on: open connections were cut
	// when it ran out, they did not run on to their own 9 MB limit.
	if used > budget+(1<<20) {
		t.Fatalf("the relay passed on %d bytes, far above its budget of %d", used, budget)
	}
	t.Logf("the relay passed on %d MB of its %d MB and then connected nobody", used>>20, budget>>20)

	// The following days: each brings a new budget, and the download goes
	// on from the pieces it has until the model is complete.
	days := 0
	for !complete(bob, id) {
		if days++; days > 4 {
			t.Fatal("the download did not finish in four more days of budget")
		}
		clock.Lock()
		now = now.Add(24 * time.Hour)
		clock.Unlock()
		if used, _ := relay.UsedToday(); used != 0 {
			t.Fatalf("a new day starts at %d bytes", used)
		}
		waitLong(t, "bob to reach alice through the relay again", func() bool { return reachable(bob, alice) })
		if err := bob.Node.Pull(ctxT(t), "big", "", nil); err != nil {
			t.Logf("day %d: %v", days+1, err)
		}
	}
	t.Logf("the 20 MB model was complete after %d more day(s) of 12 MB", days)

	// A restart does not hand the day's budget out again.
	before, _ := relay.UsedToday()
	relay.Close()
	again, err := p2p.NewRelay(rid, p2p.RelayOptions{
		Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{alice.ID.ID.String()}, StatePath: filepath.Join(dir, "relay-groups.state"),
		MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 9 << 20, DailyData: 12 << 20,
		Now: func() time.Time { clock.Lock(); defer clock.Unlock(); return now },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if after, _ := again.UsedToday(); before == 0 || after < before {
		t.Fatalf("after a restart the relay counts %d bytes for today, before it %d", after, before)
	}
}

// After a download the model is offered for copying to the group it came
// from, and to no other group; and a choice the user already made for
// that model and group is not replaced.
func TestSharingAfterADownload(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	family := newGroup(t, a, "family", true)
	work := newGroup(t, c, "work", true)
	joinGroup(t, a, family, b, false)
	joinGroup(t, c, work, b, false)
	id := importModel(t, a, "tiny", 64<<10, false)
	other := importModel(t, a, "second", 80<<10, false)

	if err := b.Node.Pull(ctxT(t), "tiny", "", nil); err != nil {
		t.Fatal(err)
	}
	if sh := b.sharing(family.ID()); !sh.download(id) || sh.use(id) {
		t.Fatalf("the group the model came from: download=%v use=%v, want copying only", sh.download(id), sh.use(id))
	}
	if sh := b.sharing(work.ID()); sh.download(id) || sh.use(id) {
		t.Fatal("a group the model did not come from was given it")
	}

	// Bob said no for the second model before its download ran.
	if err := b.Store.SetGroupModel(family.ID(), other, false, false); err != nil {
		t.Fatal(err)
	}
	if err := b.Node.Pull(ctxT(t), "second", "", nil); err != nil {
		t.Fatal(err)
	}
	if b.sharing(family.ID()).download(other) {
		t.Fatal("the user's choice not to share the model was replaced")
	}
}

// A connection that breaks in the middle of a piece costs only what was
// under way: the download asks the same member for the rest of the piece.
func TestBrokenConnectionKeepsTheStartOfAPiece(t *testing.T) {
	// 1 MB a second: a piece of 4 MB takes four seconds.
	a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.Weights.UploadKBps = 1000 })
	b := newNode(t, "bob", 0)
	quickPulls(b)
	const size = 4<<20 + 1000
	id := importModel(t, a, "tiny", size, false)
	join(t, a, b)
	done := make(chan error, 1)
	go func() { done <- b.Pull(ctxT(t), "tiny", nil) }()
	// Cut once, when about a megabyte of the first piece has arrived.
	time.Sleep(1200 * time.Millisecond)
	_ = b.Host.H.Network().ClosePeer(a.ID.ID)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(40 * time.Second):
		t.Fatal("the download did not end")
	}
	if !complete(b, id) {
		t.Fatal("the model is not complete on bob")
	}
	if a.Host.PiecesResumed() == 0 {
		t.Fatal("alice was not asked for the rest of a piece: the piece was sent again from its start")
	}
	// What alice wrote for bob: the model, and what was on its way when
	// the connection was cut. Not the piece a second time (4 MB).
	if got := a.Status().Totals[StatSentBytes]; got < size || got > size+(2<<20) {
		t.Fatalf("alice counted %d sent bytes for a model of %d", got, size)
	}
}
