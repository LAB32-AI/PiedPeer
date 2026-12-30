package limits

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func reason(err error) Reason {
	var d *Denied
	if errors.As(err, &d) {
		return d.Reason
	}
	return 0
}

func TestOwnerReservedSlot(t *testing.T) {
	// 2 slots, 1 reserved: peers can never hold more than 1, however many ask.
	l := New(Config{OwnerReservedSlots: 1, PerPeerConcurrent: 5}, false)
	rel, err := l.AcquireRemote("peerA", "m", 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"peerA", "peerB", "peerC"} {
		if _, err := l.AcquireRemote(p, "m", 2); reason(err) != Busy {
			t.Fatalf("peer %s: want Busy, got %v", p, err)
		}
	}
	// The owner still gets in.
	relLocal := l.AcquireLocal("m")
	if local, remote := l.Active("m"); local != 1 || remote != 1 {
		t.Fatalf("active = %d local, %d remote", local, remote)
	}
	rel()
	rel() // releasing twice must be harmless
	relLocal()
	if local, remote := l.Active("m"); local != 0 || remote != 0 {
		t.Fatalf("after release: %d local, %d remote", local, remote)
	}
}

func TestLocalUseShrinksRemoteCapacity(t *testing.T) {
	l := New(Config{OwnerReservedSlots: 1, PerPeerConcurrent: 5}, false)
	r1 := l.AcquireLocal("m")
	r2 := l.AcquireLocal("m")
	defer r1()
	defer r2()
	// Owner uses 2 of 3 slots; 1 is left and peers may take it.
	if got := l.FreeRemote("m", 3); got != 1 {
		t.Fatalf("FreeRemote = %d, want 1", got)
	}
	r3 := l.AcquireLocal("m")
	defer r3()
	if _, err := l.AcquireRemote("p", "m", 3); reason(err) != Busy {
		t.Fatalf("want Busy when the owner uses every slot, got %v", err)
	}
}

func TestLimitsTable(t *testing.T) {
	cases := []struct {
		name   string
		cfg    Config
		paused bool
		used   int64
		prior  int // earlier requests by the same peer, already finished
		hold   int // earlier requests by the same peer, still running
		want   Reason
	}{
		{"ok", Config{PerPeerConcurrent: 1, PerPeerRPM: 10}, false, 0, 0, 0, 0},
		{"paused", Config{PerPeerConcurrent: 1}, true, 0, 0, 0, Paused},
		{"rate", Config{PerPeerConcurrent: 1, PerPeerRPM: 3}, false, 0, 3, 0, RateLimited},
		{"under rate", Config{PerPeerConcurrent: 1, PerPeerRPM: 3}, false, 0, 2, 0, 0},
		{"quota", Config{PerPeerConcurrent: 1, PerPeerTokensPerDay: 100}, false, 100, 0, 0, QuotaExceeded},
		{"under quota", Config{PerPeerConcurrent: 1, PerPeerTokensPerDay: 100}, false, 99, 0, 0, 0},
		{"peer concurrency", Config{PerPeerConcurrent: 1}, false, 0, 0, 1, Busy},
		{"node remote cap", Config{PerPeerConcurrent: 9, MaxRemoteConcurrent: 2}, false, 0, 0, 2, Busy},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l := New(c.cfg, c.paused)
			l.TokensToday = func(string, string) int64 { return c.used }
			for i := 0; i < c.prior; i++ {
				rel, err := l.AcquireRemote("p", "m", 8)
				if err != nil {
					t.Fatal(err)
				}
				rel()
			}
			for i := 0; i < c.hold; i++ {
				if _, err := l.AcquireRemote("p", "m", 8); err != nil {
					t.Fatal(err)
				}
			}
			_, err := l.AcquireRemote("p", "m", 8)
			if reason(err) != c.want {
				t.Fatalf("got %v, want reason %d", err, c.want)
			}
		})
	}
}

func TestRateWindowExpires(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1, PerPeerRPM: 1}, false)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	rel, err := l.AcquireRemote("p", "m", 4)
	if err != nil {
		t.Fatal(err)
	}
	rel()
	if _, err := l.AcquireRemote("p", "m", 4); reason(err) != RateLimited {
		t.Fatalf("want RateLimited, got %v", err)
	}
	now = now.Add(61 * time.Second)
	if _, err := l.AcquireRemote("p", "m", 4); err != nil {
		t.Fatalf("after the window: %v", err)
	}
}

func TestPauseSwitch(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1}, false)
	l.SetPaused(true)
	if _, err := l.AcquireRemote("p", "m", 4); reason(err) != Paused {
		t.Fatalf("want Paused, got %v", err)
	}
	if l.FreeRemote("m", 4) != 0 {
		t.Fatal("FreeRemote must be 0 while paused")
	}
	l.AcquireLocal("m")() // the owner is never paused
	l.SetPaused(false)
	if _, err := l.AcquireRemote("p", "m", 4); err != nil {
		t.Fatal(err)
	}
}

// A node in several groups: a group cannot take more slots than its cap,
// the same peer is counted once per group, and a paused group is refused
// while the others are served.
func TestGroupsAreCountedSeparately(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1, PerPeerRPM: 100}, false)
	family := Group{ID: "family", MaxConcurrent: 2, PerPeerConcurrent: 5}
	work := l.Defaults("work")
	var release []func()
	for i := 0; i < 2; i++ {
		rel, err := l.AcquireGroup(family, "bob", "m", 8)
		if err != nil {
			t.Fatal(err)
		}
		release = append(release, rel)
	}
	if _, err := l.AcquireGroup(family, "carol", "m", 8); reason(err) != Busy {
		t.Fatalf("a group took more slots than its cap: %v", err)
	}
	if got := l.FreeGroup(family, "m", 8); got != 0 {
		t.Fatalf("a full group is told %d slots are free", got)
	}
	// Bob is busy in family; in work he is another member with his own count.
	rel, err := l.AcquireGroup(work, "bob", "m", 8)
	if err != nil {
		t.Fatalf("bob's use of one group counted in another: %v", err)
	}
	if _, err := l.AcquireGroup(work, "bob", "m", 8); reason(err) != Busy {
		t.Fatalf("the per-member limit of the second group was not applied: %v", err)
	}
	if l.GroupActive("family") != 2 || l.GroupActive("work") != 1 {
		t.Fatalf("running: family %d, work %d", l.GroupActive("family"), l.GroupActive("work"))
	}
	for _, r := range append(release, rel) {
		r()
		r()
	}
	if l.GroupActive("family") != 0 || l.GroupActive("work") != 0 {
		t.Fatal("slots were not given back")
	}
	family.Paused = true
	if _, err := l.AcquireGroup(family, "bob", "m", 8); reason(err) != Paused {
		t.Fatalf("a paused group was served: %v", err)
	}
	if _, err := l.AcquireGroup(work, "bob", "m", 8); err != nil {
		t.Fatalf("pausing one group stopped another: %v", err)
	}
	// The owner's reserved slots hold against all groups together.
	l = New(Config{OwnerReservedSlots: 1, PerPeerConcurrent: 5}, false)
	if _, err := l.AcquireGroup(Group{ID: "a", PerPeerConcurrent: 5}, "p", "m", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := l.AcquireGroup(Group{ID: "b", PerPeerConcurrent: 5}, "q", "m", 2); reason(err) != Busy {
		t.Fatalf("two groups together took the owner's slot: %v", err)
	}
}

// A request of a peer that would wait gets the slot when it becomes free.
// The queue is bounded, takes one request per peer and group, and gives
// the slot to the peer that was served least today.
func TestWaitingForASlot(t *testing.T) {
	tokens := map[string]int64{"heavy": 5000, "light": 10}
	l := New(Config{PerPeerConcurrent: 4, QueueLen: 2, QueueWait: 5 * time.Second}, false)
	l.TokensToday = func(_, peer string) int64 { return tokens[peer] }
	g := l.Defaults("g")
	hold, err := l.AcquireGroup(g, "first", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	// Without waiting: refused as before.
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, "x", "m", 1, 0); err == nil {
		t.Fatal("admitted with every slot in use")
	}
	type result struct {
		peer    string
		release func()
		err     error
	}
	got := make(chan result, 4)
	wait := func(peer string) {
		go func() {
			r, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, peer, "m", 1, 5*time.Second)
			got <- result{peer, r, err}
		}()
	}
	wait("heavy")
	for l.Waiting() != 1 {
		time.Sleep(time.Millisecond)
	}
	wait("light")
	for l.Waiting() != 2 {
		time.Sleep(time.Millisecond)
	}
	// The queue is full, and a peer that waits does not wait twice.
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, "third", "m", 1, time.Second); err == nil {
		t.Fatal("a third request waits in a queue of two")
	}
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, "light", "m", 1, time.Second); err == nil {
		t.Fatal("a peer waits with two requests")
	}
	hold()
	r := <-got
	if r.err != nil || r.peer != "light" {
		t.Fatalf("the slot went to %q (%v), want the peer served least today", r.peer, r.err)
	}
	if l.Waiting() != 1 {
		t.Fatalf("%d waiting, want 1", l.Waiting())
	}
	r.release()
	if r = <-got; r.err != nil || r.peer != "heavy" {
		t.Fatalf("then %q (%v), want the other one", r.peer, r.err)
	}
	// Waiting ends after the time allowed, with the same refusal, and
	// leaves the queue.
	start := time.Now()
	_, err = l.AcquireGroupWait(context.Background(), func() Group { return g }, "late", "m", 1, 50*time.Millisecond)
	var d *Denied
	if !errors.As(err, &d) || d.Reason != Busy || time.Since(start) < 40*time.Millisecond || l.Waiting() != 0 {
		t.Fatalf("after the wait: %v, %d waiting", err, l.Waiting())
	}
	// A requester that goes away stops waiting.
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	if _, err := l.AcquireGroupWait(ctx, func() Group { return g }, "gone", "m", 1, 5*time.Second); err == nil || l.Waiting() != 0 {
		t.Fatalf("after cancel: %v, %d waiting", err, l.Waiting())
	}
	r.release()
	// A limit of the peer itself is not waited for.
	g2 := g
	g2.PerPeerRPM = 1
	rel, err := l.AcquireGroup(g2, "p", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return g2 }, "p", "m", 1, time.Second); !errors.As(err, &d) || d.Reason != RateLimited {
		t.Fatalf("over the rate: %v", err)
	}
	rel()
	// The owner's reserved slots are not waited for either.
	lo := New(Config{OwnerReservedSlots: 1, PerPeerConcurrent: 4, QueueLen: 2, QueueWait: time.Second}, false)
	start = time.Now()
	if _, err := lo.AcquireGroupWait(context.Background(), func() Group { return lo.Defaults("g") }, "p", "m", 1, time.Second); err == nil || time.Since(start) > 500*time.Millisecond {
		t.Fatalf("waited for a slot that peers never get: %v", err)
	}
}

// Limits that change while a request waits count when its slot is given:
// a group that was paused, and a quota that was used up, refuse it then,
// and the slot is free again.
func TestWaitingIsCheckedAgainWhenTheSlotIsGiven(t *testing.T) {
	for _, change := range []string{"pause", "quota"} {
		var tokens int64
		l := New(Config{PerPeerConcurrent: 4, QueueLen: 2, QueueWait: 5 * time.Second}, false)
		l.TokensToday = func(_, _ string) int64 { return tokens }
		g := l.Defaults("g")
		g.PerPeerTokensPerDay = 1000
		var mu sync.Mutex
		current := func() Group { mu.Lock(); defer mu.Unlock(); return g }
		hold, err := l.AcquireGroup(current(), "first", "m", 1)
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan error, 1)
		go func() {
			rel, err := l.AcquireGroupWait(context.Background(), current, "p", "m", 1, 5*time.Second)
			if err == nil {
				rel()
			}
			got <- err
		}()
		for l.Waiting() != 1 {
			time.Sleep(time.Millisecond)
		}
		want := Paused
		mu.Lock()
		if change == "pause" {
			g.Paused = true
		} else {
			tokens, want = 1000, QuotaExceeded
		}
		mu.Unlock()
		hold()
		var d *Denied
		if err := <-got; !errors.As(err, &d) || d.Reason != want {
			t.Fatalf("%s while waiting: %v", change, err)
		}
		if _, remote := l.Active("m"); remote != 0 || l.Waiting() != 0 {
			t.Fatalf("%s: %d running, %d waiting after the refusal", change, remote, l.Waiting())
		}
	}
}

// S19: a member is told how many requests of its own group wait, not of
// every group.
func TestWaitingInCountsOneGroup(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 4, QueueLen: 4, QueueWait: 5 * time.Second}, false)
	one, two := l.Defaults("one"), l.Defaults("two")
	hold, err := l.AcquireGroup(one, "first", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{}, 3)
	for _, w := range []struct {
		g    Group
		peer string
	}{{two, "a"}, {two, "b"}, {one, "c"}} {
		go func() {
			if release, err := l.AcquireGroupWait(ctx, func() Group { return w.g }, w.peer, "m", 1, 5*time.Second); err == nil {
				release()
			}
			done <- struct{}{}
		}()
	}
	for l.Waiting() != 3 {
		time.Sleep(time.Millisecond)
	}
	if a, b, c := l.WaitingIn("one"), l.WaitingIn("two"), l.WaitingIn("three"); a != 1 || b != 2 || c != 0 {
		t.Fatalf("waiting in one, two, three: %d, %d, %d; want 1, 2, 0", a, b, c)
	}
	cancel()
	for i := 0; i < 3; i++ {
		<-done
	}
	hold()
	if l.Waiting() != 0 || l.WaitingIn("two") != 0 {
		t.Fatalf("%d still waiting", l.Waiting())
	}
}

// HoldPeer keeps a peer's place among its requests at once and takes no
// slot (the serving node uses it while an answer is still being sent).
func TestHoldPeerCountsForThePeerOnly(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1}, false)
	g := l.Defaults("g")
	release, err := l.AcquireGroup(g, "p", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	sent := l.HoldPeer("g", "p")
	release()
	if _, remote := l.Active("m"); remote != 0 {
		t.Fatalf("%d slots held after the release", remote)
	}
	var d *Denied
	if _, err := l.AcquireGroup(g, "p", "m", 1); !errors.As(err, &d) || d.Reason != Busy || d.Slots {
		t.Fatalf("the same peer, while its answer is sent: %v", err)
	}
	other, err := l.AcquireGroup(g, "q", "m", 1)
	if err != nil {
		t.Fatalf("another peer: %v", err)
	}
	other()
	sent()
	sent() // a second call changes nothing
	again, err := l.AcquireGroup(g, "p", "m", 1)
	if err != nil {
		t.Fatalf("the peer, after its answer was sent: %v", err)
	}
	again()
}

// fix2ReqWait starts a request that waits and returns when it has its place.
func fix2ReqWait(t *testing.T, l *Limiter, g Group, peer, model string, ended chan<- error) {
	t.Helper()
	go func() {
		release, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, peer, model, 1, time.Minute)
		if err == nil {
			release()
		}
		ended <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		l.mu.Lock()
		has := slices.ContainsFunc(l.waiting, func(w *waiter) bool { return w.peer == peer && w.g.ID == g.ID })
		l.mu.Unlock()
		if has {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s of group %s got no place", peer, g.ID)
		}
		time.Sleep(time.Millisecond)
	}
}

// The places of the queue are shared between the groups that wait: a
// group alone may take all of them; a request of a group with at least two
// places fewer than the largest takes the place of that group's newest
// request (finding R2-ROUTE-3).
func TestQueuePlacesAreSharedBetweenGroups(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1, QueueLen: 8, QueueWait: time.Minute}, false)
	one, two, three := l.Defaults("one"), l.Defaults("two"), l.Defaults("three")
	hold, err := l.AcquireGroup(one, "busy", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	ended1, ended2 := make(chan error, 16), make(chan error, 16)
	for i := 0; i < 8; i++ {
		fix2ReqWait(t, l, one, fmt.Sprintf("a%d", i), "m", ended1)
	}
	if l.WaitingIn("one") != 8 {
		t.Fatalf("group one alone has %d places of 8", l.WaitingIn("one"))
	}
	// A ninth request of group one finds the queue full.
	var d *Denied
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return one }, "a8", "m", 1, time.Minute); !errors.As(err, &d) || !d.Slots {
		t.Fatalf("a ninth request of group one: %v", err)
	}
	// Group two gets a place for each request until both have four.
	for i := 0; i < 4; i++ {
		fix2ReqWait(t, l, two, fmt.Sprintf("b%d", i), "m", ended2)
		select {
		case err := <-ended1:
			if !errors.As(err, &d) || d.Reason != Busy || !d.Slots {
				t.Fatalf("the request that gave its place up was told: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no request of group one gave its place up")
		}
		if l.Waiting() != 8 || l.WaitingIn("two") != i+1 {
			t.Fatalf("%d wait, %d of group two", l.Waiting(), l.WaitingIn("two"))
		}
	}
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return two }, "b4", "m", 1, time.Minute); !errors.As(err, &d) || !d.Slots {
		t.Fatalf("a fifth request of group two, with four places each: %v", err)
	}
	if l.WaitingIn("one") != 4 || l.WaitingIn("two") != 4 {
		t.Fatalf("places: %d and %d", l.WaitingIn("one"), l.WaitingIn("two"))
	}
	// A third group gets places too; one member still has one place in a group.
	fix2ReqWait(t, l, three, "c0", "m", make(chan error, 1))
	fix2ReqWait(t, l, three, "c1", "m", make(chan error, 1))
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return three }, "c1", "m", 1, time.Minute); err == nil {
		t.Fatal("a member has two places in one group")
	}
	if l.Waiting() != 8 || l.WaitingIn("three") != 2 || l.WaitingIn("one") != 3 || l.WaitingIn("two") != 3 {
		t.Fatalf("places: %d, %d and %d", l.WaitingIn("one"), l.WaitingIn("two"), l.WaitingIn("three"))
	}
	if err := <-ended1; !errors.As(err, &d) || !d.Slots {
		t.Fatalf("the request of group one that gave its place to group three: %v", err)
	}
	// The requests that kept their place are served, the oldest first.
	hold()
	if err := <-ended1; err != nil {
		t.Fatalf("the oldest waiting request: %v", err)
	}
}

// A place in the queue is a request for the member's requests per minute,
// also when it gets no slot; a request that waited and was given a slot
// is counted once.
func TestQueuePlaceCountsAsARequest(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1, PerPeerRPM: 2, QueueLen: 8, QueueWait: 30 * time.Millisecond}, false)
	g := l.Defaults("g")
	hold, err := l.AcquireGroup(g, "busy", "m", 1)
	if err != nil {
		t.Fatal(err)
	}
	var d *Denied
	for i := 0; i < 2; i++ {
		start := time.Now()
		if _, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, "p", "m", 1, time.Minute); !errors.As(err, &d) || !d.Slots || time.Since(start) < 30*time.Millisecond {
			t.Fatalf("wait %d: %v after %s", i, err, time.Since(start))
		}
	}
	if _, err := l.AcquireGroupWait(context.Background(), func() Group { return g }, "p", "m", 1, time.Minute); !errors.As(err, &d) || d.Reason != RateLimited {
		t.Fatalf("a third wait in a minute under a limit of two requests: %v", err)
	}
	// Another member waits once and is served: one request, and a second
	// one is admitted under the same limit.
	l.cfg.QueueWait = time.Minute
	ended := make(chan error, 1)
	fix2ReqWait(t, l, g, "q", "m", ended)
	hold()
	if err := <-ended; err != nil {
		t.Fatalf("the request that waited: %v", err)
	}
	release, err := l.AcquireGroup(g, "q", "m", 1)
	if err != nil {
		t.Fatalf("the member's second request of the minute: %v", err)
	}
	release()
	if _, err := l.AcquireGroup(g, "q", "m", 1); !errors.As(err, &d) || d.Reason != RateLimited {
		t.Fatalf("the member's third request of the minute: %v", err)
	}
}
