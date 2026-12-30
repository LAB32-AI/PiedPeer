package node

import (
	"slices"
	"testing"
	"time"
)

// filesPlaced returns the sources that have a place, in order.
func filesPlaced(all []*pullSource) (out []*pullSource) {
	for _, s := range all {
		if !s.out.Load() {
			out = append(out, s)
		}
	}
	return out
}

// filesCanBePlaced is how many members must have a place: relayMost, or
// fewer when the others gave theirs up less than a Refresh ago (they wait
// that long, TestMemberThatGaveItsPlaceUpWaitsARefresh).
func filesCanBePlaced(all []*pullSource, at time.Time, turn time.Duration) int {
	n := 0
	for _, s := range all {
		if idle := s.idle.Load(); idle == 0 || at.UnixNano()-idle >= int64(turn)/relayTurns {
			n++
		}
	}
	return min(n, relayMost)
}

// filesGiveUp does what Pull's Options.Idle does for a member behind a
// relay that holds no piece the download lacks.
func filesGiveUp(s *pullSource, at time.Time) {
	s.passed.Store(at.UnixNano())
	s.idle.Store(at.UnixNano())
	s.out.Store(true)
}

// The copy of a model in a group whose members all sit behind a relay:
// the members that began the same download a moment ago say that they
// have pieces of it, and hold none yet. Whatever the draw, the member that
// has the model gets one of the two places after the others gave theirs
// up, and keeps it while its pieces match. Before, the two that the draw
// named kept their places and the download waited for its whole StallWait
// (3 of 10 runs of the simulation with 10 nodes, every download in them).
func TestRelayPlaceReachesTheMemberThatHasTheModel(t *testing.T) {
	const turn = time.Minute
	at := time.Now()
	var all []*pullSource
	for i := 0; i < 8; i++ {
		all = append(all, &pullSource{draw: uint64(i)})
	}
	holder := &pullSource{draw: 1 << 40, whole: true} // the last one in the draw
	all = append(all, holder)
	rounds := 0
	for ; holder.out.Load() || holder.since == 0; rounds++ {
		if rounds > len(all)/relayMost {
			t.Fatalf("the member with the model has no place after %d rounds", rounds)
		}
		at = at.Add(500 * time.Millisecond)
		giveRelayPlaces(all, relayMost, turn, at, nil)
		placed := filesPlaced(all)
		if want := filesCanBePlaced(all, at, turn); len(placed) != want {
			t.Fatalf("%d members have a place, want %d", len(placed), want)
		}
		for _, s := range placed {
			if s != holder {
				filesGiveUp(s, at.Add(time.Millisecond))
			}
		}
	}
	// It sends pieces that match: the place stays its own, for longer
	// than a turn, while the other place goes round.
	other := map[*pullSource]bool{}
	for i := 0; i < 400; i++ {
		at = at.Add(500 * time.Millisecond)
		holder.sent.Add(1)
		holder.good.Add(1)
		holder.lastGood.Store(at.UnixNano())
		giveRelayPlaces(all, relayMost, turn, at, nil)
		placed := filesPlaced(all)
		if len(placed) != filesCanBePlaced(all, at, turn) || placed[0] != holder {
			t.Fatalf("round %d: the member that sends the pieces lost its place", i)
		}
		if len(placed) > 1 {
			other[placed[1]] = true
			filesGiveUp(placed[1], at.Add(time.Millisecond))
		}
	}
	if len(other) != len(all)-1 {
		t.Errorf("the second place went to %d of the %d other members, want every one in turn", len(other), len(all)-1)
	}
	// When it has no further piece this node lacks it gives the place up
	// like the others, and waits its turn like them.
	at = at.Add(500 * time.Millisecond)
	filesGiveUp(holder, at)
	giveRelayPlaces(all, relayMost, turn, at.Add(time.Millisecond), nil)
	if !holder.out.Load() {
		t.Error("a member that gave its place up has it again while others wait")
	}
}

// What the order of the places is there for (the review of c6d5276): a
// member does not decide that it gets a place, by saying that it has the
// whole model or otherwise, and now it does not keep one by holding it
// either. Two members get places and send nothing that matches: they say
// "busy", or send more slowly than can be waited for. After one turn the
// places go to the next two, and the two come back only after every other
// member had a turn. Before, they kept the places for the whole download.
func TestRelayPlaceIsNotKeptWithoutPieces(t *testing.T) {
	const turn = time.Minute
	at := time.Now()
	var all []*pullSource
	for i := 0; i < 7; i++ {
		all = append(all, &pullSource{draw: uint64(10 + i)})
	}
	// Saying "I have it all" is worth nothing: the draw alone orders
	// members that are not known.
	claims := &pullSource{draw: 1 << 40, whole: true}
	all = append(all, claims)
	giveRelayPlaces(all, relayMost, turn, at, nil)
	silent := filesPlaced(all)
	if len(silent) != relayMost || silent[0].draw != 10 || silent[1].draw != 11 {
		t.Fatalf("the first places did not go by the draw")
	}
	// Within the turn they keep them: a piece through a relay takes time.
	giveRelayPlaces(all, relayMost, turn, at.Add(turn-time.Second), nil)
	if p := filesPlaced(all); len(p) != relayMost || p[0] != silent[0] || p[1] != silent[1] {
		t.Fatal("a member lost its place before its turn was over")
	}
	// After it, the next two; and so on through all of them.
	had := map[*pullSource]int{silent[0]: 1, silent[1]: 1}
	for round := 1; round < len(all)/relayMost; round++ {
		at = at.Add(turn + time.Second)
		giveRelayPlaces(all, relayMost, turn, at, nil)
		for _, s := range filesPlaced(all) {
			if had[s]++; had[s] > 1 {
				t.Fatalf("round %d: a member that sent nothing has a place again before the others had one", round)
			}
		}
	}
	if len(had) != len(all) {
		t.Fatalf("%d of %d members had a place after %d turns", len(had), len(all), len(all)/relayMost)
	}
	// A member whose request failed, or whose pieces did not match, is
	// behind all of them, as before.
	failed := &pullSource{draw: 0}
	failed.failed.Store(at.UnixNano())
	wrong := &pullSource{draw: 1}
	wrong.sent.Store(3)
	all = append(all, failed, wrong)
	at = at.Add(turn + time.Second)
	giveRelayPlaces(all, relayMost, turn, at, nil)
	if failed.standing() != 2 || wrong.standing() != 2 {
		t.Fatal("the test's failed sources do not count as failed")
	}
	if !failed.out.Load() || !wrong.out.Load() {
		t.Error("a member that failed has a place while others wait")
	}
	// No place at all when members behind a relay are not to be asked.
	giveRelayPlaces(all, 0, turn, at, nil)
	if n := len(filesPlaced(all)); n != 0 {
		t.Errorf("%d members have a place, want none", n)
	}
}

// filesGood does what Pull's Options.Verified does for a source.
func filesGood(s *pullSource, at time.Time) {
	s.sent.Add(1)
	s.good.Add(1)
	s.noteGood(at.UnixNano())
}

// Review finding F3. Two members behind a relay that work together keep
// both places by sending one piece that matches every 50 s each (about
// 80 kB/s), while a member that has the model and sends a piece every 2 s
// once gave a place up and waits. Before, it waited for the whole
// download. Now one place is lent to the members that wait, for one turn
// in relayLend+1, and among members that proved to hold the model the
// ones whose pieces come quickly go first: the member gets its trial, and
// then a place for good.
func TestRelayPlacesAreLentToMembersThatWait(t *testing.T) {
	const turn = time.Minute
	const step = 2 * time.Second
	at := time.Now()
	slowA, slowB := &pullSource{draw: 1}, &pullSource{draw: 2}
	honest := &pullSource{draw: 1 << 40}
	all := []*pullSource{slowA, slowB, honest}
	for i := 0; i < 5; i++ { // members that hold nothing
		all = append(all, &pullSource{draw: uint64(10 + i)})
	}
	// How it came about: the two proved themselves, the honest member
	// had a place before it had pieces and gave it up.
	filesGood(slowA, at)
	filesGood(slowB, at)
	honest.passed.Store(at.Add(-time.Hour).UnixNano())
	lend := &relayLending{}
	var got, kept int
	steps := int((2*relayLend + 2) * turn / step)
	for i := 1; i <= steps; i++ {
		at = at.Add(step)
		giveRelayPlaces(all, relayMost, turn, at, lend)
		for _, s := range filesPlaced(all) {
			switch {
			case s == slowA || s == slowB:
				if at.UnixNano()-s.lastGood.Load() >= int64(50*time.Second) {
					filesGood(s, at)
				}
			case s == honest:
				filesGood(s, at)
				if got == 0 {
					got = i
				}
				kept++
			default:
				filesGiveUp(s, at.Add(time.Millisecond))
			}
		}
	}
	if got == 0 {
		t.Fatalf("the member that has the model was not asked in %d turns: two members that send a piece every 50 s kept both places", 2*relayLend+2)
	}
	if limit := int((relayLend + 2) * turn / step); got > limit {
		t.Errorf("the member that has the model was first asked after %s, want within %d turns", time.Duration(got)*step, relayLend+2)
	}
	if kept < steps-got {
		t.Errorf("the member that sends a piece every 2 s had a place in %d of the %d steps after it was first asked", kept, steps-got+1)
	}
}

// Lending costs two members that send quickly little when the members
// that wait hold nothing: those give the place back at once.
func TestLendingAPlaceCostsQuickMembersLittle(t *testing.T) {
	const turn = time.Minute
	const step = 2 * time.Second
	at := time.Now()
	a, b := &pullSource{draw: 1}, &pullSource{draw: 2}
	all := []*pullSource{a, b}
	for i := 0; i < 6; i++ {
		all = append(all, &pullSource{draw: uint64(10 + i)})
	}
	filesGood(a, at)
	filesGood(b, at)
	lend := &relayLending{}
	steps := int(3 * (relayLend + 1) * turn / step)
	both := 0
	for i := 0; i < steps; i++ {
		at = at.Add(step)
		giveRelayPlaces(all, relayMost, turn, at, lend)
		n := 0
		for _, s := range filesPlaced(all) {
			if s == a || s == b {
				filesGood(s, at)
				n++
			} else {
				filesGiveUp(s, at.Add(time.Millisecond))
			}
		}
		if n == 2 {
			both++
		}
	}
	if both*100 < steps*90 {
		t.Errorf("two members that send quickly had both places in %d of %d steps, want 90%% or more", both, steps)
	}
}

// Review finding F4. A member behind a relay whose requests fail is last
// for a minute. When the minute is over it does not come back as a member
// that never had a place, ahead of the members that gave theirs up: it
// lost its place then, and waits behind those that wait already.
func TestFailedMemberComesBackBehindThoseThatWait(t *testing.T) {
	const turn = time.Minute
	at := time.Now()
	failing := &pullSource{draw: 0}
	all := []*pullSource{failing}
	for i := 0; i < 12; i++ { // enough that some always wait longer than a Refresh
		all = append(all, &pullSource{draw: uint64(10 + i)})
	}
	giveRelayPlaces(all, relayMost, turn, at, nil)
	if failing.out.Load() {
		t.Fatal("the first place did not go by the draw")
	}
	failing.failed.Store(at.UnixNano()) // its request fails
	back := 0
	for i := 1; i <= 45; i++ { // 90 s, a step every 2 s
		at = at.Add(2 * time.Second)
		giveRelayPlaces(all, relayMost, turn, at, nil)
		if i == 1 {
			if !failing.out.Load() {
				t.Fatal("a member whose request just failed kept its place")
			}
			// standing goes by the clock, this test by `at`: from here
			// the failure counts as more than a minute old. What is
			// shown is the order among the members that wait.
			failing.failed.Store(time.Now().Add(-2 * time.Minute).UnixNano())
			if failing.class() != 1 {
				t.Fatalf("class %d, want 1", failing.class())
			}
		}
		for _, s := range filesPlaced(all) {
			if s != failing {
				filesGiveUp(s, at.Add(time.Millisecond))
			} else if back == 0 {
				back = i
			}
		}
	}
	// It waits as a member does that gave its place up when its minute
	// was over (step 30): the others, who gave theirs up before, go first.
	if back < 30 {
		t.Fatalf("the member whose request failed has a place again at step %d (0 = never), ahead of members that gave theirs up before its minute was over", back)
	}
}

// How long the answer to "who has the model" is used before the question
// is asked again. Until 2026-12-29 the wait doubled every time the
// download looked at its sources (every Refresh), also when it only used
// the last answer again: after three looks it was 80 s. A download that
// began when one member had the model kept that one source for 80 s while
// dozens of others got the model (the slowest downloads of the 200-node
// simulation: 24 to 32 s where the median is 16 s).
func TestSourcesAreAskedForAgainSoonWhileTheyAreFew(t *testing.T) {
	// The wait grows only when the question was asked.
	w := feedPace(0, true, relayBelow)
	if w != feedFastest {
		t.Fatalf("first wait %s, want %s", w, feedFastest)
	}
	for i := 0; i < 5; i++ {
		if again := feedPace(w, false, relayBelow); again != w {
			t.Fatalf("the wait went from %s to %s though nobody was asked", w, again)
		}
	}
	var got []time.Duration
	for i := 0; i < 5; i++ {
		w = feedPace(w, true, relayBelow)
		got = append(got, w)
	}
	if want := []time.Duration{20 * time.Second, 40 * time.Second, 80 * time.Second, 80 * time.Second, 80 * time.Second}; !slices.Equal(got, want) {
		t.Fatalf("waits with %d sources: %v, want %v", relayBelow, got, want)
	}
	// With fewer than relayBelow sources it does not grow at all, and it
	// comes back to the shortest when sources are lost.
	for n := 1; n < relayBelow; n++ {
		w = 0
		for i := 0; i < 6; i++ {
			if w = feedPace(w, true, n); w != feedFastest {
				t.Fatalf("with %d source(s) the question waits %s, want %s every time", n, w, feedFastest)
			}
		}
		if w = feedPace(feedSlowest, false, n); w != feedFastest {
			t.Fatalf("after falling to %d source(s) the question waits %s, want %s", n, w, feedFastest)
		}
	}
	// Never faster than feedFastest while there is a source; at once
	// without one.
	if w := feedPace(feedFastest, true, 0); w != 0 {
		t.Fatalf("without a source the wait is %s, want none", w)
	}
}

// A member behind a relay that gave its place up because it holds nothing
// new does not get it back at once, also when nobody else can take it:
// before, a download with one such member gave it the place again every
// quarter of a Refresh and asked it each time what it has (40 times in
// 20 s in the simulation). Now it waits one Refresh from when it gave the
// place up. The wait is the member's, not the place's: the next member
// takes the place at once.
func TestMemberThatGaveItsPlaceUpWaitsARefresh(t *testing.T) {
	const turn = time.Minute
	const refresh = turn / relayTurns
	at := time.Now()
	only := &pullSource{draw: 1}
	all := []*pullSource{only}
	giveRelayPlaces(all, relayMost, turn, at, nil)
	if only.out.Load() {
		t.Fatal("the only member has no place")
	}
	gave := at.Add(time.Millisecond)
	filesGiveUp(only, gave)
	for d := refresh / 4; d < refresh; d += refresh / 4 {
		giveRelayPlaces(all, relayMost, turn, gave.Add(d), nil)
		if !only.out.Load() {
			t.Fatalf("the member has its place again %s after it gave it up, want not before %s", d, refresh)
		}
	}
	giveRelayPlaces(all, relayMost, turn, gave.Add(refresh), nil)
	if only.out.Load() {
		t.Fatalf("the member has no place %s after it gave it up", refresh)
	}
	// With others to ask, the places go on to them at once.
	a, b, c := &pullSource{draw: 1}, &pullSource{draw: 2}, &pullSource{draw: 3}
	all = []*pullSource{a, b, c}
	giveRelayPlaces(all, relayMost, turn, at, nil)
	filesGiveUp(a, at.Add(time.Millisecond))
	giveRelayPlaces(all, relayMost, turn, at.Add(2*time.Millisecond), nil)
	if a.out.Load() == false || b.out.Load() || c.out.Load() {
		t.Fatalf("after the first gave its place up: out = %v %v %v, want true false false", a.out.Load(), b.out.Load(), c.out.Load())
	}
}

// The check of 604e501 found that a member that waits for its next place
// was handed to the download all the same: the list of sources took the
// first relayMost members behind a relay, whether they had a place or
// not. Only members with a place are sources.
func TestMemberWithoutAPlaceIsNotASource(t *testing.T) {
	const turn = time.Minute
	at := time.Now()
	only := &pullSource{draw: 1}
	relayed := []*pullSource{only}
	giveRelayPlaces(relayed, relayMost, turn, at, nil)
	if got := feedSources(nil, relayed, 16); len(got) != 1 || got[0] != only {
		t.Fatalf("%d sources, want the member with the place", len(got))
	}
	filesGiveUp(only, at.Add(time.Millisecond))
	giveRelayPlaces(relayed, relayMost, turn, at.Add(time.Second), nil)
	if got := feedSources(nil, relayed, 16); len(got) != 0 {
		t.Fatalf("a member that gave its place up a second ago and waits is one of %d source(s)", len(got))
	}
	// Direct members first, and no more than the most.
	d1, d2 := &pullSource{}, &pullSource{}
	a, b, c := &pullSource{draw: 1}, &pullSource{draw: 2}, &pullSource{draw: 3}
	relayed = []*pullSource{a, b, c}
	giveRelayPlaces(relayed, relayMost, turn, at, nil)
	got := feedSources([]*pullSource{d1, d2}, relayed, 16)
	if want := []*pullSource{d1, d2, a, b}; !slices.Equal(got, want) {
		t.Fatalf("sources %v, want the two direct members and the two with a place", got)
	}
	if got := feedSources([]*pullSource{d1, d2}, relayed, 3); len(got) != 3 {
		t.Fatalf("%d sources, want 3", len(got))
	}
}

// While the only members there are wait for their next place, the
// download has no source. That is no reason to ask every link who has
// the model four times in every Refresh, as a download without a source
// does: the last answer is used until feedFastest is over.
func TestLastAnswerIsUsedWhileMembersWaitForAPlace(t *testing.T) {
	type c struct {
		have            bool
		since, wait     time.Duration
		working, gaveUp bool
		waiting, want   bool
		what            string
	}
	for _, c := range []c{
		{have: false, since: time.Second, wait: feedFastest, working: true, want: false, what: "no answer yet"},
		{have: true, since: time.Second, wait: feedFastest, working: true, want: true, what: "sources in use, answer young"},
		{have: true, since: feedFastest, wait: feedFastest, working: true, want: false, what: "answer old"},
		{have: true, since: time.Second, wait: 0, want: false, what: "no source and nobody waits for a place"},
		{have: true, since: time.Second, wait: feedFastest, gaveUp: true, want: true, what: "a place was given up"},
		{have: true, since: time.Second, wait: 0, waiting: true, want: true, what: "no source, members wait for a place"},
		{have: true, since: feedFastest - time.Second, wait: 0, waiting: true, want: true, what: "the same, later"},
		{have: true, since: feedFastest, wait: 0, waiting: true, want: false, what: "the same, after feedFastest"},
	} {
		if got := feedReuse(c.have, c.since, c.wait, c.working, c.gaveUp, c.waiting); got != c.want {
			t.Errorf("%s: last answer used again = %v, want %v", c.what, got, c.want)
		}
	}
}
