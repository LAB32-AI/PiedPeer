package p2p

import (
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// fix2FilesUpload takes a slot for a member and notes an upload that began
// `age` ago and wrote `chunks` chunks, the last one just now.
func fix2FilesUpload(t *testing.T, u *uploads, p peer.ID, relayed bool, age time.Duration, chunks int, cut *atomic.Int32) *upload {
	t.Helper()
	if _, ok := u.take(p, relayed); !ok {
		t.Fatalf("no slot for %s", p)
	}
	up := u.begin(p, relayed, func() {})
	u.mu.Lock()
	if up.since.Equal(up.began) {
		up.since = up.since.Add(-age)
	}
	up.began = up.began.Add(-age)
	up.cut = func() { cut.Add(1) }
	for i := 0; i < chunks; i++ {
		up.done[up.n%slowChunks] = time.Now()
		up.n++
	}
	u.mu.Unlock()
	return up
}

// Finding R2-FILES-2: when no slot is free, the slot of an upload that is
// old enough and too slow goes to the member that asks; an upload that is
// young or fast keeps its slot, and the member that lost one waits, longer
// each time.
func TestUploadSlotOfASlowMemberIsTaken(t *testing.T) {
	u := newUploads(3, 0)
	var cutYoung, cutFast, cutSlow atomic.Int32
	fix2FilesUpload(t, u, "young", false, slowWindow-time.Second, 0, &cutYoung)
	fix2FilesUpload(t, u, "fast", false, time.Minute, slowChunks, &cutFast)
	var cutThird atomic.Int32
	third := fix2FilesUpload(t, u, "third", false, time.Minute, 2*slowChunks, &cutThird)
	if _, ok := u.take("carol", false); ok || cutYoung.Load()+cutFast.Load()+cutThird.Load() != 0 {
		t.Fatal("a young or fast upload lost its slot")
	}
	u.end(third, time.Second, true, nil)
	slow := fix2FilesUpload(t, u, "slow", false, time.Minute, slowChunks-1, &cutSlow)
	if _, ok := u.take("carol", false); !ok {
		t.Fatal("with a slow upload holding a slot, a member that asked found none")
	}
	time.Sleep(50 * time.Millisecond) // cut runs on its own
	u.mu.Lock()
	used, perPeer := u.used, u.perPeer["slow"]
	u.mu.Unlock()
	if cutSlow.Load() != 1 || cutYoung.Load() != 0 || cutFast.Load() != 0 || used != 3 || perPeer != 0 || !slow.taken {
		t.Fatalf("cut: slow %d, young %d, fast %d; %d slots in use; slow holds %d", cutSlow.Load(), cutYoung.Load(), cutFast.Load(), used, perPeer)
	}
	// The slot is not given back a second time when the upload ends.
	u.end(slow, time.Second, false, os.ErrDeadlineExceeded)
	u.mu.Lock()
	used = u.used
	u.mu.Unlock()
	if used != 3 {
		t.Fatalf("after the end of an upload whose slot was taken, %d slots are in use, want 3", used)
	}
	// The member waits; the wait is told and grows.
	wait, ok := u.take("slow", false)
	if ok || wait < busyWaitMin || wait > busyWaitMax {
		t.Fatalf("the member whose slot was taken: ok=%v, wait %s", ok, wait)
	}
	var waits []time.Duration
	u.mu.Lock()
	now := time.Now()
	waits = append(waits, u.slow["slow"].until.Sub(now))
	for i := 0; i < 6; i++ {
		u.rest("slow", now)
		waits = append(waits, u.slow["slow"].until.Sub(now))
	}
	u.rest("other", now.Add(-2*slowForget)) // long ago
	u.rest("other", now)
	again := u.slow["other"].until.Sub(now)
	u.mu.Unlock()
	if waits[0] < slowWaitMin-time.Second || waits[0] > slowWaitMin || waits[1] != 2*slowWaitMin || waits[6] != slowWaitMax {
		t.Fatalf("waits %v, want from %s doubling to %s", waits, slowWaitMin, slowWaitMax)
	}
	if again != slowWaitMin {
		t.Fatalf("a member that was not cut for a long time waits %s, want %s", again, slowWaitMin)
	}
	// A member that took nothing for the time of a chunk waits as well.
	u = newUploads(1, 0)
	var cut atomic.Int32
	silent := fix2FilesUpload(t, u, "silent", false, time.Second, 0, &cut)
	u.end(silent, time.Second, false, os.ErrDeadlineExceeded)
	if _, ok := u.take("silent", false); ok {
		t.Fatal("a member whose upload was cut for taking nothing got a slot at once")
	}
	if _, ok := u.take("carol", false); !ok {
		t.Fatal("the slot of the silent member is not free")
	}
	// The table of members that wait is bounded.
	u.mu.Lock()
	for i := 0; i < 3*4096; i++ {
		u.rest(peer.ID(string(rune(i+1000))), now)
	}
	n := len(u.slow)
	u.mu.Unlock()
	if n > 2*4096 {
		t.Fatalf("%d members are kept as waiting", n)
	}
}

// Through a relay only an upload through a relay gives its slot, and a
// member that holds its own share of slots takes nobody's.
func TestUploadSlotTakenOnlyWhereItHelps(t *testing.T) {
	u := newUploads(8, 0)
	var cutDirect, cutRelayed, cutOwn atomic.Int32
	fix2FilesUpload(t, u, "direct", false, time.Minute, 0, &cutDirect)
	for i := 0; i < u.relaySlots(); i++ {
		fix2FilesUpload(t, u, peer.ID(string(rune('r'+i))), true, time.Minute, 0, &cutRelayed)
	}
	if _, ok := u.take("carol", true); !ok {
		t.Fatal("no relayed slot although a slow relayed upload holds one")
	}
	time.Sleep(50 * time.Millisecond)
	if cutDirect.Load() != 0 || cutRelayed.Load() != 1 {
		t.Fatalf("cut: direct %d, relayed %d", cutDirect.Load(), cutRelayed.Load())
	}
	fix2FilesUpload(t, u, "own", false, time.Second, 0, &cutOwn)
	fix2FilesUpload(t, u, "own", false, time.Second, 0, &cutOwn)
	if _, ok := u.take("own", false); ok {
		t.Fatal("a member got a third upload")
	}
	time.Sleep(50 * time.Millisecond)
	if cutDirect.Load() != 0 {
		t.Fatal("a member that holds its two uploads took the slot of another")
	}
}

// Under a speed cap this node sends slowly itself: what an upload must
// take to keep its slot is a quarter of its share of the cap at most, and
// it is never nothing: a node with a low cap uses fewer slots (never fewer
// than three), so that a quarter of a share is at least one chunk in
// slowWindow, and where three slots get less than that it counts over a
// longer time.
//
// Changed with the fix of the limit left under S16: this test said that
// 8 slots at 100 or 1 kB/s and 256 slots at 1000 kB/s ask for 0 chunks,
// and that under a low cap the slot of a slow upload is NOT taken. That
// was the limit itself. The rule it also checked stays: never more than a
// quarter of the share is asked for.
func TestSlowUploadUnderASpeedCap(t *testing.T) {
	for _, c := range []struct {
		slots, kbps, wantSlots, want int
		over                         time.Duration
	}{
		{8, 0, 8, slowChunks, slowWindow}, {8, 100000, 8, slowChunks, slowWindow}, {8, 2000, 8, slowChunks, slowWindow},
		{8, 1000, 8, 7, slowWindow}, {8, 140, 8, 1, slowWindow}, {8, 100, 5, 1, slowWindow}, {8, 64, 3, 1, slowWindow},
		{8, 20, 3, 1, 39321600 * time.Microsecond}, {8, 1, 3, 1, 786432 * time.Millisecond},
		{1, 100, 1, 5, slowWindow}, {2, 10, 2, 1, 52428800 * time.Microsecond}, {256, 1000, 57, 1, slowWindow},
	} {
		u := newUploads(c.slots, c.kbps)
		got, over := u.slowNeed(), u.slowTime()
		if got != c.want || u.slots != c.wantSlots || over != c.over {
			t.Errorf("%d slots, cap %d kB/s: %d slots in use and %d chunks in %s, want %d slots and %d chunks in %s",
				c.slots, c.kbps, u.slots, got, over, c.wantSlots, c.want, c.over)
		}
		if got < 1 {
			t.Errorf("%d slots, cap %d kB/s: no upload is ever too slow", c.slots, c.kbps)
		}
		if c.kbps > 0 {
			// What one upload gets in that time when every slot is in use.
			share := int64(c.kbps) * 1000 * int64(over) / int64(time.Second) / int64(u.slots)
			if asked := int64(got) * uploadChunk; asked*4 > share {
				t.Errorf("%d slots, cap %d kB/s: %d bytes are asked for of a share of %d", c.slots, c.kbps, asked, share)
			}
		}
	}
	// Under a low cap the slot of an upload that takes nothing is taken
	// too, once it is as old as the time counted over.
	u := newUploads(8, 30) // three slots, counted over 26 s
	var cut atomic.Int32
	fix2FilesUpload(t, u, "slow", false, time.Hour, 0, &cut)
	fix2FilesUpload(t, u, "slow", false, time.Hour, 0, &cut)
	fix2FilesUpload(t, u, "slow2", false, time.Hour, 0, &cut)
	if _, ok := u.take("carol", false); !ok {
		t.Fatal("under a low cap the slot of an upload that takes nothing was not given to the member that asked")
	}
	u = newUploads(1, 1) // one chunk takes 65 s at the cap; counted over 262 s
	fix2FilesUpload(t, u, "young", false, 200*time.Second, 0, &cut)
	if _, ok := u.take("carol", false); ok {
		t.Fatal("at 1 kB/s an upload of 200 s lost its slot: the cap itself gives it one chunk in 65 s, and four are waited for")
	}
}

// One member never holds every slot of a node that has more than one,
// whatever a speed cap leaves of the slots: two members are always sent
// pieces at the same time.
func TestOneMemberNeverHoldsEverySlot(t *testing.T) {
	for _, c := range []struct{ slots, kbps, wantSlots, wantOwn int }{
		{8, 0, 8, 2}, {8, 64, 3, 2}, {8, 1, 3, 2}, {3, 0, 3, 2}, {2, 0, 2, 1}, {2, 10, 2, 1}, {1, 0, 1, 1}, {1, 10, 1, 1},
	} {
		u := newUploads(c.slots, c.kbps)
		got := 0
		for {
			if _, ok := u.take("alice", false); !ok {
				break
			}
			got++
		}
		if u.slots != c.wantSlots || got != c.wantOwn {
			t.Errorf("%d slots, cap %d kB/s: %d slots in use, one member holds %d; want %d and %d", c.slots, c.kbps, u.slots, got, c.wantSlots, c.wantOwn)
		}
		if _, ok := u.take("bob", false); ok != (u.slots > 1) {
			t.Errorf("%d slots, cap %d kB/s: while one member holds %d, another is given a slot: %v", c.slots, c.kbps, got, ok)
		}
	}
}

// A member cannot renew the time it may be slow by ending its upload and
// asking again, and the second upload it leaves unfinished within a minute
// makes it wait if it took them too slowly; one broken upload costs
// nothing, and broken uploads that were taken fast cost nothing either
// (since 2026-12-29: a relay that cuts connections ends them like that).
func TestSlowMemberCannotStartAgain(t *testing.T) {
	u := newUploads(1, 0)
	var cut atomic.Int32
	reset := errors.New("stream reset")
	// 14 s, 8 chunks, ended by the member.
	first := fix2FilesUpload(t, u, "m", false, 14*time.Second, 8, &cut)
	u.end(first, 14*time.Second, false, reset)
	// One unfinished upload: a slot at once.
	second := fix2FilesUpload(t, u, "m", false, 0, 4, &cut)
	if !second.since.Before(second.began) || second.carried != 8 {
		t.Fatalf("the next upload does not carry the first: since %s before it began, %d chunks", second.began.Sub(second.since), second.carried)
	}
	// Its own first seconds are spared.
	if _, ok := u.take("carol", false); ok {
		t.Fatal("an upload lost its slot in its first moment")
	}
	// Then it counts as 14 s + 5 s old with 12 chunks: under 10 in 15 s.
	u.mu.Lock()
	second.began = second.began.Add(-5 * time.Second)
	second.since = second.since.Add(-5 * time.Second)
	u.mu.Unlock()
	if _, ok := u.take("carol", false); !ok {
		t.Fatal("a member that ended a slow upload and asked again kept the slot against a member that waits")
	}
	u.release("carol", false, time.Second, true)
	// A member that takes the piece fast after a break keeps its slot.
	u = newUploads(1, 0)
	first = fix2FilesUpload(t, u, "m", false, 3*time.Second, 30, &cut)
	u.end(first, 3*time.Second, false, reset)
	second = fix2FilesUpload(t, u, "m", false, 20*time.Second, 40, &cut)
	u.mu.Lock()
	second.since = second.since.Add(-20 * time.Second) // 70 chunks in 23 s
	u.mu.Unlock()
	if _, ok := u.take("carol", false); ok {
		t.Fatal("a fast upload after a broken one lost its slot")
	}
	// Its second unfinished upload within a minute, 70 chunks in 23 s:
	// no wait. (Until 2026-12-29 this member waited; see slowCarry.)
	u.end(second, time.Second, false, reset)
	if wait, ok := u.take("m", false); !ok {
		t.Fatalf("a member that took two broken uploads fast was told to wait %s", wait)
	}
	u.release("m", false, time.Second, true)
	// The second unfinished upload within a minute of a member that
	// takes them slowly, 12 chunks in 28 s: the member waits.
	u = newUploads(2, 0)
	first = fix2FilesUpload(t, u, "m", false, 14*time.Second, 8, &cut)
	u.end(first, 14*time.Second, false, reset)
	second = fix2FilesUpload(t, u, "m", false, 14*time.Second, 4, &cut)
	u.mu.Lock()
	second.since = second.since.Add(-14 * time.Second)
	u.mu.Unlock()
	u.end(second, 14*time.Second, false, reset)
	if wait, ok := u.take("m", false); ok || wait < busyWaitMin {
		t.Fatalf("after two slow unfinished uploads in a minute: ok=%v wait %s", ok, wait)
	}
	// And one that ends its uploads before it took anything.
	u = newUploads(2, 0)
	for i := 0; i < 2; i++ {
		up := fix2FilesUpload(t, u, "m", false, 10*time.Millisecond, 0, &cut)
		u.end(up, 10*time.Millisecond, false, reset)
	}
	if wait, ok := u.take("m", false); ok || wait < busyWaitMin {
		t.Fatalf("after two uploads ended before a chunk was taken: ok=%v wait %s", ok, wait)
	}
	// Uploads that are sent whole never count.
	u = newUploads(1, 0)
	for i := 0; i < 5; i++ {
		up := fix2FilesUpload(t, u, "m", false, time.Second, 64, &cut)
		u.end(up, time.Second, true, nil)
	}
	if len(u.slow) != 0 {
		t.Fatal("a member whose uploads were all sent is in the table")
	}
}

// Uploads that broke while they were taken fast are no store of time to
// be slow in: after any number of them a member that then takes its piece
// slowly loses the slot to a member that waits about as soon as one that
// was never fast, and waits itself when it breaks its slow uploads.
func TestFastBrokenUploadsDoNotPayForASlowOne(t *testing.T) {
	u := newUploads(1, 0)
	var cut atomic.Int32
	reset := errors.New("stream reset")
	// Forty uploads of 60 chunks each, taken in a moment and broken.
	for i := 0; i < 40; i++ {
		up := fix2FilesUpload(t, u, "m", false, 100*time.Millisecond, 60, &cut)
		u.end(up, 100*time.Millisecond, false, reset)
		if _, ok := u.take("m", false); !ok {
			t.Fatalf("a member that takes its uploads fast was told to wait after %d broken ones", i+1)
		}
		u.release("m", false, time.Second, true)
	}
	// Then one that takes a single chunk and nothing after it.
	stalled := fix2FilesUpload(t, u, "m", false, 0, 1, &cut)
	if stalled.carried > 2*slowChunks {
		t.Fatalf("the upload carries %d chunks of the broken ones, want at most %d", stalled.carried, 2*slowChunks)
	}
	// What it carries is good for two windows at most, and its own first
	// window is judged by what it took itself once that is over.
	u.mu.Lock()
	stalled.began = stalled.began.Add(-2*slowWindow - time.Second)
	stalled.since = stalled.since.Add(-2*slowWindow - time.Second)
	u.mu.Unlock()
	if _, ok := u.take("carol", false); !ok {
		t.Fatal("a member that took 40 broken uploads fast and then stopped reading kept the slot against a member that waits")
	}
	for end := time.Now().Add(2 * time.Second); cut.Load() != 1; time.Sleep(time.Millisecond) { // the stream is ended on its own goroutine
		if time.Now().After(end) {
			t.Fatalf("%d uploads cut, want 1", cut.Load())
		}
	}
	u.release("carol", false, time.Second, true)
	// The same member, breaking a slow upload after the fast ones: it waits.
	u = newUploads(1, 0)
	for i := 0; i < 40; i++ {
		up := fix2FilesUpload(t, u, "m", false, 100*time.Millisecond, 60, &cut)
		u.end(up, 100*time.Millisecond, false, reset)
	}
	up := fix2FilesUpload(t, u, "m", false, 0, 1, &cut)
	u.mu.Lock()
	up.began = up.began.Add(-2*slowWindow - time.Second)
	up.since = up.since.Add(-2*slowWindow - time.Second)
	u.mu.Unlock()
	u.end(up, 2*slowWindow, false, reset)
	if wait, ok := u.take("m", false); ok || wait < busyWaitMin {
		t.Fatalf("after fast broken uploads and then a slow one: ok=%v wait %s", ok, wait)
	}
}

// A member that lets a few chunks of a piece land, ends the stream and
// asks again makes this node read a whole piece from the disk every time
// for the little it takes (the reviewer of 578dedd ran 5,000 such rounds
// without a wait). The third such upload in a row makes the member wait
// when it took less than a quarter of what was read for it since the
// first; a member whose line or relay breaks uploads that it takes for
// the most part never waits.
func TestMemberThatTakesLittleOfWhatIsReadWaits(t *testing.T) {
	const piece = 4 << 20
	var cut atomic.Int32
	reset := errors.New("stream reset")
	u := newUploads(8, 0)
	rounds := 0
	for ; rounds < 10; rounds++ {
		if _, ok := u.take("m", false); !ok {
			break
		}
		u.release("m", false, time.Second, true)
		up := fix2FilesUpload(t, u, "m", false, 50*time.Millisecond, 3, &cut) // 192 kB of 4 MiB, fast
		u.mu.Lock()
		up.size = piece
		u.mu.Unlock()
		u.end(up, 50*time.Millisecond, false, reset)
	}
	if rounds != 3 {
		t.Fatalf("a member that takes 3 chunks of every piece and ends the stream was served %d times before it had to wait, want 3", rounds)
	}
	if wait, _ := u.take("m", false); wait < busyWaitMin {
		t.Fatalf("wait %s", wait)
	}
	// A relay that cuts every connection after 9 MB (the relay of
	// TestModelFilesGoThroughARelayThatCutsConnections): two pieces go
	// out whole, the third is cut after 1 MB, its rest is asked for and
	// goes out, and so on, as fast as the line is. Twenty cuts in a row.
	u = newUploads(8, 0)
	whole := func(size int) {
		up := fix2FilesUpload(t, u, "m", false, 50*time.Millisecond, size/uploadChunk, &cut)
		u.mu.Lock()
		up.size = size
		u.mu.Unlock()
		u.end(up, 50*time.Millisecond, true, nil)
	}
	for i := 0; i < 20; i++ {
		whole(piece)
		whole(piece)
		up := fix2FilesUpload(t, u, "m", false, 50*time.Millisecond, 16, &cut) // cut after 1 MB
		u.mu.Lock()
		up.size = piece
		u.mu.Unlock()
		u.end(up, 50*time.Millisecond, false, reset)
		if wait, ok := u.take("m", false); !ok {
			t.Fatalf("a member behind a relay that cuts connections was told to wait %s after cut %d", wait, i+1)
		}
		u.release("m", false, time.Second, true)
		whole(piece - 16*uploadChunk) // the rest of the piece that was cut
	}
	// And the worst an honest line does: every piece cut in its middle
	// and continued. Half of what is read is taken.
	u = newUploads(8, 0)
	for i := 0; i < 20; i++ {
		up := fix2FilesUpload(t, u, "m", false, 50*time.Millisecond, 32, &cut)
		u.mu.Lock()
		up.size = piece
		u.mu.Unlock()
		u.end(up, 50*time.Millisecond, false, reset)
		if wait, ok := u.take("m", false); !ok {
			t.Fatalf("a member whose every piece broke in the middle was told to wait %s after break %d", wait, i+1)
		}
		u.release("m", false, time.Second, true)
		whole(piece / 2)
	}
}

// What a member carries from its unfinished uploads goes to one upload,
// not to every upload it has at the same time: after one burst of 20
// chunks and a reset, two uploads that take nothing for 13 s are not both
// paid for by the burst, and the member waits.
func TestCarriedChunksGoToOneUpload(t *testing.T) {
	var cut atomic.Int32
	reset := errors.New("stream reset")
	u := newUploads(8, 0)
	burst := fix2FilesUpload(t, u, "m", false, 100*time.Millisecond, 20, &cut)
	u.end(burst, 100*time.Millisecond, false, reset)
	a := fix2FilesUpload(t, u, "m", false, 13*time.Second, 0, &cut)
	b := fix2FilesUpload(t, u, "m", false, 13*time.Second, 0, &cut)
	if a.carried != 20 || b.carried != 0 || !b.since.Equal(b.began.Add(13*time.Second)) && !b.since.Equal(b.began) {
		t.Fatalf("the two uploads carry %d and %d chunks, want 20 and 0", a.carried, b.carried)
	}
	u.end(a, 13*time.Second, false, reset)
	u.end(b, 13*time.Second, false, reset)
	if wait, ok := u.take("m", false); ok || wait < busyWaitMin {
		t.Fatalf("after a burst and two uploads that took nothing for 13 s: ok=%v wait %s", ok, wait)
	}
}

// The slow uploads of a member stay with it: a small request that goes
// out whole between a slow unfinished upload and the next one does not
// take them away. The upload that follows is judged with them and loses
// its slot to a member that waits as soon as its own first seconds are
// over, not a whole window later.
func TestSmallWholeUploadDoesNotClearSlowOnes(t *testing.T) {
	var cut atomic.Int32
	reset := errors.New("stream reset")
	u := newUploads(1, 0)
	slow := fix2FilesUpload(t, u, "m", false, 14*time.Second, 2, &cut)
	u.end(slow, 14*time.Second, false, reset)
	tail := fix2FilesUpload(t, u, "m", false, 0, 0, &cut) // the last bytes of a piece
	u.end(tail, 10*time.Millisecond, true, nil)
	stalled := fix2FilesUpload(t, u, "m", false, 0, 0, &cut)
	if !stalled.since.Before(stalled.began) {
		t.Fatal("the upload after a slow one and a small whole one counts as a new one")
	}
	u.mu.Lock()
	stalled.began = stalled.began.Add(-slowStreamGrace - time.Second)
	stalled.since = stalled.since.Add(-slowStreamGrace - time.Second)
	u.mu.Unlock()
	if _, ok := u.take("carol", false); !ok {
		t.Fatal("a member that was slow, sent one small request that went out whole and then stopped reading kept the slot against a member that waits")
	}
}
