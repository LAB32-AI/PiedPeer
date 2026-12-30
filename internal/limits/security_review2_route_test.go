package limits

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// R2-ROUTE-3 (section 4: "the queue of 8 places is shared by all groups
// and models"). Eight members of one group that wait for a slot of one
// model take every place. A member of another group that asks for another
// model, whose only slot is in use for a moment, is then refused at once
// instead of waiting. A place that times out is no request for the rate
// limit, so the eight can come back as often as they like.
func TestSecurityReview2_Route_OneGroupFillsTheQueueForAll(t *testing.T) {
	l := New(Config{PerPeerConcurrent: 1, PerPeerRPM: 2, QueueLen: 8, QueueWait: 300 * time.Millisecond}, false)
	one, two := l.Defaults("one"), l.Defaults("two")
	// Model "m1" is used by group one, "m2" by group two; one slot each.
	hold1, err := l.AcquireGroup(one, "busy1", "m1", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer hold1()
	hold2, err := l.AcquireGroup(two, "busy2", "m2", 1)
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 64)
	fill := func() {
		for i := 0; i < 8; i++ {
			peer := fmt.Sprintf("p%d", i)
			go func() {
				_, err := l.AcquireGroupWait(context.Background(), func() Group { return one }, peer, "m1", 1, time.Minute)
				ended <- err
			}()
		}
		// Changed with the fix: the test waited here until all eight had a
		// place, which is for ever once a place counts against the limit of
		// two requests a minute. It now also goes on when all eight were
		// refused.
		for l.Waiting() != 8 && len(ended) != 8 {
			time.Sleep(time.Millisecond)
		}
	}
	fill()
	if n := l.WaitingIn("two"); n != 0 {
		t.Fatalf("%d requests of group two wait", n)
	}
	// Victor, in group two, would wait a moment for the slot of "m2".
	start := time.Now()
	_, err = l.AcquireGroupWait(context.Background(), func() Group { return two }, "victor", "m2", 1, time.Minute)
	refusedAfter := time.Since(start)
	// The eight time out and come back, five times, with a limit of two
	// requests a minute for each of them.
	rounds := 1
	for ; rounds < 5; rounds++ {
		for i := 0; i < 8; i++ {
			if e := <-ended; e == nil {
				t.Fatal("a waiting request of group one was admitted")
			}
		}
		fill()
	}
	hold2()
	if err != nil && refusedAfter < 100*time.Millisecond {
		t.Fatalf("victor of group two was refused after %s (%v): the 8 places are taken by group one, which waits for another model; "+
			"the eight waited %d times each under a limit of 2 requests a minute", refusedAfter.Round(time.Millisecond), err, rounds)
	}
}
