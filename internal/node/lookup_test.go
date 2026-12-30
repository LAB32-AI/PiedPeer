package node

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Requests of one node for the same model at the same moment share one
// question to the members; a later request asks again.
func TestRequestsAtOnceShareOneLookup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	id := importModel(t, a, "qwen", 64<<10, true)

	var wg sync.WaitGroup
	got := make([]*lookup, 8)
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i] = b.lookFor(ctxT(t), nil, "qwen", "")
		}()
	}
	wg.Wait()
	for i, l := range got {
		if l != got[0] {
			t.Fatalf("request %d asked the members itself", i)
		}
	}
	if len(got[0].peers) != 1 || got[0].missed != 0 {
		t.Fatalf("the shared answer: %d member(s), %d silent", len(got[0].peers), got[0].missed)
	}
	// Each request still resolves the name itself.
	if rid, err := b.resolve("qwen", got[0].peers); err != nil || string(rid) != id {
		t.Fatalf("resolve on the shared answer: %v %v", rid, err)
	}
	// What requests took of a member's slots is counted on the answer.
	p := got[0].peers[0].peer.String()
	got[0].take(p)
	got[0].take(p)
	if got[0].taken(p) != 2 {
		t.Fatalf("taken = %d", got[0].taken(p))
	}
	// Another model, or the same one later, is a new question.
	if l := b.lookFor(ctxT(t), nil, "other", ""); l == got[0] {
		t.Fatal("a lookup for another model was answered from this one")
	}
	time.Sleep(lookupAge + 50*time.Millisecond)
	if l := b.lookFor(ctxT(t), nil, "qwen", ""); l == got[0] {
		t.Fatal("an answer older than lookupAge was used again")
	}
	// And requests go through as before.
	if _, _, err := chat(t, b, "qwen", []byte(`{"model":"qwen","max_tokens":1,"messages":[]}`)); err != nil {
		t.Fatal(err)
	}
}

// The places a download gives to members behind a relay go first to those
// that proved to hold the model and last to those that failed.
func TestStandingOfASource(t *testing.T) {
	fresh, proved, wrong, failed := &pullSource{n: new(atomic.Int64)}, &pullSource{}, &pullSource{}, &pullSource{}
	proved.sent.Store(5)
	proved.good.Store(4) // one piece is being checked
	wrong.sent.Store(3)
	failed.good.Store(9)
	failed.sent.Store(9)
	failed.failed.Store(time.Now().UnixNano())
	for _, c := range []struct {
		s    *pullSource
		want int
	}{{fresh, 1}, {proved, 0}, {wrong, 2}, {failed, 2}} {
		if got := c.s.standing(); got != c.want {
			t.Errorf("standing %d, want %d", got, c.want)
		}
	}
	failed.failed.Store(time.Now().Add(-2 * time.Minute).UnixNano())
	if failed.standing() != 0 {
		t.Error("a failure two minutes ago still counts")
	}
}
