package weights

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// A feed that uses only some of its sources at a time (a download does
// that with members behind a relay) is told when one of them holds no
// piece that is missing (Options.Idle), and a source it takes out of use
// (Options.Dropped) is not asked any more: the feed is asked again soon,
// not a whole Refresh later, and the source that takes the place brings
// the download on. Before, the worker of a source that held nothing new
// stayed, the feed heard nothing, and a download whose two places went to
// such sources waited for them and never asked the member with the model.
func TestSourceWithNothingNewGivesItsPlaceUp(t *testing.T) {
	seed, m, id := seeded(t)
	holder := &storeSource{name: "holder", st: seed, m: m, id: id}
	// Two members that have just begun the same download: they have the
	// piece table and no piece.
	empty := func(name string) *storeSource {
		st := &Store{Root: t.TempDir()}
		table, err := seed.PieceTable(m, id, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.saveTable(id, 0, table); err != nil {
			t.Fatal(err)
		}
		return &storeSource{name: name, st: st, m: m, id: id}
	}
	order := []*storeSource{empty("empty-1"), empty("empty-2"), holder}
	var mu sync.Mutex
	out := map[string]bool{}
	var idle atomic.Int64
	opt := Options{Refresh: 2 * time.Second, StallWait: 30 * time.Second, Backoff: 10 * time.Millisecond, BusyWait: 10 * time.Millisecond, Rest: time.Second}
	opt.Idle = func(src Source) {
		idle.Add(1)
		mu.Lock()
		out[src.Name()] = true
		mu.Unlock()
	}
	opt.Dropped = func(src Source) bool {
		mu.Lock()
		defer mu.Unlock()
		return out[src.Name()]
	}
	// One place: the first source that did not give its place up.
	feed := func(context.Context) []Source {
		mu.Lock()
		defer mu.Unlock()
		for _, s := range order {
			if !out[s.name] {
				return []Source{s}
			}
		}
		return nil
	}
	dst := &Store{Root: t.TempDir()}
	began := time.Now()
	if err := dst.DownloadFrom(context.Background(), m, id, feed, opt, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	// Two places given up, each followed by a question to the feed after
	// a quarter of Refresh at most: 1 s. Waiting a whole Refresh each
	// time is 4 s.
	if took := time.Since(began); took > opt.Refresh+opt.Refresh/2 {
		t.Fatalf("the download took %v: the feed was not asked again when a source gave its place up", took.Round(10*time.Millisecond))
	}
	if idle.Load() != 2 {
		t.Errorf("Idle was called %d times, want once for each source without a piece", idle.Load())
	}
	if n := holder.served.Load(); n != int64(manifest.NumPieces(testSize)) {
		t.Errorf("the holder sent %d pieces, want all %d", n, manifest.NumPieces(testSize))
	}
}

// A source that the feed takes out of use while it sends a piece sends
// that piece to the end and is asked for no other: the places a feed
// gives are how many sources are asked at a time.
func TestDroppedSourceIsAskedForNoFurtherPiece(t *testing.T) {
	seed, m, id := seeded(t)
	first := &storeSource{name: "first", st: seed, m: m, id: id}
	second := &storeSource{name: "second", st: seed, m: m, id: id}
	var dropped atomic.Bool
	opt := Options{Refresh: 20 * time.Millisecond, StallWait: 30 * time.Second, Backoff: 10 * time.Millisecond, BusyWait: 10 * time.Millisecond, Rest: time.Second}
	opt.Verified = func(src Source) {
		if src.Name() == "first" {
			dropped.Store(true)
		}
	}
	opt.Dropped = func(src Source) bool { return src.Name() == "first" && dropped.Load() }
	feed := func(context.Context) []Source {
		if dropped.Load() {
			return []Source{second}
		}
		return []Source{first}
	}
	dst := &Store{Root: t.TempDir()}
	if err := dst.DownloadFrom(context.Background(), m, id, feed, opt, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	if n := first.served.Load(); n != 1 {
		t.Errorf("the source that was dropped after its first piece sent %d pieces, want 1", n)
	}
	if n, want := second.served.Load(), int64(manifest.NumPieces(testSize)-1); n != want {
		t.Errorf("the source that took the place sent %d pieces, want %d", n, want)
	}
}

// placesCounted counts how often a source is asked what it has.
type placesCounted struct {
	*storeSource
	haves atomic.Int64
}

func (s *placesCounted) Have(ctx context.Context, id manifest.ID, file int) ([]byte, bool, error) {
	s.haves.Add(1)
	return s.storeSource.Have(ctx, id, file)
}

// A source that the feed has taken out of use is not asked anything, also
// when the feed hands it in all the same: before, its worker first asked
// it what it has and only then looked whether it was dropped, and each
// such worker made the feed be asked again a quarter of a Refresh later.
// A feed that kept naming a member behind a relay that waits for its next
// place (found by the check of 604e501) had it asked four times in every
// Refresh.
func TestDroppedSourceIsNotAskedWhatItHas(t *testing.T) {
	seed, m, id := seeded(t)
	st := &Store{Root: t.TempDir()}
	table, err := seed.PieceTable(m, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.saveTable(id, 0, table); err != nil {
		t.Fatal(err)
	}
	// It has the piece table and no piece, and nobody else is there.
	empty := &placesCounted{storeSource: &storeSource{name: "empty", st: st, m: m, id: id}}
	var out atomic.Bool
	var feeds atomic.Int64
	opt := Options{Refresh: 400 * time.Millisecond, StallWait: 2 * time.Second, Backoff: 10 * time.Millisecond, BusyWait: 10 * time.Millisecond, Rest: time.Second}
	opt.Idle = func(Source) { out.Store(true) }
	opt.Dropped = func(Source) bool { return out.Load() }
	feed := func(context.Context) []Source {
		feeds.Add(1)
		return []Source{empty}
	}
	dst := &Store{Root: t.TempDir()}
	if err := dst.DownloadFrom(context.Background(), m, id, feed, opt, nil); err == nil {
		t.Fatal("a download from a source without a piece ended well")
	}
	if !out.Load() {
		t.Fatal("the source did not say that it holds nothing new")
	}
	if n := empty.haves.Load(); n > 2 {
		t.Errorf("the source was asked what it has %d times in %d looks at the sources, want once: after that it was out of use", n, feeds.Load())
	}
}
