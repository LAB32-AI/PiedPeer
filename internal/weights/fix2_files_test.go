package weights

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// A source that was busy, or whose request broke, is asked for the same
// piece again, also by the worker that follows after the source rested: the
// source may hold the start of that piece (p2p.PeerSource), and a member
// whose upload was cut for being slow is told "busy" first (finding
// R2-FILES-2). Before, the piece after "busy" and after a rest was any
// piece, and the start was thrown away.
func TestFailedPieceIsAskedAgainFromTheSameSource(t *testing.T) {
	const pieces = 12
	files := [][]byte{reviewFilesBytes(pieces*manifest.PieceSize, 5)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var asked []int
	src := &reviewFilesSource{name: "slow", files: files, piece: func(_, piece int, good []byte) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, piece)
		switch n := len(asked); {
		case n == 1:
			return nil, &Busy{After: time.Millisecond}
		case n <= 1+maxSourceFailures: // three failures in a row: the source rests
			return nil, errors.New("stream reset")
		}
		return good, nil
	}}
	st := &Store{Root: t.TempDir()}
	opt := Options{Refresh: 10 * time.Millisecond, StallWait: 10 * time.Second, Backoff: time.Millisecond, BusyWait: time.Millisecond, Rest: 10 * time.Millisecond}
	if err := st.DownloadFrom(context.Background(), m, id, func(context.Context) []Source { return []Source{src} }, opt, nil); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 1+maxSourceFailures; i++ {
		if asked[i] != asked[0] {
			t.Fatalf("pieces asked for: %v; the first %d requests must be for the same piece", asked, 2+maxSourceFailures)
		}
	}
}

// fix2FilesDownload runs a download of `pieces` pieces from sources made
// by the test; each gets the number of the request and the good piece.
func fix2FilesDownload(t *testing.T, pieces int, opt Options, answer map[string]func(n int, good []byte) ([]byte, error)) (asked map[string]int, err error) {
	t.Helper()
	files := [][]byte{reviewFilesBytes(pieces*manifest.PieceSize, 9)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	asked = map[string]int{}
	var sources []Source
	for name, f := range answer {
		sources = append(sources, &reviewFilesSource{name: name, files: files, piece: func(_, _ int, good []byte) ([]byte, error) {
			mu.Lock()
			asked[name]++
			n := asked[name]
			mu.Unlock()
			return f(n, good)
		}})
	}
	st := &Store{Root: t.TempDir()}
	err = st.DownloadFrom(context.Background(), m, id, func(context.Context) []Source { return sources }, opt, nil)
	mu.Lock()
	defer mu.Unlock()
	return asked, err
}

var fix2FilesOpt = Options{Refresh: 5 * time.Millisecond, StallWait: 20 * time.Second, Backoff: time.Millisecond, BusyWait: time.Millisecond, Rest: 5 * time.Millisecond}

var errFix2FilesCut = errors.New("stream reset")

// Finding R2-FILES-6, the honest side. A source that fails nine requests
// for every piece it sends is the only one that sends pieces: it is never
// lost, not alone and not next to a member that is known, says it has the
// model and fails every request (a member can be that and nothing else).
func TestFlakySourceIsKeptWhileNoOtherWorks(t *testing.T) {
	flaky := func(n int, good []byte) ([]byte, error) {
		if n%10 != 0 {
			return nil, errFix2FilesCut
		}
		return good, nil
	}
	asked, err := fix2FilesDownload(t, 6, fix2FilesOpt, map[string]func(int, []byte) ([]byte, error){"flaky": flaky})
	if err != nil {
		t.Fatalf("alone (asked %d times): %v", asked["flaky"], err)
	}
	asked, err = fix2FilesDownload(t, 6, fix2FilesOpt, map[string]func(int, []byte) ([]byte, error){"flaky": flaky,
		"useless": func(int, []byte) ([]byte, error) { return nil, errFix2FilesCut }})
	if err != nil {
		t.Fatalf("next to a member that only fails (asked: %v): %v", asked, err)
	}
	// Next to a member that holds each request for a while before it fails,
	// and so has not failed yet at first: the flaky one may be set aside while that member is new
	// (an eighth of StallWait, here 1 s), not longer.
	opt := fix2FilesOpt
	opt.StallWait = 8 * time.Second
	// A pause after a failed request that is longer than the 100 ms after
	// which a source without work looks again, as in a real download (1 s):
	// with 1 ms the member that fails takes its piece back every time.
	opt.Backoff = 150 * time.Millisecond
	began := time.Now()
	asked, err = fix2FilesDownload(t, 3, opt, map[string]func(int, []byte) ([]byte, error){"flaky": flaky,
		"silent": func(int, []byte) ([]byte, error) { time.Sleep(400 * time.Millisecond); return nil, errFix2FilesCut }})
	if err != nil {
		t.Fatalf("next to a member that answers nothing (asked: %v, after %s): %v", asked, time.Since(began), err)
	}
}

// A source that cuts 8 pieces and then sends one, again and again, next to
// an honest source: one good piece does not clear what it did before. It
// is set aside at the first rest after its failed requests exceed its good
// pieces by 9, here after 12 requests, and the honest source finishes the
// download.
func TestSourceThatSendsOnePieceInNineIsSetAside(t *testing.T) {
	asked, err := fix2FilesDownload(t, 16, fix2FilesOpt, map[string]func(int, []byte) ([]byte, error){
		"cutter": func(n int, good []byte) ([]byte, error) {
			if n%9 != 0 {
				return nil, errFix2FilesCut
			}
			return good, nil
		},
		"honest": func(_ int, good []byte) ([]byte, error) { time.Sleep(200 * time.Millisecond); return good, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if asked["cutter"] > 12 {
		t.Fatalf("a source that cut 8 of every 9 pieces was asked %d times, want at most 12 (the honest source: %d)", asked["cutter"], asked["honest"])
	}
}

// A source that fails every second request is never set aside, also next
// to an honest one; a source that was only busy has no score; an error of
// this node's disk is not the source's.
func TestScoreOfASource(t *testing.T) {
	asked, err := fix2FilesDownload(t, 30, fix2FilesOpt, map[string]func(int, []byte) ([]byte, error){
		"half": func(n int, good []byte) ([]byte, error) {
			if n%2 == 1 {
				return nil, errFix2FilesCut
			}
			return good, nil
		},
		"honest": func(_ int, good []byte) ([]byte, error) { time.Sleep(100 * time.Millisecond); return good, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if asked["half"] < 40 {
		t.Fatalf("a source that fails every second request was asked %d times only; the honest one %d times", asked["half"], asked["honest"])
	}
	src := &reviewFilesSource{name: "s"}
	d := &download{opt: fix2FilesOpt, banned: map[string]bool{}, resting: map[string]time.Time{}, rests: map[string]int{},
		score: map[string]int{}, lastGood: map[string]time.Time{"good": time.Now()}, firstSeen: map[string]time.Time{"s": time.Now(), "good": time.Now()},
		aside: map[string]bool{}, idle: map[string]bool{}}
	for i := 0; i < 20; i++ {
		d.rest(src, false) // busy, or a local write error
	}
	if d.aside["s"] || d.score["s"] != 0 {
		t.Fatal("rests that are not the source's fault were counted against it")
	}
	for i := 0; i < maxSourceScore; i++ {
		d.scored(src, false)
	}
	d.scored(src, true)
	if d.rest(src, true); d.aside["s"] {
		t.Fatalf("set aside with a score of %d", d.score["s"])
	}
	if left := time.Until(d.resting["s"]); left > fix2FilesOpt.Rest || left < fix2FilesOpt.Rest/2 {
		t.Fatalf("the first counted rest is %s, want %s", left, fix2FilesOpt.Rest)
	}
	d.scored(src, false)
	if d.rest(src, true); !d.aside["s"] {
		t.Fatal("not set aside with the score reached and a productive source")
	}
	// The productive source is the one that matters: when it rests, holds
	// nothing that is missing, or has sent nothing for long, the other is
	// asked again.
	now := time.Now()
	for name, change := range map[string]func(){
		"resting": func() { d.resting["good"] = now.Add(time.Minute) },
		"idle":    func() { d.idle["good"] = true },
		"quiet":   func() { d.lastGood["good"] = now.Add(-time.Hour); d.score["good"] = 1 },
		"banned":  func() { d.banned["good"] = true },
	} {
		if !d.productive("s", now) {
			t.Fatalf("%s: the good source does not count before the change", name)
		}
		change()
		if d.productive("s", now) {
			t.Fatalf("a source that is %s counts as productive", name)
		}
		delete(d.resting, "good")
		delete(d.idle, "good")
		delete(d.banned, "good")
		d.lastGood["good"], d.score["good"] = now, 0
	}
}
