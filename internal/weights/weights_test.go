package weights

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// localSource serves pieces from another Store, optionally misbehaving.
type localSource struct {
	name    string
	st      *Store
	m       *manifest.Manifest
	id      manifest.ID
	corrupt bool  // flip a byte in every piece
	failAt  int64 // fail every request after this many (0 = never)
	served  atomic.Int64
	mu      sync.Mutex
	asked   []int
}

func (s *localSource) Name() string { return s.name }

func (s *localSource) PieceTable(_ context.Context, id manifest.ID, file int) ([]byte, error) {
	t, err := s.st.PieceTable(s.m, s.id, file)
	if err == nil && s.corrupt {
		t = append([]byte(nil), t...)
		t[0] ^= 1
	}
	return t, err
}

func (s *localSource) Have(_ context.Context, id manifest.ID, file int) ([]byte, bool, error) {
	return s.st.Have(s.m, s.id, file)
}

func (s *localSource) Piece(_ context.Context, id manifest.ID, file, piece, wantLen int) ([]byte, error) {
	n := s.served.Add(1)
	s.mu.Lock()
	s.asked = append(s.asked, piece)
	s.mu.Unlock()
	if s.failAt > 0 && n > s.failAt {
		return nil, errors.New("connection lost")
	}
	data, err := s.st.ReadPiece(s.m, s.id, file, piece)
	if err == nil && s.corrupt {
		data[len(data)/2] ^= 0xff
	}
	return data, err
}

const testSize = 5*manifest.PieceSize + 4321 // six pieces, the last one short

func seeded(t *testing.T) (*Store, *manifest.Manifest, manifest.ID) {
	t.Helper()
	src := filepath.Join(t.TempDir(), "m.gguf")
	if err := testutil.WriteGGUF(src, testSize, 1); err != nil {
		t.Fatal(err)
	}
	st := &Store{Root: t.TempDir()}
	m, _, id, err := st.ImportGGUF(src, ImportMeta{})
	if err != nil {
		t.Fatal(err)
	}
	return st, m, id
}

func TestDownloadFromSeveralPeersWithOneCorruptPeer(t *testing.T) {
	seed, m, id := seeded(t)
	good := &localSource{name: "good", st: seed, m: m, id: id}
	evil := &localSource{name: "evil", st: seed, m: m, id: id, corrupt: true}
	dst := &Store{Root: t.TempDir()}
	var last Progress
	// The corrupt peer is listed first, so its piece table is tried first and rejected.
	if err := dst.Download(context.Background(), m, id, []Source{evil, good}, func(p Progress) { last = p }); err != nil {
		t.Fatal(err)
	}
	if err := dst.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	if last.DoneBytes != testSize {
		t.Fatalf("progress: %+v", last)
	}
	if last.BadPieces == 0 || evil.served.Load() > maxSourceFailures {
		t.Fatalf("corrupt peer: %d bad pieces counted, %d requests sent to it (it must be dropped after %d)",
			last.BadPieces, evil.served.Load(), maxSourceFailures)
	}
	t.Logf("rejected %d corrupted pieces; the bad peer was dropped after %d requests", last.BadPieces, evil.served.Load())
	if _, err := os.Stat(dst.FilePath(id, m.Files[0].Path) + ".part"); err == nil {
		t.Fatal(".part file left behind")
	}
}

func TestDownloadFailsCleanlyWhenEveryPeerIsCorrupt(t *testing.T) {
	seed, m, id := seeded(t)
	// Correct piece table (so the download starts) but corrupted pieces.
	evil := &corruptPieces{localSource{name: "evil", st: seed, m: m, id: id}}
	dst := &Store{Root: t.TempDir()}
	err := dst.Download(context.Background(), m, id, []Source{evil}, nil)
	if err == nil || !strings.Contains(err.Error(), "every source failed") {
		t.Fatalf("want a clear failure, got %v", err)
	}
	if _, err := os.Stat(dst.FilePath(id, m.Files[0].Path)); err == nil {
		t.Fatal("a file with unverified content got its final name")
	}
}

type corruptPieces struct{ localSource }

func (c *corruptPieces) PieceTable(ctx context.Context, id manifest.ID, file int) ([]byte, error) {
	return c.st.PieceTable(c.m, c.id, file)
}

func (c *corruptPieces) Piece(ctx context.Context, id manifest.ID, file, piece, wantLen int) ([]byte, error) {
	c.served.Add(1)
	data, err := c.st.ReadPiece(c.m, c.id, file, piece)
	if err == nil {
		data[0] ^= 1
	}
	return data, err
}

func TestResumeAfterInterruption(t *testing.T) {
	seed, m, id := seeded(t)
	dst := &Store{Root: t.TempDir()}
	// First attempt: the only peer dies after 3 pieces.
	flaky := &localSource{name: "flaky", st: seed, m: m, id: id, failAt: 3}
	if err := dst.Download(context.Background(), m, id, []Source{flaky}, nil); err == nil {
		t.Fatal("expected the first attempt to fail")
	}
	part := dst.FilePath(id, m.Files[0].Path) + ".part"
	if _, err := os.Stat(part); err != nil {
		t.Fatal("no .part file kept for resume")
	}
	// Second attempt (as after a restart): only the missing pieces are fetched.
	good := &localSource{name: "good", st: seed, m: m, id: id}
	if err := dst.Download(context.Background(), m, id, []Source{good}, nil); err != nil {
		t.Fatal(err)
	}
	if got := good.served.Load(); got != 3 {
		t.Fatalf("resume fetched %d pieces, want 3 (pieces asked: %v)", got, good.asked)
	}
	if err := dst.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
}

func TestResumeDetectsDamagedPartFile(t *testing.T) {
	seed, m, id := seeded(t)
	dst := &Store{Root: t.TempDir()}
	flaky := &localSource{name: "flaky", st: seed, m: m, id: id, failAt: 4}
	_ = dst.Download(context.Background(), m, id, []Source{flaky}, nil)
	// Damage one byte of a piece that was already written.
	part := dst.FilePath(id, m.Files[0].Path) + ".part"
	fh, err := os.OpenFile(part, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	flaky.mu.Lock()
	victim := flaky.asked[0]
	flaky.mu.Unlock()
	if _, err := fh.WriteAt([]byte{0xAA, 0xBB, 0xCC}, int64(victim)*manifest.PieceSize+100); err != nil {
		t.Fatal(err)
	}
	fh.Close()
	good := &localSource{name: "good", st: seed, m: m, id: id}
	if err := dst.Download(context.Background(), m, id, []Source{good}, nil); err != nil {
		t.Fatal(err)
	}
	refetched := false
	for _, p := range good.asked {
		refetched = refetched || p == victim
	}
	if !refetched {
		t.Fatal("the damaged piece was not fetched again")
	}
}

func TestImportRejectsNonGGUF(t *testing.T) {
	st := &Store{Root: t.TempDir()}
	for _, name := range []string{"model.bin", "model.pt", "model.ckpt"} {
		p := filepath.Join(t.TempDir(), name)
		_ = os.WriteFile(p, []byte("GGUF pretending"), 0o644)
		if _, _, _, err := st.ImportGGUF(p, ImportMeta{}); err == nil {
			t.Errorf("imported %s", name)
		}
	}
	p := filepath.Join(t.TempDir(), "fake.gguf")
	_ = os.WriteFile(p, []byte("not a gguf file at all"), 0o644)
	if _, _, _, err := st.ImportGGUF(p, ImportMeta{}); err == nil {
		t.Error("imported a file with a bad magic number")
	}
}

// storeSource hands out what a store holds, as a member's node does: all
// of a complete model, or the verified pieces of one that is arriving.
type storeSource struct {
	name   string
	st     *Store
	m      *manifest.Manifest
	id     manifest.ID
	busy   atomic.Int64 // answer "busy" this many times first
	served atomic.Int64
}

func (s *storeSource) Name() string { return s.name }
func (s *storeSource) PieceTable(_ context.Context, _ manifest.ID, file int) ([]byte, error) {
	return s.st.PieceTable(s.m, s.id, file)
}
func (s *storeSource) Have(_ context.Context, _ manifest.ID, file int) ([]byte, bool, error) {
	return s.st.Have(s.m, s.id, file)
}
func (s *storeSource) Piece(_ context.Context, _ manifest.ID, file, piece, _ int) ([]byte, error) {
	if s.busy.Add(-1) >= 0 {
		return nil, ErrBusy
	}
	s.served.Add(1)
	return s.st.ReadPiece(s.m, s.id, file, piece)
}

// gated lets a test hold a source back after a number of pieces.
type gated struct {
	*storeSource
	after int64
	gate  chan struct{}
}

func (g *gated) Piece(ctx context.Context, id manifest.ID, file, piece, l int) ([]byte, error) {
	if g.served.Load() >= g.after {
		select {
		case <-g.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.storeSource.Piece(ctx, id, file, piece, l)
}

var quick = Options{Refresh: 20 * time.Millisecond, StallWait: 5 * time.Second, Backoff: 5 * time.Millisecond, BusyWait: 5 * time.Millisecond, Rest: 50 * time.Millisecond}

// A node that is still downloading is a source for the pieces it has. Here
// the second downloader never talks to the first holder at all.
func TestPiecesComeFromANodeThatIsStillDownloading(t *testing.T) {
	seed, m, id := seeded(t)
	first := &Store{Root: t.TempDir()}
	second := &Store{Root: t.TempDir()}
	gate := make(chan struct{})
	holder := &gated{storeSource: &storeSource{name: "holder", st: seed, m: m, id: id}, after: 3, gate: gate}
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Download(context.Background(), m, id, []Source{holder}, nil) }()
	// Wait until the first downloader holds three pieces and is stuck.
	deadline := time.Now().Add(5 * time.Second)
	for {
		bm, _, _ := first.Have(m, id, 0)
		n := 0
		for i := 0; i < 6; i++ {
			if bit(bm, i) {
				n++
			}
		}
		if n == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the first downloader holds %d pieces, want 3", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := first.ReadPiece(m, id, 0, 0); err == nil {
		// Piece 0 may or may not be among the three; what must never work
		// is reading a piece that is not there. Find one.
		bm, _, _ := first.Have(m, id, 0)
		for i := 0; i < 6; i++ {
			if !bit(bm, i) {
				if _, err := first.ReadPiece(m, id, 0, i); err == nil {
					t.Fatalf("piece %d was handed out before it arrived", i)
				}
				break
			}
		}
	}
	via := &storeSource{name: "first", st: first, m: m, id: id}
	var mu sync.Mutex
	var prog Progress
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- second.DownloadFrom(context.Background(), m, id, func(context.Context) []Source { return []Source{via} }, quick,
			func(p Progress) { mu.Lock(); prog = p; mu.Unlock() })
	}()
	// The second gets the three pieces the first has, then waits.
	deadline = time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		got := prog.DoneBytes
		mu.Unlock()
		if got == 3*manifest.PieceSize || got == 2*manifest.PieceSize+4321 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the second downloader has %d bytes, want the three pieces the first one holds", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(gate) // the first one goes on, and the second follows it
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	// The first download is over: its pieces are now those of a complete
	// model. The second keeps asking the same source.
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}
	if err := second.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	if got := via.served.Load(); got != 6 {
		t.Fatalf("the second downloader took %d pieces from the first, want all 6", got)
	}
}

// "Busy" is not a failure: the downloader waits and asks again, however
// often it hears it.
func TestBusySourceIsAskedAgain(t *testing.T) {
	seed, m, id := seeded(t)
	src := &storeSource{name: "busy", st: seed, m: m, id: id}
	src.busy.Store(40) // far more than the failures a source is allowed
	dst := &Store{Root: t.TempDir()}
	if err := dst.DownloadFrom(context.Background(), m, id, func(context.Context) []Source { return []Source{src} }, quick, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
}

// A download that has nobody to ask waits for a source to turn up, and
// gives up after the time it is told to wait.
func TestSourcesThatComeLater(t *testing.T) {
	seed, m, id := seeded(t)
	src := &storeSource{name: "late", st: seed, m: m, id: id}
	var calls atomic.Int64
	feed := func(context.Context) []Source {
		if calls.Add(1) < 10 {
			return nil
		}
		return []Source{src}
	}
	dst := &Store{Root: t.TempDir()}
	if err := dst.DownloadFrom(context.Background(), m, id, feed, quick, nil); err != nil {
		t.Fatal(err)
	}
	nobody := Options{Refresh: 10 * time.Millisecond, StallWait: 100 * time.Millisecond}
	err := (&Store{Root: t.TempDir()}).DownloadFrom(context.Background(), m, id, func(context.Context) []Source { return nil }, nobody, nil)
	if err == nil {
		t.Fatal("a download with no source ever must give up")
	}
}

// A resumed download believes its saved list of verified pieces and does
// not ask for them again; if the list is wrong, the final check finds the
// damaged piece and it is fetched again in the same run.
func TestSavedPieceListIsUsedAndRepaired(t *testing.T) {
	seed, m, id := seeded(t)
	dst := &Store{Root: t.TempDir()}
	flaky := &localSource{name: "flaky", st: seed, m: m, id: id, failAt: 4}
	_ = dst.Download(context.Background(), m, id, []Source{flaky}, nil)
	part := dst.FilePath(id, m.Files[0].Path) + ".part"
	if _, err := os.Stat(part + ".have"); err != nil {
		t.Fatal("no saved piece list next to the part file")
	}
	flaky.mu.Lock()
	victim := flaky.asked[0]
	flaky.mu.Unlock()
	fh, err := os.OpenFile(part, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteAt([]byte{1, 2, 3}, int64(victim)*manifest.PieceSize+7); err != nil {
		t.Fatal(err)
	}
	fh.Close()
	good := &localSource{name: "good", st: seed, m: m, id: id}
	if err := dst.Download(context.Background(), m, id, []Source{good}, nil); err != nil {
		t.Fatal(err)
	}
	if err := dst.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(part + ".have"); err == nil {
		t.Fatal("the saved piece list was left behind")
	}
	times := 0
	for _, p := range good.asked {
		if p == victim {
			times++
		}
	}
	if times != 1 {
		t.Fatalf("the damaged piece was asked for %d times, want once (after the final check)", times)
	}
}
