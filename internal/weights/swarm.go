package weights

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// Source is one remote peer that claims to have a model, or a part of it.
// Everything it returns is untrusted and verified here.
type Source interface {
	Name() string
	PieceTable(ctx context.Context, id manifest.ID, file int) ([]byte, error)
	// Have says which pieces of a file the peer holds: all of them, or the
	// ones whose bit is set (bit i%8 of byte i/8).
	Have(ctx context.Context, id manifest.ID, file int) (bitmap []byte, complete bool, err error)
	Piece(ctx context.Context, id manifest.ID, file, piece, wantLen int) ([]byte, error)
}

// ErrBusy is what a Source returns when the peer has no free upload slot.
// It is not a failure: the downloader waits and asks again.
var ErrBusy = errors.New("peer is busy")

// Busy is ErrBusy with the wait the peer suggests. The peer knows how many
// members wait for its upload slots; a downloader that came back after a
// fixed pause, as before, asked a holder with a long queue far too often.
type Busy struct{ After time.Duration }

func (b *Busy) Error() string        { return ErrBusy.Error() }
func (b *Busy) Is(target error) bool { return target == ErrBusy }

// maxBusyWait bounds the wait a peer may suggest.
const maxBusyWait = 30 * time.Second

// Progress is reported during a download.
type Progress struct {
	DoneBytes, TotalBytes int64
	BadPieces             int64 // pieces rejected because the hash did not match
	Sources               int   // peers pieces are being asked from right now
}

// maxSourceFailures is how many pieces with a wrong hash, or how many
// errors in a row, a source may produce before it is no longer asked.
const maxSourceFailures = 3

// maxSourceScore: a source whose failed requests exceed its verified
// pieces by this many is set aside when it next rests, while another
// source is productive (download.productive). A member that sends all of
// every piece but its last byte and cuts the stream sends no wrong piece
// and was asked again after every rest, for as long as the download ran
// (finding R2-FILES-6). The score is kept for the whole download: a failed
// request adds one, a verified piece takes one away and no more, so a
// member that cuts 8 pieces and then sends one is set aside as well, after
// 12 requests. A source that fails up to every second request is never set
// aside. Set aside is not banned (that is for wrong hashes): the source is
// asked again as soon as no other source is productive, so the only source
// that works is never lost, however badly it works.
const maxSourceScore = 9

// Feed returns the sources that can be used right now. It is called again
// and again during a download, so members who come online, or who start
// to hold pieces, join in. Sources are told apart by Name.
type Feed func(ctx context.Context) []Source

// Options tune a download. The zero value suits a fixed list of sources.
type Options struct {
	// Refresh is how often the feed is asked for sources. 0 = the feed is
	// asked once: the list is fixed.
	Refresh time.Duration
	// StallWait is how long a download waits without any usable source
	// before it gives up. 0 = give up at once.
	StallWait time.Duration
	// Backoff is the pause after a failed request; it doubles up to 30 s.
	Backoff time.Duration
	// BusyWait is the pause after a peer said it is busy.
	BusyWait time.Duration
	// Rest is how long a source that kept failing is left alone before
	// the feed may bring it back. Only used when Refresh is set.
	Rest time.Duration
	// Verified is called for every piece that arrived from a source and
	// matched its hash: proof that the source holds the model.
	Verified func(src Source)
	// Idle is called when a source turns out to hold none of the pieces
	// that are missing, each time its worker finds that.
	Idle func(src Source)
	// Dropped reports whether the feed has taken a source out of use (it
	// gave the source's place to another one). The source's worker ends
	// after the request it is in, and the feed is asked again soon.
	Dropped func(src Source) bool
}

// ErrManifestWrong: a file was fetched whose every piece is the one the
// manifest's piece table names, and whose hash is not the one the manifest
// names. The manifest contradicts itself; the model cannot be completed
// from anyone, and its folder was removed.
var ErrManifestWrong = errors.New("the manifest's piece table and file hash name different files")

// maxBusy is how often in a row a source may answer "busy" before it is
// rested like a source that fails. A peer cannot keep a download waiting
// for ever by being busy.
const maxBusy = 200

// Download fetches every missing piece of a model from a fixed list of
// sources in parallel. It can be re-run after a crash: pieces already on
// disk are kept.
func (s *Store) Download(ctx context.Context, m *manifest.Manifest, id manifest.ID, sources []Source, report func(Progress)) error {
	if len(sources) == 0 {
		return errors.New("weights: no peer has this model")
	}
	return s.DownloadFrom(ctx, m, id, func(context.Context) []Source { return sources }, Options{}, report)
}

// DownloadFrom is Download with sources that change while it runs. While
// it runs, the pieces that have arrived can be read with ReadPiece, so
// this node is a source for others before it has the whole model.
func (s *Store) DownloadFrom(ctx context.Context, m *manifest.Manifest, id manifest.ID, feed Feed, opt Options, report func(Progress)) error {
	if err := os.MkdirAll(s.Dir(id), 0o700); err != nil {
		return err
	}
	p := &partial{files: make([]*partFile, len(m.Files))}
	s.mu.Lock()
	if s.active == nil {
		s.active = map[manifest.ID]*partial{}
	}
	if s.active[id] != nil {
		s.mu.Unlock()
		return errors.New("weights: this model is already being downloaded")
	}
	s.active[id] = p
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.active, id)
		s.mu.Unlock()
	}()

	d := &download{s: s, m: m, id: id, feed: feed, opt: opt, p: p, total: m.TotalSize(), report: report,
		banned: map[string]bool{}, wrong: map[string]int{}, resting: map[string]time.Time{}, rests: map[string]int{},
		score: map[string]int{}, lastGood: map[string]time.Time{}, firstSeen: map[string]time.Time{}, aside: map[string]bool{}, idle: map[string]bool{}}
	// Every file is hashed as a whole against the manifest before the
	// download counts as done. A file fetched in this run had that check
	// in file(), on the bytes that then got the final name. A file that
	// was already there, from an earlier run, is checked here. Checking
	// the fetched ones here once more read and hashed every byte a second
	// time: 0.8 s for each GB (docs/PERF-REVIEW.md F5).
	var earlier []int
	for idx, f := range m.Files {
		final := s.FilePath(id, f.Path)
		if st, err := os.Stat(final); err == nil && st.Size() == f.Size {
			d.done.Add(f.Size)
			earlier = append(earlier, idx)
			continue
		} else if err == nil {
			// Said before anything is fetched: at the end the downloaded
			// file would not be moved over this one.
			return fmt.Errorf("weights: %q is there already with another size; remove the model and download it again", f.Path)
		}
		if err := d.file(ctx, idx); err != nil {
			return err
		}
	}
	d.tick()
	for _, idx := range earlier {
		if err := s.verifyFile(m, id, idx); err != nil {
			return err
		}
	}
	return nil
}

// Active reports whether a download of the model is running, that is,
// whether this node may hold verified pieces of an incomplete model.
func (s *Store) Active(id manifest.ID) bool { return s.partialOf(id) != nil }

// Have says which pieces of a local file can be read: all of them for a
// complete file, the verified ones for a file that is being downloaded.
func (s *Store) Have(m *manifest.Manifest, id manifest.ID, idx int) (bitmap []byte, complete bool, err error) {
	if idx < 0 || idx >= len(m.Files) {
		return nil, false, errors.New("weights: file index out of range")
	}
	if p := s.partialOf(id); p != nil {
		if bm, ok := p.bitmap(idx); ok {
			return bm, false, nil
		}
	}
	f := m.Files[idx]
	if st, err := os.Stat(s.FilePath(id, f.Path)); err == nil && st.Size() == f.Size {
		return nil, true, nil
	}
	return make([]byte, (manifest.NumPieces(f.Size)+7)/8), false, nil
}

func (s *Store) partialOf(id manifest.ID) *partial {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active[id]
}

// partial is a model that is being downloaded: per file, the open ".part"
// file and which of its pieces are verified.
type partial struct {
	mu    sync.Mutex
	files []*partFile // nil = not started, or already complete
}

type partFile struct {
	fh   *os.File
	have []byte
}

func (p *partial) bitmap(idx int) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if pf := p.files[idx]; pf != nil {
		return append([]byte(nil), pf.have...), true
	}
	return nil, false
}

// read fills buf with a verified piece of a file in progress, or with a
// part of it: at is where in the file the read starts. done is false if
// the file is not in progress (the caller reads the final file).
func (p *partial) read(idx, piece int, buf []byte, at int64) (done bool, err error) {
	p.mu.Lock()
	pf := p.files[idx]
	if pf == nil {
		p.mu.Unlock()
		return false, nil
	}
	ok := bit(pf.have, piece)
	fh := pf.fh
	p.mu.Unlock()
	if !ok {
		return true, errors.New("weights: this piece has not arrived yet")
	}
	_, err = fh.ReadAt(buf, at)
	return true, err
}

func bit(bm []byte, i int) bool { return i/8 < len(bm) && bm[i/8]&(1<<(i%8)) != 0 }
func setBit(bm []byte, i int)   { bm[i/8] |= 1 << (i % 8) }

// download is the state of one running Download.
type download struct {
	s      *Store
	m      *manifest.Manifest
	id     manifest.ID
	feed   Feed
	opt    Options
	p      *partial
	total  int64
	report func(Progress)

	done, bad atomic.Int64
	workers   atomic.Int64
	progress  atomic.Int64 // when the last verified piece arrived (UnixNano)

	mu      sync.Mutex
	banned  map[string]bool      // sent maxSourceFailures pieces with a wrong hash
	wrong   map[string]int       // pieces with a wrong hash, by source, for the whole download
	resting map[string]time.Time // kept failing; not before this time
	rests   map[string]int       // rests for failing since the source's last verified piece
	// For the whole download, by source: failed requests less verified
	// pieces (not below 0); when it last sent a verified piece; when the
	// feed first gave it; whether it is set aside for its score; whether
	// it holds none of the pieces that are missing.
	score     map[string]int
	lastGood  map[string]time.Time
	firstSeen map[string]time.Time
	aside     map[string]bool
	idle      map[string]bool
	lastErr   error
}

func (d *download) tick() {
	if d.report != nil {
		d.report(Progress{DoneBytes: d.done.Load(), TotalBytes: d.total, BadPieces: d.bad.Load(), Sources: int(d.workers.Load())})
	}
}

func (d *download) fail(src Source, err error) {
	d.mu.Lock()
	d.lastErr = fmt.Errorf("%s: %w", src.Name(), err)
	d.mu.Unlock()
}

// rest leaves a source alone for a while after it kept failing. Each rest
// without a verified piece between is twice as long, up to four times
// Options.Rest. counted is false where the source is not to blame: it was
// only busy, or this node could not write. A source whose score reached
// maxSourceScore is set aside instead, while another source is productive.
func (d *download) rest(src Source, counted bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := src.Name()
	now := time.Now()
	if counted {
		d.rests[name]++
		if d.score[name] >= maxSourceScore && d.productive(name, now) {
			d.aside[name] = true
			return
		}
	}
	d.resting[name] = now.Add(d.opt.Rest << min(max(d.rests[name]-1, 0), 2))
}

// productive says whether a source other than `not` is doing the
// download's work right now: it is not banned, set aside or resting, it
// holds pieces that are missing, and it sent a verified piece within an
// eighth of Options.StallWait (with the times of a real download: 3 min
// 45 s) - or the feed gave it first within that time and no request to it
// has failed yet. That a source is known, or says it has the model, is not
// enough: a member could be that and nothing else. Called with d.mu held.
func (d *download) productive(not string, now time.Time) bool {
	quiet := d.opt.StallWait / 8
	for name, seen := range d.firstSeen {
		if name == not || d.banned[name] || d.aside[name] || d.idle[name] || now.Before(d.resting[name]) {
			continue
		}
		if good, ok := d.lastGood[name]; ok && now.Sub(good) < quiet || d.score[name] == 0 && now.Sub(seen) < quiet {
			return true
		}
	}
	return false
}

// scored counts a failed request (+1) or a verified piece (-1) for a source.
func (d *download) scored(src Source, good bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := src.Name()
	if !good {
		d.score[name]++
		return
	}
	d.score[name] = max(d.score[name]-1, 0)
	d.lastGood[name] = time.Now()
	delete(d.rests, name)
}

// setIdle notes whether a source holds none of the missing pieces.
func (d *download) setIdle(src Source, idle bool) {
	d.mu.Lock()
	if d.idle[src.Name()] != idle {
		d.idle[src.Name()] = idle
	}
	d.mu.Unlock()
}

// usable returns the feed's sources that are neither banned nor resting.
func (d *download) usable(ctx context.Context) []Source {
	var out []Source
	now := time.Now()
	all := d.feed(ctx)
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, src := range all {
		if _, ok := d.firstSeen[src.Name()]; !ok {
			d.firstSeen[src.Name()] = now
		}
	}
	for _, src := range all {
		if d.banned[src.Name()] {
			continue
		}
		if d.aside[src.Name()] {
			if d.opt.Refresh == 0 || d.productive(src.Name(), now) {
				continue
			}
			// Nobody else brings the download on: it is asked again.
			delete(d.aside, src.Name())
		}
		if until, ok := d.resting[src.Name()]; ok {
			if d.opt.Refresh == 0 || now.Before(until) {
				continue
			}
			delete(d.resting, src.Name())
		}
		out = append(out, src)
	}
	return out
}

const (
	pieceMissing = iota
	pieceAsked
	pieceDone
)

// fileState is which pieces of one file are missing, asked for or here,
// and how many sources that hold only a part of the file have each piece.
type fileState struct {
	mu      sync.Mutex
	state   []uint8
	avail   []uint16
	missing int
}

// pick chooses the next piece to ask a source for: among the missing
// pieces the source holds, the one the fewest other sources hold, so rare
// pieces spread first; ties are broken at random, so that downloaders of
// the same model end up with different pieces to give each other.
// have == nil means the source holds every piece.
func (fs *fileState) pick(have []byte) (piece int, waiting bool) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	n := len(fs.state)
	best, bestAvail := -1, 0
	start := rand.IntN(n)
	for k := 0; k < n; k++ {
		i := (start + k) % n
		if fs.state[i] == pieceDone {
			continue
		}
		if have != nil && !bit(have, i) {
			continue
		}
		if fs.state[i] == pieceAsked {
			waiting = true
			continue
		}
		if a := int(fs.avail[i]); best < 0 || a < bestAvail {
			best, bestAvail = i, a
			if a == 0 {
				break
			}
		}
	}
	if best >= 0 {
		fs.state[best] = pieceAsked
	}
	return best, waiting
}

// take marks a piece as asked for if nobody has it or asks for it.
func (fs *fileState) take(i int) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.state[i] != pieceMissing {
		return false
	}
	fs.state[i] = pieceAsked
	return true
}

func (fs *fileState) put(i int, state uint8) (left int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.state[i] != pieceDone && state == pieceDone {
		fs.missing--
	}
	fs.state[i] = state
	return fs.missing
}

func (fs *fileState) left() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.missing
}

// count adds (or, with sign -1, takes away) a partial source's pieces.
func (fs *fileState) count(have []byte, sign int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for i := range fs.avail {
		if bit(have, i) {
			fs.avail[i] = uint16(int(fs.avail[i]) + sign)
		}
	}
}

func (d *download) file(ctx context.Context, idx int) error {
	f := d.m.Files[idx]
	n := manifest.NumPieces(f.Size)
	stallUntil := time.Now().Add(d.opt.StallWait)

	// 1. A verified piece table, from whichever source gives a correct one.
	// The table of an empty file is empty, so "received" is a flag of its
	// own and not "the table has a length".
	var table []byte
	for received := false; !received; {
		var lastErr error
		for _, src := range d.usable(ctx) {
			t, err := src.PieceTable(ctx, d.id, idx)
			if err == nil {
				err = manifest.VerifyPieceTable(f, t)
			}
			if err == nil {
				table, received = t, true
				break
			}
			lastErr = fmt.Errorf("%s: %w", src.Name(), err)
		}
		if received {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.opt.Refresh == 0 || time.Now().After(stallUntil) {
			if lastErr == nil {
				lastErr = errors.New("no peer has this model")
			}
			return fmt.Errorf("weights: no valid piece table for %q: %w", f.Path, lastErr)
		}
		if !sleep(ctx, d.opt.Refresh) {
			return ctx.Err()
		}
	}
	want := func(i int) []byte { return table[i*sha256.Size : (i+1)*sha256.Size] }
	// Others may ask us for the table as soon as we hold pieces.
	_ = d.s.saveTable(d.id, idx, table)

	final := d.s.FilePath(d.id, f.Path)
	part := final + ".part"
	mapPath := part + ".have"
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return err
	}
	fh, err := os.OpenFile(part, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer fh.Close()

	// 2. Resume. The list of verified pieces is saved next to the file; it
	// is believed only if the file has its full length, and the whole
	// file is hashed again at the end in any case. Without the list, every
	// piece on disk is hashed now.
	st, err := fh.Stat()
	if err != nil {
		return err
	}
	have := make([]byte, (n+7)/8)
	fs := &fileState{state: make([]uint8, n), avail: make([]uint16, n), missing: n}
	saved, rerr := os.ReadFile(mapPath)
	if rerr == nil && len(saved) == len(have) && st.Size() == f.Size {
		copy(have, saved)
	} else {
		buf := make([]byte, manifest.PieceSize)
		for i := 0; i < n; i++ {
			l := pieceLen(f.Size, i)
			off := int64(i) * manifest.PieceSize
			if off+int64(l) > st.Size() {
				break
			}
			if _, err := fh.ReadAt(buf[:l], off); err == nil {
				if h := sha256.Sum256(buf[:l]); string(h[:]) == string(want(i)) {
					setBit(have, i)
				}
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
	var need int64
	for i := 0; i < n; i++ {
		if bit(have, i) {
			fs.state[i] = pieceDone
			fs.missing--
			d.done.Add(int64(pieceLen(f.Size, i)))
		} else {
			need += int64(pieceLen(f.Size, i))
		}
	}
	// 3. Disk space, before allocating.
	if free := freeBytes(filepath.Dir(final)); free >= 0 && free < need+(64<<20) {
		return fmt.Errorf("weights: not enough disk space: need %d MB, have %d MB", need>>20, free>>20)
	}
	if err := fh.Truncate(f.Size); err != nil {
		return err
	}
	pf := &partFile{fh: fh, have: have}
	d.p.mu.Lock()
	d.p.files[idx] = pf
	d.p.mu.Unlock()
	defer func() {
		d.p.mu.Lock()
		d.p.files[idx] = nil
		d.p.mu.Unlock()
	}()
	var saveMu sync.Mutex
	saveMap := func() {
		saveMu.Lock()
		defer saveMu.Unlock()
		// Data first, then the list that says the data is good.
		if fh.Sync() != nil {
			return
		}
		bm, _ := d.p.bitmap(idx)
		_ = os.WriteFile(mapPath, bm, 0o600)
	}
	saveMap()
	d.tick()

	// 4. Fetch the missing pieces: one worker per source, sources come and go.
	fetch := func() error {
		allDone := make(chan struct{})
		var closeOnce sync.Once
		finish := func() { closeOnce.Do(func() { close(allDone) }) }
		if fs.missing == 0 {
			finish()
		}
		wctx, stop := context.WithCancel(ctx)
		defer stop()
		var wg sync.WaitGroup
		running := map[string]bool{}
		var runMu sync.Mutex
		retry := map[string]int{} // by source: the piece its last worker failed at (d.mu)
		// A worker whose source was dropped says so here: the loop below
		// then asks the feed for the source that takes its place.
		gone := make(chan struct{}, 1)
		var sinceSave atomic.Int64

		worker := func(src Source) {
			defer wg.Done()
			dropped := false
			defer func() {
				runMu.Lock()
				delete(running, src.Name())
				runMu.Unlock()
				d.workers.Add(-1)
				if dropped {
					select {
					case gone <- struct{}{}:
					default:
					}
				}
			}()
			var srcHave []byte // nil = everything
			partialSrc := false
			defer func() {
				if partialSrc {
					fs.count(srcHave, -1)
				}
			}()
			refresh := func() error {
				bm, complete, err := src.Have(wctx, d.id, idx)
				if err != nil {
					return err
				}
				if !complete && len(bm) != len(have) {
					return errors.New("peer sent a piece list of the wrong length")
				}
				if partialSrc {
					fs.count(srcHave, -1)
				}
				if complete {
					srcHave, partialSrc = nil, false
				} else {
					srcHave, partialSrc = bm, true
					fs.count(srcHave, +1)
				}
				return nil
			}
			failures, busy, writeFails := 0, 0, 0
			// trouble handles a failed request; false = stop using the source.
			trouble := func(err error) bool {
				if errors.Is(err, ErrBusy) {
					if busy++; busy < maxBusy {
						wait := d.opt.BusyWait
						var b *Busy
						if errors.As(err, &b) && b.After > wait {
							wait = min(b.After, maxBusyWait)
						}
						return sleep(wctx, jitter(wait))
					}
					d.fail(src, err)
					d.rest(src, false)
					return false
				}
				d.fail(src, err)
				d.scored(src, false)
				failures++
				if failures >= maxSourceFailures {
					d.rest(src, true)
					return false
				}
				return sleep(wctx, min(d.opt.Backoff<<(failures-1), 30*time.Second))
			}
			// A source the feed has out of use is not asked anything,
			// also when the feed names it all the same. The feed is not
			// asked again for it either: nothing has changed.
			if d.opt.Dropped != nil && d.opt.Dropped(src) {
				return
			}
			for {
				if err := refresh(); err == nil {
					break
				} else if !trouble(err) {
					return
				}
			}
			asked := time.Now()
			// The piece to ask this source for once more: also the one a
			// worker for this source failed at before it rested.
			again := -1
			d.mu.Lock()
			if i, ok := retry[src.Name()]; ok {
				again = i
				delete(retry, src.Name())
			}
			d.mu.Unlock()
			for {
				select {
				case <-wctx.Done():
					return
				case <-allDone:
					return
				default:
				}
				if d.opt.Dropped != nil && d.opt.Dropped(src) {
					if again >= 0 {
						d.mu.Lock()
						retry[src.Name()] = again
						d.mu.Unlock()
					}
					dropped = true
					return
				}
				// The piece whose request just failed first: the source
				// may hold its start and then sends only the rest.
				i, waiting := -1, false
				if again >= 0 && fs.take(again) {
					i = again
				} else {
					i, waiting = fs.pick(srcHave)
				}
				again = -1
				if i < 0 {
					// Nothing to ask this source for right now: others are
					// fetching what it has, or it holds no piece we lack.
					wait := 100 * time.Millisecond
					if !waiting {
						d.setIdle(src, true)
						if !partialSrc {
							return
						}
						if d.opt.Idle != nil {
							d.opt.Idle(src)
							if d.opt.Dropped != nil && d.opt.Dropped(src) {
								continue // ends above
							}
						}
						wait = max(d.opt.Refresh/2, 200*time.Millisecond)
					}
					if !sleep(wctx, wait) {
						return
					}
					if partialSrc && time.Since(asked) >= max(d.opt.Refresh/2, 200*time.Millisecond) {
						asked = time.Now()
						if err := refresh(); err != nil && !trouble(err) {
							return
						}
					}
					continue
				}
				d.setIdle(src, false)
				l := pieceLen(f.Size, i)
				data, err := src.Piece(wctx, d.id, idx, i, l)
				wrong, local := false, false
				if err == nil {
					if h := sha256.Sum256(data); len(data) != l || string(h[:]) != string(want(i)) {
						d.bad.Add(1)
						wrong = true
						err = errors.New("piece hash mismatch")
					}
				}
				if err == nil {
					// Only verified data reaches the disk.
					_, err = fh.WriteAt(data, int64(i)*manifest.PieceSize)
					local = err != nil
				}
				// The piece is on the disk or is thrown away: its memory
				// serves the next one. Nothing below reads it.
				PutPiece(data)
				data = nil
				if err != nil {
					fs.put(i, pieceMissing) // someone else, or we, will retry it
					if local {
						// This node could not write: nothing against the
						// source. After a few such errors its worker ends,
						// as before, so a disk that fails ends the download.
						d.fail(src, err)
						if writeFails++; writeFails >= maxSourceFailures {
							d.rest(src, false)
							return
						}
						if !sleep(wctx, d.opt.Backoff) {
							return
						}
						continue
					}
					if wrong {
						d.fail(src, err)
						d.scored(src, false)
						// Counted for the source, not for this worker: a
						// worker ends with every file and after a few
						// errors, and the next one would start at zero.
						d.mu.Lock()
						d.wrong[src.Name()]++
						out := d.wrong[src.Name()] >= maxSourceFailures
						if out {
							d.banned[src.Name()] = true
						}
						d.mu.Unlock()
						if out {
							return
						}
						continue
					}
					if !trouble(err) {
						d.mu.Lock()
						retry[src.Name()] = i
						d.mu.Unlock()
						return
					}
					// Also after "busy": a member whose upload was cut
					// for being slow is told to wait, and it holds the
					// start of this piece.
					again = i
					continue
				}
				failures, busy = 0, 0
				d.scored(src, true)
				d.progress.Store(time.Now().UnixNano())
				if d.opt.Verified != nil {
					d.opt.Verified(src)
				}
				d.p.mu.Lock()
				setBit(pf.have, i)
				d.p.mu.Unlock()
				d.done.Add(int64(l))
				left := fs.put(i, pieceDone)
				d.tick()
				if sinceSave.Add(1)%32 == 0 {
					saveMap()
				}
				if left == 0 {
					finish()
					return
				}
			}
		}

		// The loop that brings sources in. It ends when every piece is here,
		// or when no verified piece has arrived for too long: a source that
		// is connected but sends nothing useful does not keep it alive.
		d.progress.Store(time.Now().UnixNano())
		for first := true; ; first = false {
			asked := time.Now()
			select {
			case <-allDone:
			default:
				if first || d.opt.Refresh > 0 {
					for _, src := range d.usable(ctx) {
						runMu.Lock()
						if !running[src.Name()] {
							running[src.Name()] = true
							d.workers.Add(1)
							wg.Add(1)
							go worker(src)
						}
						runMu.Unlock()
					}
				}
			}
			runMu.Lock()
			busy := len(running)
			runMu.Unlock()
			stalled := time.Since(time.Unix(0, d.progress.Load())) > d.opt.StallWait
			over := false
			select {
			case <-allDone:
				over = true
			case <-ctx.Done():
				over = true
			default:
				over = busy == 0 && d.opt.Refresh == 0 || d.opt.Refresh > 0 && stalled
			}
			if over {
				break
			}
			wait := d.opt.Refresh
			switch {
			case wait == 0:
				wait = 50 * time.Millisecond
			case busy == 0:
				// No source at the moment. Asking the feed costs a question
				// to every connected member, so not in a tight loop: in a
				// large group hundreds of downloads may be waiting like this
				// for the first few holders. Found by the simulation of 500
				// nodes (2026-12-26).
				wait = max(wait/4, 50*time.Millisecond)
			}
			select {
			case <-allDone:
			case <-ctx.Done():
			case <-time.After(wait):
			case <-gone:
				// Not in a tight loop: sources that all hold nothing new
				// would give their places up as fast as they get them.
				select {
				case <-allDone:
				case <-ctx.Done():
				case <-time.After(max(d.opt.Refresh/4, 50*time.Millisecond) - time.Since(asked)):
				}
			}
		}
		stop()
		wg.Wait()
		saveMap()
		if err := ctx.Err(); err != nil {
			return err
		}
		if left := fs.left(); left > 0 {
			d.mu.Lock()
			lastErr := d.lastErr
			d.mu.Unlock()
			return fmt.Errorf("weights: download of %q stopped with %d pieces missing; every source failed (last error: %v)", f.Path, left, lastErr)
		}
		return nil
	}

	// 5. Whole-file check before the file gets its final name. If it
	// fails, the saved list of verified pieces was wrong (a crash, or a
	// damaged disk, can do that): the pieces that do not match are fetched
	// again.
	var pieces []byte
	for round := 0; ; round++ {
		if err := fetch(); err != nil {
			return err
		}
		var sum string
		if _, sum, pieces, err = manifest.HashFile(part); err != nil {
			return err
		}
		if sum == f.SHA256 {
			break
		}
		wrong := 0
		d.p.mu.Lock()
		for i := 0; i < n && len(pieces) == len(table); i++ {
			if string(pieces[i*sha256.Size:(i+1)*sha256.Size]) != string(want(i)) {
				pf.have[i/8] &^= 1 << (i % 8)
				wrong++
				d.done.Add(-int64(pieceLen(f.Size, i)))
				fs.state[i] = pieceMissing
				fs.missing++
			}
		}
		d.p.mu.Unlock()
		saveMap()
		if wrong == 0 || round >= 2 {
			_ = os.Remove(mapPath)
			if wrong == 0 {
				// Every piece is the one the table names and the file is
				// still not the one the manifest names: the manifest is
				// wrong, and no further run can complete this model. Nothing
				// of it is kept: not this file, not the files before it,
				// not the piece lists.
				d.p.mu.Lock()
				d.p.files[idx] = nil
				d.p.mu.Unlock()
				_ = fh.Close()
				_ = os.RemoveAll(d.s.Dir(d.id))
				return fmt.Errorf("weights: %q: whole-file hash does not match the manifest: %w", f.Path, ErrManifestWrong)
			}
			return fmt.Errorf("weights: %q: whole-file hash does not match the manifest", f.Path)
		}
	}
	// Stop handing out pieces from the ".part" file before it is renamed.
	d.p.mu.Lock()
	d.p.files[idx] = nil
	d.p.mu.Unlock()
	if err := fh.Close(); err != nil {
		return err
	}
	_ = d.s.saveTable(d.id, idx, pieces)
	// Never onto a file that is there: it would be another file of this
	// manifest that the file system takes for the same name, or a file
	// that something else put here.
	if _, err := os.Lstat(final); err == nil {
		return fmt.Errorf("weights: %q exists already; the downloaded file is not moved over it", f.Path)
	}
	if err := os.Rename(part, final); err != nil {
		return err
	}
	_ = os.Remove(mapPath)
	return nil
}

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// jitter spreads waits out, so that many downloaders who were told "busy"
// at the same moment do not all come back at the same moment.
func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return d/2 + rand.N(d)
}
