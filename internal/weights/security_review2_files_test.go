package weights

// Second security review (after the fixes), area FILES.

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// R2-FILES-6 (what is left of S29). Wrong pieces are now counted for a
// source over the whole download, and three put it out for good. Only a
// piece that arrived whole and has a wrong hash counts. A member that
// sends all of a piece but its last byte and then cuts the stream sent no
// "wrong piece": the request failed (p2p.PeerSource.Piece returns the read
// error), three failures in a row rest the source for Options.Rest, and
// then it is asked again - for as long as the download runs. Each request
// costs the downloader a piece of traffic, as a wrong piece did, and the
// piece is not asked from anybody else meanwhile.
//
// The source here fails every piece request, which is what the downloader
// sees of such a member. Timing as in TestSecurityReview_FILES_
// LiarIsAskedForEver; with the timing of a real download (Backoff 1 s,
// Rest 30 s) it is three pieces every 33 s.
func TestSecurityReview2_FILES_SourceThatCutsEveryPieceIsAskedForEver(t *testing.T) {
	const pieces = 10
	files := [][]byte{reviewFilesBytes(pieces*manifest.PieceSize, 3)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	var asked atomic.Int64
	cutter := &reviewFilesSource{name: "cutter", files: files, piece: func(_, _ int, _ []byte) ([]byte, error) {
		asked.Add(1)
		return nil, errors.New("unexpected EOF") // after 4 MiB less one byte
	}}
	honest := &reviewFilesSource{name: "honest", files: files, piece: func(_, _ int, good []byte) ([]byte, error) {
		time.Sleep(300 * time.Millisecond)
		return good, nil
	}}
	st := &Store{Root: t.TempDir()}
	opt := Options{Refresh: 20 * time.Millisecond, StallWait: 20 * time.Second, Backoff: time.Millisecond, Rest: 20 * time.Millisecond}
	feed := func(context.Context) []Source { return []Source{cutter, honest} }
	var bad int64
	if err := st.DownloadFrom(context.Background(), m, id, feed, opt, func(p Progress) { bad = p.BadPieces }); err != nil {
		t.Fatal(err)
	}
	// Generous: four rounds of three failures.
	if got := asked.Load(); got > 4*maxSourceFailures {
		t.Fatalf("a member that cut every one of %d pieces it was asked for was still asked (wrong pieces counted for it: %d; three wrong pieces put a source out)", got, bad)
	}
}
