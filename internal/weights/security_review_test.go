package weights

// Proofs of the security review of 2026-12-28, area FILES (model files).
// A test that is skipped with "finding FILES-<n>: not fixed yet" states the
// secure behaviour and failed when it was written; the others pass and
// record what was found sound.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// reviewFilesSource is a member that serves files from memory, the way the test
// tells it to.
type reviewFilesSource struct {
	name  string
	files [][]byte
	// piece, if set, replaces the answer to a piece request.
	piece func(file, piece int, good []byte) ([]byte, error)
	table func(file int, good []byte) []byte
}

func (s *reviewFilesSource) Name() string { return s.name }

func reviewFilesTable(data []byte) []byte {
	var t []byte
	for off := 0; off < len(data); off += manifest.PieceSize {
		h := sha256.Sum256(data[off:min(off+manifest.PieceSize, len(data))])
		t = append(t, h[:]...)
	}
	return t
}

func (s *reviewFilesSource) PieceTable(_ context.Context, _ manifest.ID, file int) ([]byte, error) {
	t := reviewFilesTable(s.files[file])
	if s.table != nil {
		t = s.table(file, t)
	}
	return t, nil
}

func (s *reviewFilesSource) Have(context.Context, manifest.ID, int) ([]byte, bool, error) {
	return nil, true, nil
}

func (s *reviewFilesSource) Piece(_ context.Context, _ manifest.ID, file, piece, wantLen int) ([]byte, error) {
	off := piece * manifest.PieceSize
	good := append([]byte(nil), s.files[file][off:off+wantLen]...)
	if s.piece != nil {
		return s.piece(file, piece, good)
	}
	return good, nil
}

// reviewFilesManifest builds a valid manifest for files held in memory.
func reviewFilesManifest(t *testing.T, names []string, files [][]byte) (*manifest.Manifest, manifest.ID, error) {
	t.Helper()
	m := &manifest.Manifest{Version: manifest.Version, Name: "review", Format: "gguf", PieceSize: manifest.PieceSize,
		License: manifest.License{Redistribution: manifest.RedistUnknown}}
	for i, data := range files {
		sum := sha256.Sum256(data)
		m.Files = append(m.Files, manifest.File{Path: names[i], Size: int64(len(data)),
			SHA256: hex.EncodeToString(sum[:]), PiecesRoot: manifest.PiecesRoot(reviewFilesTable(data))})
	}
	_, id, err := m.Encode()
	return m, id, err
}

func reviewFilesBytes(n int, b byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b + byte(i%251)
	}
	return out
}

// FILES-1. Two paths of one manifest that the file system takes for the
// same name (macOS: "s" and the long s, composed and decomposed accents,
// "ß" and "ss"). Validate tells paths apart by strings.ToLower only. The
// second file is written over the first, the download says it is complete
// and verified, and the first file on disk no longer matches the manifest:
// the node then sends pieces of it that do not match, and is the one that
// is blamed.
func TestSecurityReview_FILES_TwoPathsOneFileOnDisk(t *testing.T) {
	names := []string{"s.gguf", "\u017f.gguf"}
	probe := t.TempDir()
	if err := os.WriteFile(filepath.Join(probe, names[0]), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(probe, names[1])); err != nil {
		t.Skip("this file system keeps the two names apart; the finding needs one that does not (APFS, NTFS)")
	}
	files := [][]byte{reviewFilesBytes(300_000, 1), reviewFilesBytes(200_000, 7)}
	m, id, err := reviewFilesManifest(t, names, files)
	if err != nil {
		return // secure: the manifest is refused
	}
	st := &Store{Root: t.TempDir()}
	if err := st.Download(context.Background(), m, id, []Source{&reviewFilesSource{name: "peer", files: files}}, nil); err != nil {
		return // secure as well: the download does not claim to be complete
	}
	if err := st.VerifyFull(m, id); err != nil {
		t.Fatalf("the download reported success, but the files on disk do not match the manifest: %v", err)
	}
}

// FILES-2. A member that sends pieces with a wrong hash is "no longer asked
// after three". The count lives in the worker, and a worker ends after
// three failed requests in a row (and at the end of every file); the next
// one starts at zero. Two wrong pieces, three errors, and again: the member
// is asked for as long as the download runs.
func TestSecurityReview_FILES_LiarIsAskedForEver(t *testing.T) {
	const pieces = 10
	files := [][]byte{reviewFilesBytes(pieces*manifest.PieceSize, 3)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	var wrong atomic.Int64
	var mu sync.Mutex
	step := 0
	liar := &reviewFilesSource{name: "liar", files: files, piece: func(_, _ int, good []byte) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		step++
		if step%5 == 1 || step%5 == 2 {
			good[0] ^= 0xff
			wrong.Add(1)
			return good, nil
		}
		return nil, errors.New("connection lost")
	}}
	honest := &reviewFilesSource{name: "honest", files: files, piece: func(_, _ int, good []byte) ([]byte, error) {
		time.Sleep(300 * time.Millisecond)
		return good, nil
	}}
	st := &Store{Root: t.TempDir()}
	opt := Options{Refresh: 20 * time.Millisecond, StallWait: 20 * time.Second, Backoff: time.Millisecond, Rest: 20 * time.Millisecond}
	feed := func(context.Context) []Source { return []Source{liar, honest} }
	if err := st.DownloadFrom(context.Background(), m, id, feed, opt, nil); err != nil {
		t.Fatal(err)
	}
	if got := wrong.Load(); got > maxSourceFailures {
		t.Fatalf("a member that sent %d pieces with a wrong hash was still asked (the rule is: not after %d)", got, maxSourceFailures)
	}
}

// FILES-3. A manifest whose piece table is right and whose whole-file hash
// is wrong: every piece is fetched and written, then the file is refused.
// What was written stays on disk, and nothing in the program removes it
// (Store.Remove has no caller): the cost to the user is the full declared
// size, for a model that can never be completed.
func TestSecurityReview_FILES_RefusedFileStaysOnDisk(t *testing.T) {
	files := [][]byte{reviewFilesBytes(manifest.PieceSize+1000, 5)}
	m, _, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	m.Files[0].SHA256 = strings.Repeat("ab", 32)
	_, id, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	st := &Store{Root: t.TempDir()}
	err = st.Download(context.Background(), m, id, []Source{&reviewFilesSource{name: "peer", files: files}}, nil)
	if err == nil || !strings.Contains(err.Error(), "whole-file hash") {
		t.Fatalf("want the whole-file check to refuse the file, got %v", err)
	}
	var kept int64
	_ = filepath.Walk(st.Dir(id), func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			kept += info.Size()
		}
		return nil
	})
	if kept > 64<<10 {
		t.Fatalf("%d bytes of a file that was refused are still on disk", kept)
	}
	if !errors.Is(err, ErrManifestWrong) {
		t.Fatalf("the error does not say that the manifest is wrong: %v", err)
	}
	if _, serr := os.Stat(st.Dir(id)); serr == nil {
		t.Fatal("the folder of the refused model is still on disk")
	}
	if st.Active(id) {
		t.Fatal("the refused model still counts as being downloaded")
	}
}

// FILES-4. A manifest may name a file of length zero (Validate accepts
// it). Its piece table is empty, and download.file takes an empty table
// for "no table yet": the model can never be downloaded, and with the
// options Pull uses the download asks every source again every 10 s for
// 30 minutes (StallWait) before it says so - after the files before the
// empty one were fetched in full.
func TestSecurityReview_FILES_ZeroLengthFile(t *testing.T) {
	files := [][]byte{{}, reviewFilesBytes(70_000, 9), {}}
	m, id, err := reviewFilesManifest(t, []string{"a.gguf", "b.gguf", "c.json"}, files)
	if err != nil {
		t.Fatal(err)
	}
	st := &Store{Root: t.TempDir()}
	if err := st.Download(context.Background(), m, id, []Source{&reviewFilesSource{name: "peer", files: files}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReadPiece(m, id, 0, 0); err == nil {
		t.Fatal("a piece of an empty file was read")
	}
	if bm, complete, err := st.Have(m, id, 0); err != nil || !complete || len(bm) != 0 {
		t.Fatalf("have of an empty file: %v %v %v", bm, complete, err)
	}
}

// Found sound: a piece table or a piece of another length than the manifest
// gives is refused before anything is written, also when its start is right.
func TestSecurityReview_FILES_WrongLengthsAreRefused(t *testing.T) {
	files := [][]byte{reviewFilesBytes(manifest.PieceSize+5000, 2)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	for name, src := range map[string]*reviewFilesSource{
		"table with one hash more": {files: files, table: func(_ int, good []byte) []byte { return append(good, good[:32]...) }},
		"table with one hash less": {files: files, table: func(_ int, good []byte) []byte { return good[:len(good)-32] }},
		"empty table":              {files: files, table: func(int, []byte) []byte { return nil }},
		"piece one byte longer":    {files: files, piece: func(_, _ int, good []byte) ([]byte, error) { return append(good, 0), nil }},
		"piece one byte shorter":   {files: files, piece: func(_, _ int, good []byte) ([]byte, error) { return good[:len(good)-1], nil }},
		"empty piece":              {files: files, piece: func(int, int, []byte) ([]byte, error) { return nil, nil }},
	} {
		src.name = name
		st := &Store{Root: t.TempDir()}
		if err := st.Download(context.Background(), m, id, []Source{src}, nil); err == nil {
			t.Fatalf("%s: the download succeeded", name)
		}
		if _, err := os.Stat(st.FilePath(id, "m.gguf")); err == nil {
			t.Fatalf("%s: the file got its final name", name)
		}
		if data, err := os.ReadFile(st.FilePath(id, "m.gguf") + ".part"); err == nil {
			for _, b := range data {
				if b != 0 {
					t.Fatalf("%s: bytes that were not verified reached the disk", name)
				}
			}
		}
	}
}

// Found sound: a piece is handed to other members only when it was
// verified, and never from memory that held another piece.
func TestSecurityReview_FILES_OnlyVerifiedPiecesAreHandedOn(t *testing.T) {
	files := [][]byte{reviewFilesBytes(3*manifest.PieceSize, 4)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	st := &Store{Root: t.TempDir()}
	// Memory of an older piece is waiting to be used again.
	old := PieceBuf(manifest.PieceSize)
	for i := range old {
		old[i] = 0xEE
	}
	PutPiece(old)
	release := make(chan struct{})
	var n atomic.Int64
	var first atomic.Int64
	src := &reviewFilesSource{name: "peer", files: files, piece: func(_, piece int, good []byte) ([]byte, error) {
		if n.Add(1) == 1 {
			first.Store(int64(piece))
			return good, nil
		}
		<-release
		return good, nil
	}}
	done := make(chan error, 1)
	go func() { done <- st.Download(context.Background(), m, id, []Source{src}, nil) }()
	// Wait until the first piece is verified and the second is asked for.
	deadline := time.Now().Add(20 * time.Second)
	for n.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the second piece was not asked for")
		}
		time.Sleep(5 * time.Millisecond)
	}
	f := int(first.Load())
	if bm, complete, err := st.Have(m, id, 0); err != nil || complete || len(bm) != 1 || bm[0] != 1<<f {
		t.Fatalf("have while downloading: %v %v %v, want only piece %d", bm, complete, err, f)
	}
	got, err := st.ReadPiece(m, id, 0, f)
	if err != nil || string(got) != string(files[0][f*manifest.PieceSize:(f+1)*manifest.PieceSize]) {
		t.Fatalf("the verified piece is not handed on as it is: %v", err)
	}
	for p := 0; p < 3; p++ {
		if p == f {
			continue
		}
		if data, err := st.ReadPiece(m, id, 0, p); err == nil {
			t.Fatalf("piece %d has not arrived and was handed on (%d bytes)", p, len(data))
		}
	}
	if _, err := st.PieceTable(m, id, 0); err != nil {
		t.Fatalf("the verified piece table is not there while downloading: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
