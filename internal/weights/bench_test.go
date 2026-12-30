package weights

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// What the disk and the hashing cost per byte of a model file:
//
//	go test ./internal/weights/ -run xxx -bench . -benchmem

const benchSize = 16 * manifest.PieceSize // 64 MiB

func benchSeeded(b *testing.B) (*Store, *manifest.Manifest, manifest.ID) {
	b.Helper()
	src := filepath.Join(b.TempDir(), "m.gguf")
	if err := testutil.WriteGGUF(src, benchSize, 1); err != nil {
		b.Fatal(err)
	}
	st := &Store{Root: b.TempDir()}
	m, _, id, err := st.ImportGGUF(src, ImportMeta{})
	if err != nil {
		b.Fatal(err)
	}
	return st, m, id
}

// One piece read for a member: the file is opened, read and closed. The
// piece's memory is given back, as the sender does.
func BenchmarkReadPiece(b *testing.B) {
	st, m, id := benchSeeded(b)
	b.SetBytes(manifest.PieceSize)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data, err := st.ReadPiece(m, id, 0, i%16)
		if err != nil {
			b.Fatal(err)
		}
		PutPiece(data) // as the sender does once the piece is written out
	}
}

// One pass over a file that hashes it as a whole and piece by piece. A
// download makes this pass twice after its last piece (the part file, then
// VerifyFull), and has hashed every piece once on arrival.
func BenchmarkHashFile(b *testing.B) {
	st, m, id := benchSeeded(b)
	p := st.FilePath(id, m.Files[0].Path)
	b.SetBytes(benchSize)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, _, err := manifest.HashFile(p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkVerifyFull(b *testing.B) {
	st, m, id := benchSeeded(b)
	b.SetBytes(benchSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := st.VerifyFull(m, id); err != nil {
			b.Fatal(err)
		}
	}
}

// The memory kept for pieces is bounded, whatever is given back.
func TestPieceBuffersAreBounded(t *testing.T) {
	var held [][]byte
	for i := 0; i < 3*pieceKeep; i++ {
		held = append(held, PieceBuf(manifest.PieceSize))
	}
	for _, b := range held {
		PutPiece(b)
	}
	PutPiece(make([]byte, 100)) // not a whole piece: not kept
	pieceBufs.mu.Lock()
	n := len(pieceBufs.free)
	pieceBufs.mu.Unlock()
	if n != pieceKeep {
		t.Fatalf("%d buffers are kept, want %d", n, pieceKeep)
	}
	if b := PieceBuf(manifest.PieceSize); len(b) != manifest.PieceSize {
		t.Fatalf("a kept buffer has %d bytes", len(b))
	}
	if b := PieceBuf(777); len(b) != 777 {
		t.Fatalf("a short piece got %d bytes", len(b))
	}
	// Unused for long enough, all of it is let go.
	pieceBufs.mu.Lock()
	pieceBufs.used = time.Now().Add(-2 * pieceIdle)
	pieceBufs.mu.Unlock()
	dropIdlePieces()
	pieceBufs.mu.Lock()
	n, armed := len(pieceBufs.free), pieceBufs.tick != nil
	pieceBufs.mu.Unlock()
	if n != 0 || armed {
		t.Fatalf("%d buffers are still kept after the idle time (timer armed: %v)", n, armed)
	}
}
