package weights

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// A downloaded file is never moved over a file that is there already.
func TestDownloadDoesNotReplaceAFile(t *testing.T) {
	files := [][]byte{reviewFilesBytes(70_000, 1)}
	m, id, err := reviewFilesManifest(t, []string{"m.gguf"}, files)
	if err != nil {
		t.Fatal(err)
	}
	st := &Store{Root: t.TempDir()}
	final := st.FilePath(id, "m.gguf")
	if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(final, []byte("something else"), 0o644); err != nil {
		t.Fatal(err)
	}
	asked := 0
	src := &reviewFilesSource{name: "peer", files: files, piece: func(_, _ int, good []byte) ([]byte, error) {
		asked++
		return good, nil
	}}
	err = st.Download(context.Background(), m, id, []Source{src}, nil)
	if err == nil || !strings.Contains(err.Error(), "there already") {
		t.Fatalf("the download ended with: %v", err)
	}
	if asked != 0 {
		t.Errorf("%d pieces were fetched for a file that cannot get its name", asked)
	}
	if got, _ := os.ReadFile(final); string(got) != "something else" {
		t.Error("the file that was there was changed")
	}
	// The same at the moment of the move: the file appears while the
	// download runs.
	st = &Store{Root: t.TempDir()}
	final = st.FilePath(id, "m.gguf")
	src = &reviewFilesSource{name: "peer", files: files, piece: func(_, _ int, good []byte) ([]byte, error) {
		if err := os.WriteFile(final, []byte("put here meanwhile"), 0o644); err != nil {
			t.Error(err)
		}
		return good, nil
	}}
	err = st.Download(context.Background(), m, id, []Source{src}, nil)
	if err == nil || !strings.Contains(err.Error(), "exists already") {
		t.Fatalf("the download ended with: %v", err)
	}
	if got, _ := os.ReadFile(final); string(got) != "put here meanwhile" {
		t.Error("the file that appeared was replaced")
	}
}

// An import stores the file under a name a manifest may have: other
// characters become '_'. A name that cannot be made safe is refused with
// a reason.
func TestImportMakesTheFileNameSafe(t *testing.T) {
	st := &Store{Root: t.TempDir()}
	src := filepath.Join(t.TempDir(), "My Modèl (v2) #1.gguf")
	if err := testutil.WriteGGUF(src, 64<<10, 1); err != nil {
		t.Fatal(err)
	}
	m, _, id, err := st.ImportGGUF(src, ImportMeta{})
	if err != nil {
		t.Fatal(err)
	}
	if m.Files[0].Path != "My_Mod_l__v2___1.gguf" || m.Name != "My Modèl (v2) #1" {
		t.Fatalf("stored as %q, named %q", m.Files[0].Path, m.Name)
	}
	if err := st.VerifyFull(m, id); err != nil {
		t.Fatal(err)
	}
	if err := manifest.ValidatePath(m.Files[0].Path); err != nil {
		t.Fatal(err)
	}
	src = filepath.Join(t.TempDir(), "con.gguf")
	if err := testutil.WriteGGUF(src, 64<<10, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := st.ImportGGUF(src, ImportMeta{}); err == nil || !strings.Contains(err.Error(), "plain name") {
		t.Fatalf("import of con.gguf: %v", err)
	}
}

// The rest of a piece is read from the disk without its start: a request
// for the last byte of a piece reads one byte (finding S16).
func TestReadPieceFromReadsOnlyTheRest(t *testing.T) {
	seed, m, id := seeded(t)
	whole, err := seed.ReadPiece(m, id, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	whole = append([]byte(nil), whole...)
	last, err := seed.ReadPieceFrom(m, id, 0, 1, manifest.PieceSize-1)
	if err != nil {
		t.Fatal(err)
	}
	if len(last) != 1 || cap(last) != 1 || last[0] != whole[manifest.PieceSize-1] {
		t.Fatalf("the last byte of a piece: %d bytes read into memory for %d", len(last), cap(last))
	}
	rest, err := seed.ReadPieceFrom(m, id, 0, 1, 1000)
	if err != nil || string(rest) != string(whole[1000:]) {
		t.Fatalf("the rest of a piece from byte 1000: %d bytes, %v", len(rest), err)
	}
	// The last piece is short: 4321 bytes.
	if b, err := seed.ReadPieceFrom(m, id, 0, 5, 4320); err != nil || len(b) != 1 {
		t.Fatalf("the last byte of the last piece: %d bytes, %v", len(b), err)
	}
	for _, off := range []int{-1, 4321, manifest.PieceSize} {
		if _, err := seed.ReadPieceFrom(m, id, 0, 5, off); err == nil {
			t.Errorf("offset %d of a piece of 4321 bytes was read", off)
		}
	}
	if l, ok := PieceLen(m, 0, 5); !ok || l != 4321 {
		t.Errorf("PieceLen of the last piece: %d %v", l, ok)
	}
	for _, c := range [][2]int{{0, 6}, {0, -1}, {1, 0}, {-1, 0}} {
		if _, ok := PieceLen(m, c[0], c[1]); ok {
			t.Errorf("PieceLen of file %d piece %d", c[0], c[1])
		}
	}
}
