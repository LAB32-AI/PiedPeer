// Package weights stores model files and transfers them between peers.
//
// Transfer is piece based. A manifest commits to each file's SHA-256 and to
// the root of its piece-hash table, so a downloader verifies the table, then
// every piece before it is written, then the whole file before it is used.
// The package knows nothing about the network: peers are Sources.
package weights

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// Store is the on-disk layout: <root>/<model id>/<manifest paths>.
type Store struct {
	Root string

	mu     sync.Mutex
	active map[manifest.ID]*partial // downloads that are running now
}

func (s *Store) Dir(id manifest.ID) string { return filepath.Join(s.Root, string(id)) }

// FilePath maps a validated manifest path to a local path.
func (s *Store) FilePath(id manifest.ID, rel string) string {
	return filepath.Join(s.Dir(id), filepath.FromSlash(rel))
}

func (s *Store) tablePath(id manifest.ID, idx int) string {
	return filepath.Join(s.Dir(id), ".pieces", fmt.Sprintf("%d", idx))
}

// ImportMeta is what the user states about a model when importing it.
type ImportMeta struct {
	Name           string
	LicenseID      string // overrides the license found in the file
	Redistribution string // allowed, not_allowed, unknown ("" = unknown)
	OriginRepo     string
	OriginRevision string
}

// ImportGGUF builds a manifest for one local GGUF file and places the file in
// the store (hard link when possible, copy otherwise).
func (s *Store) ImportGGUF(src string, meta ImportMeta) (*manifest.Manifest, []byte, manifest.ID, error) {
	if !strings.EqualFold(filepath.Ext(src), ".gguf") {
		return nil, nil, "", errors.New("import: only .gguf files are supported for now (pickle formats are never accepted)")
	}
	st, err := os.Stat(src)
	if err != nil {
		return nil, nil, "", err
	}
	if !st.Mode().IsRegular() {
		return nil, nil, "", errors.New("import: not a regular file")
	}
	info, err := manifest.ReadGGUF(src)
	if err != nil {
		return nil, nil, "", err
	}
	if info.SplitCount > 1 {
		return nil, nil, "", fmt.Errorf("import: this file is one of %d parts of a split model; only a model in one file can be imported (join the parts first)", info.SplitCount)
	}
	size, sum, pieces, err := manifest.HashFile(src)
	if err != nil {
		return nil, nil, "", err
	}
	base := filepath.Base(src)
	name := meta.Name
	if name == "" {
		name = strings.TrimSuffix(base, filepath.Ext(base))
	}
	// The name the file gets in the manifest and in the store: every
	// character a manifest path may not have becomes '_'.
	base = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-+", r) {
			return r
		}
		return '_'
	}, base)
	if err := manifest.ValidatePath(base); err != nil {
		return nil, nil, "", fmt.Errorf("import: the file's name cannot be used for a model, also not as %q; give the file a plain name "+
			"(letters, digits, '.', '_', '-', '+') and import it again", base)
	}
	lic := manifest.License{ID: info.License, Redistribution: manifest.RedistUnknown}
	if meta.LicenseID != "" {
		lic.ID = meta.LicenseID
	}
	if meta.Redistribution != "" {
		lic.Redistribution = meta.Redistribution
	}
	m := &manifest.Manifest{
		Version: manifest.Version, Name: name, Format: "gguf", PieceSize: manifest.PieceSize,
		Files:        []manifest.File{{Path: base, Size: size, SHA256: sum, PiecesRoot: manifest.PiecesRoot(pieces)}},
		Architecture: info.Architecture, ParameterCount: info.ParameterCount, Quantization: info.Quantization,
		ContextLength: info.ContextLength, ChatTemplateSHA256: info.ChatTemplateSHA256,
		License: lic, BaseModel: info.BaseModel,
	}
	if meta.OriginRepo != "" {
		m.Origin = &manifest.Origin{Type: "huggingface", Repo: meta.OriginRepo, Revision: meta.OriginRevision}
	}
	canon, id, err := m.Encode()
	if err != nil {
		return nil, nil, "", err
	}
	dst := s.FilePath(id, base)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return nil, nil, "", err
	}
	if _, err := os.Stat(dst); err != nil {
		if err := os.Link(src, dst); err != nil {
			if err := copyFile(src, dst); err != nil {
				return nil, nil, "", err
			}
		}
	}
	if err := s.saveTable(id, 0, pieces); err != nil {
		return nil, nil, "", err
	}
	return m, canon, id, nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst+".tmp", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(dst + ".tmp")
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(dst+".tmp", dst)
}

func (s *Store) saveTable(id manifest.ID, idx int, pieces []byte) error {
	p := s.tablePath(id, idx)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	return os.WriteFile(p, pieces, 0o600)
}

// PieceTable returns the piece hashes of a complete local file, for seeding.
func (s *Store) PieceTable(m *manifest.Manifest, id manifest.ID, idx int) ([]byte, error) {
	if idx < 0 || idx >= len(m.Files) {
		return nil, errors.New("weights: file index out of range")
	}
	f := m.Files[idx]
	if t, err := os.ReadFile(s.tablePath(id, idx)); err == nil && manifest.VerifyPieceTable(f, t) == nil {
		return t, nil
	}
	if s.partialOf(id) != nil {
		// Being downloaded: the table is saved as soon as it is verified.
		// Never hash a half-written file to make one.
		return nil, errors.New("weights: no piece table yet")
	}
	_, _, pieces, err := manifest.HashFile(s.FilePath(id, f.Path))
	if err != nil {
		return nil, err
	}
	if err := manifest.VerifyPieceTable(f, pieces); err != nil {
		return nil, fmt.Errorf("weights: local file does not match the manifest: %w", err)
	}
	_ = s.saveTable(id, idx, pieces)
	return pieces, nil
}

// ReadPiece returns one piece of a local file: of a complete file, or of a
// file that is being downloaded if that piece has arrived and was verified.
func (s *Store) ReadPiece(m *manifest.Manifest, id manifest.ID, idx int, piece int) ([]byte, error) {
	return s.ReadPieceFrom(m, id, idx, piece, 0)
}

// ReadPieceFrom is ReadPiece for the rest of a piece from the byte off on.
// Only that part is read from the disk.
func (s *Store) ReadPieceFrom(m *manifest.Manifest, id manifest.ID, idx, piece, off int) ([]byte, error) {
	if idx < 0 || idx >= len(m.Files) {
		return nil, errors.New("weights: file index out of range")
	}
	f := m.Files[idx]
	if piece < 0 || piece >= manifest.NumPieces(f.Size) {
		return nil, errors.New("weights: piece out of range")
	}
	if off < 0 || off >= pieceLen(f.Size, piece) {
		return nil, errors.New("weights: offset outside the piece")
	}
	// The memory may come from PieceBuf's store and then holds an older
	// piece: it is handed out only when the read filled all of it.
	buf := PieceBuf(pieceLen(f.Size, piece) - off)
	at := int64(piece)*manifest.PieceSize + int64(off)
	if p := s.partialOf(id); p != nil {
		if done, err := p.read(idx, piece, buf, at); done {
			if err != nil {
				PutPiece(buf)
				return nil, err
			}
			return buf, nil
		}
	}
	fh, err := os.Open(s.FilePath(id, f.Path))
	if err != nil {
		PutPiece(buf)
		return nil, err
	}
	defer fh.Close()
	if _, err := fh.ReadAt(buf, at); err != nil {
		PutPiece(buf)
		return nil, err
	}
	return buf, nil
}

// PieceLen is the length of a piece, from the manifest alone.
func PieceLen(m *manifest.Manifest, idx, piece int) (int, bool) {
	if idx < 0 || idx >= len(m.Files) || piece < 0 || piece >= manifest.NumPieces(m.Files[idx].Size) {
		return 0, false
	}
	return pieceLen(m.Files[idx].Size, piece), true
}

// pieceBufs keeps the memory of pieces that were sent or written, for the
// next piece. Every piece that is served and every piece that arrives
// needed 4 MiB of new memory before: 15 % of everything a simulated group
// of 200 allocated while copying a model (docs/PERF-REVIEW.md F5).
var pieceBufs struct {
	mu   sync.Mutex
	free [][]byte
	used time.Time
	tick *time.Timer
}

// A node sends at most upload_slots pieces and fetches at most max_sources
// at the same time; pieceKeep free ones (64 MB) serve both. They are kept
// only while pieces move: pieceIdle after the last use they are let go.
// A sync.Pool was used first. It has no bound: 200 simulated nodes left
// 1.2 GB in it, 500 held 12.9 GB of memory at the end against 4.4 GB
// before (docs/PERF-REVIEW.md, step 4).
const (
	pieceKeep = 16
	pieceIdle = 30 * time.Second
)

// PieceBuf returns memory for a piece of n bytes. It is not cleared: the
// caller fills all of it, or gives it back with PutPiece and passes
// nothing on.
func PieceBuf(n int) []byte {
	if n == manifest.PieceSize {
		pb := &pieceBufs
		pb.mu.Lock()
		pb.used = time.Now()
		if k := len(pb.free); k > 0 {
			b := pb.free[k-1]
			pb.free[k-1] = nil
			pb.free = pb.free[:k-1]
			pb.mu.Unlock()
			return b
		}
		pb.mu.Unlock()
	}
	return make([]byte, n)
}

// PutPiece gives the memory of a whole piece back once nothing uses it any
// more. The caller must not touch it afterwards.
func PutPiece(b []byte) {
	if cap(b) != manifest.PieceSize {
		return
	}
	pb := &pieceBufs
	pb.mu.Lock()
	defer pb.mu.Unlock()
	pb.used = time.Now()
	if len(pb.free) >= pieceKeep {
		return
	}
	pb.free = append(pb.free, b[:manifest.PieceSize])
	if pb.tick == nil {
		pb.tick = time.AfterFunc(pieceIdle, dropIdlePieces)
	}
}

// dropIdlePieces lets the kept memory go when no piece moved for a while.
func dropIdlePieces() {
	pb := &pieceBufs
	pb.mu.Lock()
	defer pb.mu.Unlock()
	if pb.tick == nil {
		return
	}
	if rest := pieceIdle - time.Since(pb.used); rest > 0 {
		pb.tick.Reset(rest)
		return
	}
	pb.tick.Stop()
	pb.free, pb.tick = nil, nil
}

func pieceLen(size int64, piece int) int {
	rest := size - int64(piece)*manifest.PieceSize
	if rest > manifest.PieceSize {
		return manifest.PieceSize
	}
	return int(rest)
}

// VerifyFull re-hashes every file against the manifest. Run before a model
// is marked complete and loaded.
func (s *Store) VerifyFull(m *manifest.Manifest, id manifest.ID) error {
	for i := range m.Files {
		if err := s.verifyFile(m, id, i); err != nil {
			return err
		}
	}
	return nil
}

// verifyFile re-hashes one file against the manifest.
func (s *Store) verifyFile(m *manifest.Manifest, id manifest.ID, i int) error {
	f := m.Files[i]
	size, sum, pieces, err := manifest.HashFile(s.FilePath(id, f.Path))
	if err != nil {
		return err
	}
	if size != f.Size || sum != f.SHA256 {
		return fmt.Errorf("weights: %q does not match the manifest", f.Path)
	}
	_ = s.saveTable(id, i, pieces)
	return nil
}

// Remove deletes a model's files.
func (s *Store) Remove(id manifest.ID) error {
	if !manifest.ValidID(string(id)) {
		return errors.New("weights: bad model id")
	}
	return os.RemoveAll(s.Dir(id))
}
