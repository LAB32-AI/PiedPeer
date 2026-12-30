// Package manifest defines model identity.
//
// A model is identified by the SHA-256 of its canonical manifest
// (RFC 8785 JSON). Signatures are stored outside the manifest so that several
// publishers can sign the same ModelID.
package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

// Limits checked before anything is allocated or written.
const (
	MaxManifestBytes = 1 << 20  // 1 MiB
	MaxFiles         = 1024     //
	MaxTotalSize     = 1 << 40  // 1 TiB
	MaxPathLen       = 255      //
	PieceSize        = 4 << 20  // 4 MiB, fixed for manifest version 1
	MaxPieceTable    = 16 << 20 // bytes of piece hashes per file (= 2 TiB of data)
	Version          = 1
)

// Redistribution values. Unknown is treated as not allowed for public seeding.
const (
	RedistAllowed    = "allowed"
	RedistNotAllowed = "not_allowed"
	RedistUnknown    = "unknown"
)

type File struct {
	Path string `json:"path"` // relative, forward slashes
	Size int64  `json:"size"`
	// SHA256 of the whole file, lowercase hex.
	SHA256 string `json:"sha256"`
	// PiecesRoot is SHA-256 over the concatenated SHA-256 hashes of each
	// PieceSize piece. It lets a downloader verify a piece table, and then
	// each piece, before the whole file is present.
	PiecesRoot string `json:"pieces_root"`
}

type License struct {
	ID             string `json:"id"`
	Redistribution string `json:"redistribution"`
}

type Origin struct {
	Type     string `json:"type"`               // "huggingface", "local", ...
	Repo     string `json:"repo,omitempty"`     // e.g. "org/name"
	Revision string `json:"revision,omitempty"` // exact commit
}

type Manifest struct {
	Version            int     `json:"version"`
	Name               string  `json:"name"`
	Format             string  `json:"format"` // "gguf" or "safetensors"
	PieceSize          int64   `json:"piece_size"`
	Files              []File  `json:"files"`
	Architecture       string  `json:"architecture,omitempty"`
	ParameterCount     int64   `json:"parameter_count,omitempty"`
	Quantization       string  `json:"quantization,omitempty"`
	ContextLength      int64   `json:"context_length,omitempty"`
	ChatTemplateSHA256 string  `json:"chat_template_sha256,omitempty"`
	License            License `json:"license"`
	Origin             *Origin `json:"origin,omitempty"`
	BaseModel          string  `json:"base_model,omitempty"`
}

// ID is a model identity: lowercase hex SHA-256 of the canonical manifest.
type ID string

func (id ID) Short() string {
	if len(id) > 12 {
		return string(id[:12])
	}
	return string(id)
}

// ValidID reports whether s has the shape of a ModelID.
func ValidID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// Encode validates the manifest and returns its canonical bytes and ID.
func (m *Manifest) Encode() ([]byte, ID, error) {
	if err := m.Validate(); err != nil {
		return nil, "", err
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, "", err
	}
	canon, err := Canonicalize(raw)
	if err != nil {
		return nil, "", err
	}
	if len(canon) > MaxManifestBytes {
		return nil, "", errors.New("manifest: too large")
	}
	sum := sha256.Sum256(canon)
	return canon, ID(hex.EncodeToString(sum[:])), nil
}

// Decode parses untrusted manifest bytes. It requires the bytes to already be
// canonical, so that one ModelID corresponds to exactly one byte string.
func Decode(canon []byte) (*Manifest, ID, error) {
	if len(canon) > MaxManifestBytes {
		return nil, "", errors.New("manifest: too large")
	}
	again, err := Canonicalize(canon)
	if err != nil {
		return nil, "", err
	}
	if !bytes.Equal(again, canon) {
		return nil, "", errors.New("manifest: not in canonical form")
	}
	dec := json.NewDecoder(bytes.NewReader(canon))
	dec.DisallowUnknownFields()
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, "", fmt.Errorf("manifest: %w", err)
	}
	// Strict round trip: the only accepted bytes are the ones Encode would
	// produce. This closes every gap between "parses" and "canonical":
	// encoding/json matches field names without regard to case, and explicit
	// empty values would vanish on re-encoding. Without this check one model
	// could have several valid byte forms, and so several ModelIDs.
	again, id, err := m.Encode()
	if err != nil {
		return nil, "", err
	}
	if !bytes.Equal(again, canon) {
		return nil, "", errors.New("manifest: not in the exact canonical form (unexpected field spelling or empty field)")
	}
	return &m, id, nil
}

// DecodeExpect is Decode plus a check that the bytes hash to the wanted ID.
func DecodeExpect(canon []byte, want ID) (*Manifest, error) {
	m, id, err := Decode(canon)
	if err != nil {
		return nil, err
	}
	if id != want {
		return nil, fmt.Errorf("manifest: hash mismatch: got %s, want %s", id.Short(), want.Short())
	}
	return m, nil
}

func (m *Manifest) TotalSize() int64 {
	var n int64
	for _, f := range m.Files {
		n += f.Size
	}
	return n
}

// Validate checks every rule a manifest must satisfy. It never touches disk.
func (m *Manifest) Validate() error {
	if m.Version != Version {
		return fmt.Errorf("manifest: unsupported version %d", m.Version)
	}
	if m.Name == "" || len(m.Name) > 200 {
		return errors.New("manifest: name is empty or too long")
	}
	if m.Format != "gguf" && m.Format != "safetensors" {
		return fmt.Errorf("manifest: unsupported format %q", m.Format)
	}
	if m.PieceSize != PieceSize {
		return fmt.Errorf("manifest: piece_size must be %d", PieceSize)
	}
	if len(m.Files) == 0 || len(m.Files) > MaxFiles {
		return fmt.Errorf("manifest: file count %d out of range", len(m.Files))
	}
	switch m.License.Redistribution {
	case RedistAllowed, RedistNotAllowed, RedistUnknown:
	default:
		return fmt.Errorf("manifest: bad license.redistribution %q", m.License.Redistribution)
	}
	if m.ChatTemplateSHA256 != "" && !ValidID(m.ChatTemplateSHA256) {
		return errors.New("manifest: bad chat_template_sha256")
	}
	// Text fields are shown to users, so they may not carry control or
	// direction-override characters.
	text := []string{m.Name, m.Architecture, m.Quantization, m.License.ID, m.BaseModel}
	if m.Origin != nil {
		text = append(text, m.Origin.Type, m.Origin.Repo, m.Origin.Revision)
	}
	for _, s := range text {
		if hasUnsafe(s) || len(s) > 300 {
			return errors.New("manifest: a text field contains control characters or is too long")
		}
	}
	if m.ParameterCount < 0 || m.ContextLength < 0 {
		return errors.New("manifest: negative count")
	}
	var total int64
	seen := map[string]bool{} // lower-cased full paths and parent directories
	dirs := map[string]bool{}
	for _, f := range m.Files {
		if err := ValidatePath(f.Path); err != nil {
			return err
		}
		if f.Size < 0 || f.Size > MaxTotalSize {
			return fmt.Errorf("manifest: bad size for %q", f.Path)
		}
		total += f.Size
		if total > MaxTotalSize {
			return errors.New("manifest: total size too large")
		}
		if !ValidID(f.SHA256) || !ValidID(f.PiecesRoot) {
			return fmt.Errorf("manifest: bad hash for %q", f.Path)
		}
		low := strings.ToLower(f.Path)
		if seen[low] {
			return fmt.Errorf("manifest: duplicate path (ignoring case) %q", f.Path)
		}
		seen[low] = true
		for d := path.Dir(low); d != "."; d = path.Dir(d) {
			dirs[d] = true
		}
	}
	for p := range seen {
		if dirs[p] {
			return fmt.Errorf("manifest: %q is both a file and a directory", p)
		}
	}
	return nil
}

// Extensions we accept. Pickle-based formats (.bin, .pt, .ckpt, .pth, .pkl)
// can execute code when loaded and are never accepted.
var allowedExt = map[string]bool{
	".gguf": true, ".safetensors": true, ".json": true, ".txt": true, ".md": true, ".jinja": true,
}

var windowsReserved = map[string]bool{
	"con": true, "prn": true, "aux": true, "nul": true,
	"com1": true, "com2": true, "com3": true, "com4": true, "com5": true, "com6": true, "com7": true, "com8": true, "com9": true,
	"lpt1": true, "lpt2": true, "lpt3": true, "lpt4": true, "lpt5": true, "lpt6": true, "lpt7": true, "lpt8": true, "lpt9": true,
}

// ValidatePath rejects any path that could escape the model directory or
// behave differently across operating systems. A path is made of ASCII
// letters, digits, '.', '_', '-', '+' and '/' only: no file system then
// takes two paths that differ in more than the case of letters for one
// file, and a path can be printed as it is (ADR 0003, note of 2026-12-28).
func ValidatePath(p string) error {
	bad := func(why string) error { return fmt.Errorf("manifest: unsafe path %q: %s", p, why) }
	if p == "" || len(p) > MaxPathLen {
		return bad("empty or too long")
	}
	if strings.HasPrefix(p, "/") {
		return bad("absolute")
	}
	for i := 0; i < len(p); i++ {
		c := p[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("._-+/", c) >= 0) {
			return bad("only letters, digits, '.', '_', '-', '+' and '/' are allowed")
		}
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return bad("empty, '.' or '..' segment")
		}
		if strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, " ") || strings.HasPrefix(seg, " ") {
			return bad("segment starts or ends with space or dot")
		}
		base := strings.ToLower(seg)
		if i := strings.IndexByte(base, '.'); i >= 0 {
			base = base[:i]
		}
		if windowsReserved[base] {
			return bad("reserved name on Windows")
		}
	}
	if !allowedExt[strings.ToLower(path.Ext(p))] {
		return bad("file type not allowed")
	}
	return nil
}

// HashFile reads a file once and returns its size, whole-file SHA-256 (hex)
// and the concatenated SHA-256 hashes of its pieces.
func HashFile(filePath string) (size int64, sum string, pieces []byte, err error) {
	f, err := os.Open(filePath)
	if err != nil {
		return 0, "", nil, err
	}
	defer f.Close()
	whole := sha256.New()
	buf := make([]byte, PieceSize)
	for {
		n, rerr := io.ReadFull(f, buf)
		if n > 0 {
			whole.Write(buf[:n])
			h := sha256.Sum256(buf[:n])
			pieces = append(pieces, h[:]...)
			size += int64(n)
		}
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			break
		}
		if rerr != nil {
			return 0, "", nil, rerr
		}
	}
	return size, hex.EncodeToString(whole.Sum(nil)), pieces, nil
}

// PiecesRoot returns the hex root for a piece table.
func PiecesRoot(pieces []byte) string {
	h := sha256.Sum256(pieces)
	return hex.EncodeToString(h[:])
}

// NumPieces returns how many pieces a file of the given size has.
func NumPieces(size int64) int {
	return int((size + PieceSize - 1) / PieceSize)
}

// VerifyPieceTable checks an untrusted piece table against a manifest file entry.
func VerifyPieceTable(f File, pieces []byte) error {
	if len(pieces) != NumPieces(f.Size)*sha256.Size {
		return errors.New("piece table: wrong length")
	}
	if PiecesRoot(pieces) != f.PiecesRoot {
		return errors.New("piece table: root mismatch")
	}
	return nil
}
