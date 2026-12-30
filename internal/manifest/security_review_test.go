package manifest

import (
	"bytes"
	"encoding/binary"
	"io"
	"path"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// ---------- from security_review_test.go ----------

// FILES-5. Every text field of a manifest is refused when it holds control
// or text-direction characters or bytes that are not UTF-8 - except the
// file paths, which only refuse C0, DEL and a few signs. A path is printed
// as it is in the errors of a download ("weights: <path> does not match the
// manifest"), which the command line writes to the terminal.
func TestSecurityReview_FILES_PathSkipsTheTextRules(t *testing.T) {
	for name, p := range map[string]string{
		"right-to-left override": "model\u202efugg.txt",
		"C1 control (CSI)":       "model\u009b2J.gguf",
		"byte order mark":        "model\ufeff.gguf",
		"line separator":         "model\u2028.gguf",
		"not UTF-8":              "model\xff.gguf",
	} {
		m := sample()
		m.Files[0].Path = p
		if err := m.Validate(); err == nil {
			t.Errorf("%s: a manifest with the file path %q is valid", name, p)
		}
	}
	// Two different names, one ModelID: bytes that are not UTF-8 all
	// become U+FFFD when the manifest is encoded.
	a, b := sample(), sample()
	a.Files[0].Path, b.Files[0].Path = "m\xff.gguf", "m\xfe.gguf"
	_, ida, erra := a.Encode()
	_, idb, errb := b.Encode()
	if erra == nil && errb == nil && ida == idb {
		t.Errorf("two manifests with different file paths have the ModelID %s", ida.Short())
	}
}

// reviewFilesGGUF is a GGUF file, made while it is read, with n metadata
// strings of size bytes each under different keys. atEnd is called when
// the last byte is handed out.
type reviewFilesGGUF struct {
	head  bytes.Buffer
	n     int
	size  int
	i     int
	cur   []byte
	atEnd func()
}

func (g *reviewFilesGGUF) Read(p []byte) (int, error) {
	if g.head.Len() > 0 {
		return g.head.Read(p)
	}
	if len(g.cur) == 0 {
		if g.i == g.n {
			return 0, io.EOF
		}
		var b bytes.Buffer
		key := "k" + strings.Repeat("x", 8) + string(rune('a'+g.i%26)) + string(rune('a'+g.i/26))
		_ = binary.Write(&b, binary.LittleEndian, uint64(len(key)))
		b.WriteString(key)
		_ = binary.Write(&b, binary.LittleEndian, uint32(tString))
		_ = binary.Write(&b, binary.LittleEndian, uint64(g.size))
		b.Write(bytes.Repeat([]byte{'A'}, g.size))
		g.cur = b.Bytes()
		g.i++
	}
	k := copy(p, g.cur)
	g.cur = g.cur[k:]
	if len(g.cur) == 0 && g.i == g.n && g.atEnd != nil {
		g.atEnd()
		g.atEnd = nil
	}
	return k, nil
}

// FILES-6. The GGUF reader keeps every metadata string of up to 4 MiB in
// memory until the file is read, whatever its key, though it uses six of
// them. 65,536 entries are allowed: a file can make it hold 256 GiB. Here:
// 48 strings of 4 MiB.
func TestSecurityReview_FILES_GGUFKeepsEveryString(t *testing.T) {
	const n, size = 48, ggufMaxKeepStr
	var before, at runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	g := &reviewFilesGGUF{n: n, size: size, atEnd: func() {
		runtime.GC()
		runtime.ReadMemStats(&at)
	}}
	g.head.WriteString("GGUF")
	_ = binary.Write(&g.head, binary.LittleEndian, uint32(3))
	_ = binary.Write(&g.head, binary.LittleEndian, uint64(0))
	_ = binary.Write(&g.head, binary.LittleEndian, uint64(n))
	if _, err := parseGGUF(g); err != nil {
		t.Fatal(err)
	}
	held := int64(at.HeapAlloc) - int64(before.HeapAlloc)
	if held > 32<<20 {
		t.Fatalf("the reader held %d MiB for a file with %d MiB of metadata strings it does not use", held>>20, n*size>>20)
	}
}

// Found sound: one ModelID, one byte string, one meaning. Every way to
// write the same manifest differently, or to hide a second meaning in it,
// is refused by Decode.
func TestSecurityReview_FILES_OnlyTheCanonicalBytesDecode(t *testing.T) {
	canon, id, err := sample().Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeExpect(canon, id); err != nil {
		t.Fatal(err)
	}
	rep := func(old, new string) []byte {
		if !bytes.Contains(canon, []byte(old)) {
			t.Fatalf("the sample has no %s", old)
		}
		return bytes.Replace(canon, []byte(old), []byte(new), 1)
	}
	cases := map[string][]byte{
		"trailing newline":             append(append([]byte(nil), canon...), '\n'),
		"trailing second value":        append(append([]byte(nil), canon...), canon...),
		"trailing NUL":                 append(append([]byte(nil), canon...), 0),
		"leading byte order mark":      append([]byte("\xef\xbb\xbf"), canon...),
		"duplicate key, same value":    rep(`"version":1`, `"version":1,"version":1`),
		"duplicate key, other value":   rep(`"name":"example-7b-q4"`, `"name":"evil","name":"example-7b-q4"`),
		"duplicate key in a file":      rep(`"size":4096`, `"size":1,"size":4096`),
		"field name in capitals":       rep(`"name":`, `"Name":`),
		"field name with an escape":    rep(`"name":`, `"n\u0061me":`),
		"escaped letter in a value":    rep(`"example-7b-q4"`, `"\u0065xample-7b-q4"`),
		"escaped slash":                rep(`example/example`, `example\/example`),
		"number with a fraction":       rep(`"size":4096`, `"size":4096.0`),
		"number with an exponent":      rep(`"size":4096`, `"size":4096e0`),
		"number with a leading zero":   rep(`"size":4096`, `"size":04096`),
		"negative zero":                rep(`"version":1`, `"version":1,"context_length":-0`),
		"number as a string":           rep(`"size":4096`, `"size":"4096"`),
		"number above 2^53":            rep(`"size":4096`, `"size":9007199254740993`),
		"explicit empty field":         rep(`"version":1`, `"quantization_":"","version":1`),
		"explicit null":                rep(`"version":1`, `"base_model":null,"version":1`),
		"empty base_model":             rep(`"architecture":`, `"base_model":"","architecture":`),
		"unknown field":                rep(`"version":1`, `"version":1,"x":1`),
		"unknown field in a file":      rep(`"size":4096`, `"size":4096,"x":1`),
		"keys out of order":            append([]byte(`{"version":1,`), rep(`,"version":1}`, `}`)[1:]...),
		"lone surrogate":               rep(`"example-7b-q4"`, `"example\ud800"`),
		"not UTF-8":                    rep(`"example-7b-q4"`, "\"example\xff\""),
		"raw control character":        rep(`"example-7b-q4"`, "\"example\x01\""),
		"escaped control character":    rep(`"example-7b-q4"`, `"example\u0001"`),
		"right-to-left override":       rep(`"example-7b-q4"`, "\"example\u202e\""),
		"files is null":                rep(`"version":1`, `"version":1`)[:0],
		"an array around it":           append(append([]byte("["), canon...), ']'),
		"path with ..":                 rep(`"path":"example-7b-q4.gguf"`, `"path":"../example-7b-q4.gguf"`),
		"absolute path":                rep(`"path":"example-7b-q4.gguf"`, `"path":"/tmp/x.gguf"`),
		"path with a backslash":        rep(`"path":"example-7b-q4.gguf"`, `"path":"..\\x.gguf"`),
		"path with NUL":                rep(`"path":"example-7b-q4.gguf"`, `"path":"x\u0000.gguf"`),
		"path with a drive":            rep(`"path":"example-7b-q4.gguf"`, `"path":"C:x.gguf"`),
		"pickle file .bin":             rep(`"path":"example-7b-q4.gguf"`, `"path":"pytorch_model.bin"`),
		"pickle file .pt":              rep(`"path":"example-7b-q4.gguf"`, `"path":"model.pt"`),
		"pickle file .ckpt":            rep(`"path":"example-7b-q4.gguf"`, `"path":"model.ckpt"`),
		"pickle file .pth in capitals": rep(`"path":"example-7b-q4.gguf"`, `"path":"model.PTH"`),
		"file inside .pieces":          rep(`"path":"example-7b-q4.gguf"`, `"path":".pieces/0"`),
		"a part file":                  rep(`"path":"example-7b-q4.gguf"`, `"path":"example-7b-q4.gguf.part"`),
		"negative size":                rep(`"size":4096`, `"size":-1`),
		"size above 1 TiB":             rep(`"size":4096`, `"size":1099511627777`),
		"other piece size":             rep(`"piece_size":4194304`, `"piece_size":1`),
		"hash in capitals":             rep(`ad7facb2`, `AD7FACB2`),
		"short hash":                   rep(`ad7facb2`, `ad7facb`),
	}
	for name, doc := range cases {
		if len(doc) == 0 {
			continue
		}
		if m, _, err := Decode(doc); err == nil {
			t.Errorf("%s: decoded as %+v", name, m)
		}
	}
	// Deep nesting and many keys end with an error, in bounded time.
	start := time.Now()
	for _, doc := range [][]byte{
		bytes.Repeat([]byte("["), MaxManifestBytes),
		bytes.Repeat([]byte(`{"a":`), MaxManifestBytes/5),
		append(bytes.Repeat([]byte("["), 9000), bytes.Repeat([]byte("]"), 9000)...),
	} {
		if _, _, err := Decode(doc); err == nil {
			t.Error("a deeply nested document decoded")
		}
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("deeply nested documents took %v", d)
	}
}

// Found sound: 1,024 files of 1 TiB each, sizes that overflow when added,
// and more files than allowed are refused by Validate.
func TestSecurityReview_FILES_SizesAndCounts(t *testing.T) {
	m := sample()
	f := m.Files[0]
	m.Files = nil
	for i := 0; i < MaxFiles; i++ {
		g := f
		g.Path = "f" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + string(rune('a'+i/26%26)) + string(rune('a'+i/676)) + ".gguf"
		g.Size = MaxTotalSize
		m.Files = append(m.Files, g)
	}
	if err := m.Validate(); err == nil {
		t.Fatal("1,024 files of 1 TiB are valid")
	}
	for i := range m.Files {
		m.Files[i].Size = 1<<63 - 1
	}
	if err := m.Validate(); err == nil {
		t.Fatal("sizes that overflow are valid")
	}
	for i := range m.Files {
		m.Files[i].Size = 1
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("1,024 small files: %v", err)
	}
	m.Files = append(m.Files, File{Path: "one-more.gguf", Size: 1, SHA256: f.SHA256, PiecesRoot: f.PiecesRoot})
	if err := m.Validate(); err == nil {
		t.Fatal("1,025 files are valid")
	}
	if got := NumPieces(MaxTotalSize) * 32; got > MaxPieceTable {
		t.Fatalf("the piece table of the largest file (%d bytes) is above MaxPieceTable", got)
	}
}

// Found sound: counts and lengths in a GGUF file that the file does not
// back up end with an error and little memory.
func TestSecurityReview_FILES_GGUFLengthsWithoutData(t *testing.T) {
	le := binary.LittleEndian
	head := func(tensors, kvs uint64) *bytes.Buffer {
		var b bytes.Buffer
		b.WriteString("GGUF")
		_ = binary.Write(&b, le, uint32(3))
		_ = binary.Write(&b, le, tensors)
		_ = binary.Write(&b, le, kvs)
		return &b
	}
	key := func(b *bytes.Buffer, t uint32) {
		_ = binary.Write(b, le, uint64(1))
		b.WriteString("k")
		_ = binary.Write(b, le, t)
	}
	cases := map[string]*bytes.Buffer{}
	cases["2^64-1 entries"] = head(0, 1<<64-1)
	cases["2^64-1 tensors"] = head(1<<64-1, 0)
	cases["most entries allowed, none there"] = head(0, ggufMaxKVs)
	cases["most tensors allowed, none there"] = head(ggufMaxTensors, 0)
	b := head(0, 1)
	_ = binary.Write(b, le, uint64(1<<63))
	cases["key of 2^63 bytes"] = b
	b = head(0, 1)
	key(b, tString)
	_ = binary.Write(b, le, uint64(1<<32))
	cases["string of 2^32 bytes"] = b
	b = head(0, 1)
	key(b, tString)
	_ = binary.Write(b, le, uint64(ggufMaxKeepStr))
	cases["string of 4 MiB, not there"] = b
	b = head(0, 1)
	key(b, tArray)
	_ = binary.Write(b, le, uint32(tU64))
	_ = binary.Write(b, le, uint64(ggufMaxArrayLen))
	cases["array of 2^26 numbers, not there"] = b
	b = head(0, 1)
	key(b, tArray)
	_ = binary.Write(b, le, uint32(tU64))
	_ = binary.Write(b, le, uint64(1<<63))
	cases["array of 2^63 numbers"] = b
	b = head(0, 1)
	key(b, tArray)
	for i := 0; i < 6; i++ {
		_ = binary.Write(b, le, uint32(tArray))
		_ = binary.Write(b, le, uint64(1))
	}
	cases["arrays in arrays"] = b
	b = head(0, 1)
	key(b, 99)
	cases["unknown type"] = b
	b = head(1, 0)
	_ = binary.Write(b, le, uint64(0))
	_ = binary.Write(b, le, uint32(1<<31))
	cases["tensor with 2^31 dimensions"] = b
	b = head(1, 0)
	_ = binary.Write(b, le, uint64(0))
	_ = binary.Write(b, le, uint32(2))
	_ = binary.Write(b, le, uint64(1<<62))
	_ = binary.Write(b, le, uint64(1<<62))
	cases["tensor size overflow"] = b

	for name, doc := range cases {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		_, err := parseGGUF(bytes.NewReader(doc.Bytes()))
		runtime.ReadMemStats(&after)
		if err == nil {
			t.Errorf("%s: parsed without an error", name)
		}
		if got := after.TotalAlloc - before.TotalAlloc; got > 8<<20 {
			t.Errorf("%s: %d bytes allocated for a file of %d bytes", name, got, doc.Len())
		}
		if d := time.Since(start); d > 2*time.Second {
			t.Errorf("%s: took %v", name, d)
		}
	}
}

// ---------- from security_review_fuzz_test.go ----------

// Security review of 2026-12-28: fuzz targets, no finding.

// FuzzSecurityReviewCleanText: what CleanText returns is valid UTF-8, has
// none of the characters it is there to remove, and is not longer than
// asked.
func FuzzSecurityReviewCleanText(f *testing.F) {
	f.Add("name\x1b[31m\u202e\r\n", 8)
	f.Add("\xff\xfe\u2066a", 3)
	f.Fuzz(func(t *testing.T, s string, max int) {
		if max < 0 || max > 1<<16 {
			return
		}
		out := CleanText(s, max)
		if len(out) > max || !utf8.ValidString(out) || strings.ContainsFunc(out, IsUnsafeRune) {
			t.Fatalf("CleanText(%q, %d) = %q", s, max, out)
		}
	})
}

// FuzzSecurityReviewValidatePath: a path that passes stays below the
// folder it is joined to, on every system.
func FuzzSecurityReviewValidatePath(f *testing.F) {
	f.Add("model.gguf")
	f.Add("../x.gguf")
	f.Add("a/./b.gguf")
	f.Add("a\\..\\b.gguf")
	f.Add("C:x.gguf")
	f.Add("a//b.gguf")
	f.Fuzz(func(t *testing.T, p string) {
		if ValidatePath(p) != nil {
			return
		}
		if path.IsAbs(p) || path.Clean(p) != p || strings.HasPrefix(path.Clean("/root/"+p), "/root/") == false ||
			strings.ContainsAny(p, "\\:\x00") {
			t.Fatalf("an unsafe path passed: %q", p)
		}
		// The stricter rule (finding S32, decision D6): valid UTF-8 and
		// nothing outside the plain set.
		if !utf8.ValidString(p) || strings.ContainsFunc(p, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-+/", r))
		}) {
			t.Fatalf("a path with a character outside the plain set passed: %q", p)
		}
		for _, seg := range strings.Split(p, "/") {
			if seg == "" || seg == "." || seg == ".." {
				t.Fatalf("an unsafe segment passed: %q", p)
			}
		}
	})
}
