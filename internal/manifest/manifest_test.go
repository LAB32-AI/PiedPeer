package manifest

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

func TestCanonicalizeVectors(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"sorts keys", `{"b":1,"a":2}`, `{"a":2,"b":1}`},
		{"removes whitespace", "{ \"a\" : [ 1 , 2 ] }", `{"a":[1,2]}`},
		{"nested", `{"z":{"y":true,"x":null},"a":[{"c":1,"b":2}]}`, `{"a":[{"b":2,"c":1}],"z":{"x":null,"y":true}}`},
		// RFC 8785 §3.2.3: keys sort by UTF-16 code units, so U+10000
		// (surrogates D800 DC00) sorts before U+FFFF.
		{"utf16 order", "{\"\uffff\":1,\"\U00010000\":2}", "{\"\U00010000\":2,\"\uffff\":1}"},
		// RFC 8785 §3.2.2.2: minimal escapes, lowercase hex for other controls,
		// no escaping of '/', non-ASCII written literally.
		{"string escapes", `{"s":"\u0001\n\"\\\/\u00e9\u20ac"}`, "{\"s\":\"\\u0001\\n\\\"\\\\/é€\"}"},
		{"negative and zero", `[0,-0,-5,9007199254740991]`, `[0,0,-5,9007199254740991]`},
	}
	for _, c := range cases {
		got, err := Canonicalize([]byte(c.in))
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if string(got) != c.want {
			t.Errorf("%s:\n got  %s\n want %s", c.name, got, c.want)
		}
		again, _ := Canonicalize(got)
		if !bytes.Equal(again, got) {
			t.Errorf("%s: not idempotent", c.name)
		}
	}
}

func TestCanonicalizeRejects(t *testing.T) {
	for _, in := range []string{
		`{"a":1.5}`, `{"a":1e3}`, `{"a":9007199254740992}`, // not safe integers
		`{"a":1,"a":2}`, // duplicate key
		`{"a":1} x`,     // trailing data
		`{"a":`,         // truncated
		"{\"a\":\"\xff\"}",
	} {
		if _, err := Canonicalize([]byte(in)); err == nil {
			t.Errorf("accepted %q", in)
		}
	}
}

func sample() *Manifest {
	return &Manifest{
		Version: 1, Name: "example-7b-q4", Format: "gguf", PieceSize: PieceSize,
		Files: []File{{Path: "example-7b-q4.gguf", Size: 4096,
			SHA256:     "ad7facb2586fc6e966c004d7d1d16b024f5805ff7cb47c7a85dabd8b48892ca7",
			PiecesRoot: "5a2c1e3f0d4b6a79887766554433221100ffeeddccbbaa998877665544332211"}},
		Architecture: "llama", ParameterCount: 7000000000, Quantization: "Q4_K_M", ContextLength: 8192,
		License: License{ID: "apache-2.0", Redistribution: RedistAllowed},
		Origin:  &Origin{Type: "huggingface", Repo: "example/example-7b-GGUF", Revision: "0123456789abcdef0123456789abcdef01234567"},
	}
}

// The published test vector: docs/PROTOCOL.md points to these two files.
// Another implementation must produce the same bytes and the same ModelID.
func TestModelIDTestVector(t *testing.T) {
	canon, id, err := sample().Encode()
	if err != nil {
		t.Fatal(err)
	}
	const wantFile, idFile = "testdata/vector1.manifest.json", "testdata/vector1.modelid"
	if os.Getenv("UPDATE_VECTORS") != "" {
		_ = os.WriteFile(wantFile, canon, 0o644)
		_ = os.WriteFile(idFile, []byte(id+"\n"), 0o644)
	}
	want, err := os.ReadFile(wantFile)
	if err != nil {
		t.Fatal(err)
	}
	wantID, _ := os.ReadFile(idFile)
	if !bytes.Equal(canon, want) {
		t.Fatalf("canonical bytes changed:\n got  %s\n want %s", canon, want)
	}
	if string(id) != strings.TrimSpace(string(wantID)) {
		t.Fatalf("ModelID changed: got %s want %s", id, wantID)
	}
	m, id2, err := Decode(canon)
	if err != nil || id2 != id || m.Name != "example-7b-q4" {
		t.Fatalf("round trip: %v", err)
	}
}

func TestQuantizationsAreDifferentModels(t *testing.T) {
	a, b := sample(), sample()
	b.Quantization = "Q8_0"
	_, ida, _ := a.Encode()
	_, idb, _ := b.Encode()
	if ida == idb {
		t.Fatal("two quantizations share one ModelID")
	}
}

func TestDecodeRejects(t *testing.T) {
	canon, id, _ := sample().Encode()
	if _, err := DecodeExpect(canon, "0000000000000000000000000000000000000000000000000000000000000000"); err == nil {
		t.Fatal("accepted a manifest under the wrong ModelID")
	}
	if _, err := DecodeExpect(canon, id); err != nil {
		t.Fatal(err)
	}
	notCanon := append([]byte(" "), canon...)
	if _, _, err := Decode(notCanon); err == nil {
		t.Fatal("accepted non-canonical bytes")
	}
	extra := bytes.Replace(canon, []byte(`"version":1`), []byte(`"version":1,"x_run_this":"rm -rf"`), 1)
	extra, _ = Canonicalize(extra)
	if _, _, err := Decode(extra); err == nil {
		t.Fatal("accepted an unknown field")
	}
	if _, _, err := Decode(bytes.Repeat([]byte("a"), MaxManifestBytes+1)); err == nil {
		t.Fatal("accepted an oversized manifest")
	}
}

func TestValidatePathTable(t *testing.T) {
	bad := []string{
		"", "/etc/passwd.gguf", "../x.gguf", "a/../../x.gguf", "a/./x.gguf", "a//x.gguf",
		`a\x.gguf`, "C:/x.gguf", "x.gguf ", "dir./x.gguf", " x.gguf",
		"con.gguf", "sub/NUL.gguf", "COM1.gguf", "lpt9.safetensors",
		"model.bin", "model.pt", "model.ckpt", "model.pkl", "model.pth", "model", "run.sh", "x.gguf\x00",
		"a\nb.gguf", strings.Repeat("a", 260) + ".gguf",
	}
	for _, p := range bad {
		if err := ValidatePath(p); err == nil {
			t.Errorf("accepted unsafe path %q", p)
		}
	}
	for _, p := range []string{"model.gguf", "sub/dir/model-00001-of-00002.gguf", "weights.safetensors", "config.json", "README.md", "Model.GGUF"} {
		if err := ValidatePath(p); err != nil {
			t.Errorf("rejected good path %q: %v", p, err)
		}
	}
}

func TestValidateStructure(t *testing.T) {
	mut := func(f func(*Manifest)) error {
		m := sample()
		f(m)
		return m.Validate()
	}
	f2 := func(path string) File { f := sample().Files[0]; f.Path = path; return f }
	cases := map[string]func(*Manifest){
		"case-only duplicate": func(m *Manifest) { m.Files = append(m.Files, f2("EXAMPLE-7b-q4.gguf")) },
		"exact duplicate":     func(m *Manifest) { m.Files = append(m.Files, m.Files[0]) },
		"file is also a dir":  func(m *Manifest) { m.Files = []File{f2("a.gguf"), f2("a.gguf/b.gguf")} },
		"no files":            func(m *Manifest) { m.Files = nil },
		"too many files":      func(m *Manifest) { m.Files = make([]File, MaxFiles+1) },
		"negative size":       func(m *Manifest) { m.Files[0].Size = -1 },
		"huge size":           func(m *Manifest) { m.Files[0].Size = MaxTotalSize + 1 },
		"total too large": func(m *Manifest) {
			a, b := f2("a.gguf"), f2("b.gguf")
			a.Size, b.Size = MaxTotalSize, 1
			m.Files = []File{a, b}
		},
		"bad hash":             func(m *Manifest) { m.Files[0].SHA256 = "XYZ" },
		"uppercase hash":       func(m *Manifest) { m.Files[0].SHA256 = strings.ToUpper(m.Files[0].SHA256) },
		"wrong piece size":     func(m *Manifest) { m.PieceSize = 1 },
		"bad version":          func(m *Manifest) { m.Version = 2 },
		"bad format":           func(m *Manifest) { m.Format = "pickle" },
		"bad redistribution":   func(m *Manifest) { m.License.Redistribution = "maybe" },
		"empty name":           func(m *Manifest) { m.Name = "" },
		"escape codes in name": func(m *Manifest) { m.Name = "x\x1b[2Jy" },
		"newline in license":   func(m *Manifest) { m.License.ID = "mit\nfake: line" },
		"direction override":   func(m *Manifest) { m.Quantization = "Q4\u202e" },
		"control in origin":    func(m *Manifest) { m.Origin.Repo = "a/b\x00" },
	}
	for name, f := range cases {
		if err := mut(f); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := sample().Validate(); err != nil {
		t.Fatal(err)
	}
}

func FuzzDecodeManifest(f *testing.F) {
	canon, _, _ := sample().Encode()
	f.Add(canon)
	f.Add([]byte(`{"version":1}`))
	f.Add([]byte(`[]`))
	f.Fuzz(func(t *testing.T, data []byte) {
		m, id, err := Decode(data)
		if err != nil {
			return
		}
		// Anything accepted must re-encode to the same bytes and ID.
		again, id2, err := m.Encode()
		if err != nil || id2 != id || !bytes.Equal(again, data) {
			t.Fatalf("accepted manifest does not round-trip: %v", err)
		}
	})
}

func FuzzParseGGUF(f *testing.F) {
	f.Add([]byte("GGUF\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"))
	f.Add([]byte("GGUF\x03\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\xff\xff\xff\xff\xff\xff\xff\xff"))
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = parseGGUF(bytes.NewReader(data)) // must not panic or allocate without bound
	})
}

func TestCleanText(t *testing.T) {
	cases := map[string]string{
		"plain name":               "plain name",
		"esc\x1b[31mred\x1b[0m":    "esc[31mred[0m",
		"bell\x07 nul\x00 del\x7f": "bell nul del",
		"c1\u009b31m":              "c131m",
		"rtl\u202egnp.exe":         "rtlgnp.exe",
		"line1\nline2\rline3\ttab": "line1line2line3tab",
		"ok: é 日本語 🙂":              "ok: é 日本語 🙂",
		"bad utf8 \xff\xfe end":    "bad utf8  end",
	}
	for in, want := range cases {
		if got := CleanText(in, 100); got != want {
			t.Errorf("CleanText(%q) = %q, want %q", in, got, want)
		}
	}
	if got := CleanText("日本語日本語", 7); got != "日本" {
		t.Errorf("cut in the middle of a character: %q", got)
	}
}
