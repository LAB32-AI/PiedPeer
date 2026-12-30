package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"testing"
)

// fixFilesGGUF builds a GGUF head from entries written by the caller.
func fixFilesGGUF(kvs int, body func(str func(string), u32 func(uint32))) []byte {
	var b bytes.Buffer
	le := binary.LittleEndian
	b.WriteString("GGUF")
	_ = binary.Write(&b, le, uint32(3))
	_ = binary.Write(&b, le, uint64(0))
	_ = binary.Write(&b, le, uint64(kvs))
	body(func(s string) {
		_ = binary.Write(&b, le, uint64(len(s)))
		b.WriteString(s)
	}, func(v uint32) { _ = binary.Write(&b, le, v) })
	return b.Bytes()
}

// The reader keeps the values it uses and no others (finding S33), in any
// order of the keys: the context length may stand before the architecture,
// and a chat template longer than the longest kept string is still hashed.
func TestGGUFKeepsWhatItUses(t *testing.T) {
	tpl := strings.Repeat("{{ m }}", ggufMaxKeepStr/7+10)
	doc := fixFilesGGUF(8, func(str func(string), u32 func(uint32)) {
		str("other.context_length")
		u32(tU32)
		u32(7)
		str("testarch.context_length")
		u32(tU32)
		u32(2048)
		str("general.unused")
		u32(tString)
		str("not kept")
		str(ggufKeyChatTemplate)
		u32(tString)
		str(tpl)
		str("general.architecture")
		u32(tString)
		str("testarch")
		str("general.name")
		u32(tString)
		str("A Name")
		str("general.license")
		u32(tString)
		str("mit")
		str(ggufKeyFileType)
		u32(tU32)
		u32(15)
	})
	info, err := parseGGUF(bytes.NewReader(doc))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(tpl))
	if info.Architecture != "testarch" || info.Name != "A Name" || info.License != "mit" ||
		info.ContextLength != 2048 || info.Quantization != "Q4_K_M" ||
		info.ChatTemplateSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("read %+v", *info)
	}
}

// A length that would be negative as an int64 is an error, not a skip of
// nothing.
func TestGGUFSkipRefusesHugeLength(t *testing.T) {
	g := &ggufReader{}
	if err := g.skip(1 << 63); err == nil {
		t.Fatal("a skip of 2^63 bytes was taken")
	}
}

// A file with the one chat template keeps the hash of that template. A
// file that also has named templates gets one hash over all of them,
// whatever their order in the file; a template that is not text, or is
// there twice, is refused.
func TestGGUFEveryChatTemplateIsHashed(t *testing.T) {
	type kv struct {
		key string
		typ uint32
		val string
	}
	read := func(kvs ...kv) (*GGUFInfo, error) {
		doc := fixFilesGGUF(len(kvs), func(str func(string), u32 func(uint32)) {
			for _, e := range kvs {
				str(e.key)
				u32(e.typ)
				if e.typ == tString {
					str(e.val)
				} else {
					u32(1)
				}
			}
		})
		return parseGGUF(bytes.NewReader(doc))
	}
	main := kv{ggufKeyChatTemplate, tString, "{{ messages }}"}
	tool := kv{ggufKeyChatTemplate + ".tool_use", tString, "{{ tools }}"}
	rag := kv{ggufKeyChatTemplate + ".rag", tString, "{{ documents }}"}
	one, err := read(main)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(main.val))
	if one.ChatTemplateSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("one template: the hash is %s", one.ChatTemplateSHA256)
	}
	if other, err := read(kv{"tokenizer.chat_templates", tString, "x"}, main, kv{"tokenizer.chat_template_x", tU32, ""}); err != nil || other.ChatTemplateSHA256 != one.ChatTemplateSHA256 {
		t.Fatalf("keys that only look alike changed the hash: %v", err)
	}
	two, err := read(main, tool)
	if err != nil {
		t.Fatal(err)
	}
	three, err := read(main, tool, rag)
	if err != nil {
		t.Fatal(err)
	}
	swapped, err := read(rag, tool, main)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := read(main, kv{tool.key, tString, "{{ tools }} and more"})
	if err != nil {
		t.Fatal(err)
	}
	only, err := read(tool)
	if err != nil {
		t.Fatal(err)
	}
	hashes := map[string]bool{"": true}
	for name, h := range map[string]string{"one": one.ChatTemplateSHA256, "two": two.ChatTemplateSHA256, "three": three.ChatTemplateSHA256,
		"changed": changed.ChatTemplateSHA256, "only named": only.ChatTemplateSHA256} {
		if hashes[h] || !ValidID(h) {
			t.Errorf("%s: the hash %q is empty or the same as another file's", name, h)
		}
		hashes[h] = true
	}
	if swapped.ChatTemplateSHA256 != three.ChatTemplateSHA256 {
		t.Error("the order of the templates in the file changed the hash")
	}
	if _, err := read(kv{ggufKeyChatTemplate, tU32, ""}); err == nil {
		t.Error("a chat template that is a number was read")
	}
	if _, err := read(main, kv{tool.key, tU32, ""}); err == nil {
		t.Error("a named chat template that is a number was read")
	}
	if _, err := read(main, main); err == nil {
		t.Error("a chat template that is there twice was read")
	}
}

// split.count is read at any width.
func TestGGUFSplitCount(t *testing.T) {
	for _, typ := range []uint32{tU8, tU16, tU32, tU64} {
		doc := fixFilesGGUF(1, func(str func(string), u32 func(uint32)) {
			str(ggufKeySplitCount)
			u32(typ)
		})
		doc = append(doc, 3, 0, 0, 0, 0, 0, 0, 0)
		info, err := parseGGUF(bytes.NewReader(doc[:len(doc)-8+int(scalarSize(typ))]))
		if err != nil || info.SplitCount != 3 {
			t.Fatalf("type %d: %v %+v", typ, err, info)
		}
	}
	doc := fixFilesGGUF(1, func(str func(string), u32 func(uint32)) {
		str(ggufKeySplitCount)
		u32(tString)
		str("3")
	})
	if _, err := parseGGUF(bytes.NewReader(doc)); err == nil {
		t.Error("a split count that is text was read")
	}
}

// File paths are made of a plain set of characters only (findings S28 and
// S32, ADR 0003 note of 2026-12-28).
func TestValidatePathPlainCharactersOnly(t *testing.T) {
	for _, p := range []string{"my model.gguf", "modèl.gguf", "\u017f.gguf", "m(1).gguf", "m,1.gguf", "m#1.gguf", "m@1.gguf",
		"m~1.gguf", "m'1.gguf", "m=1.gguf", "m%201.gguf", "m&1.gguf", "m[1].gguf", "m\u00a0.gguf", "m\u200b.gguf", "ｍ.gguf"} {
		if err := ValidatePath(p); err == nil {
			t.Errorf("the path %q passed", p)
		}
	}
	for _, p := range []string{"SmolLM2-135M-Instruct-Q4_K_M.gguf", "a+b/c_d-e.1.gguf"} {
		if err := ValidatePath(p); err != nil {
			t.Errorf("the path %q: %v", p, err)
		}
	}
}
