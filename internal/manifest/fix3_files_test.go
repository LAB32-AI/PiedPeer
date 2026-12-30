package manifest

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// The numbers the engine's memory limit is made from (finding R2-FILES-4)
// are those of the file's own architecture, wherever they stand: a key of
// another name with the same ending is not taken.
func TestFix3Files_GGUFDimensionsAreTheArchitecturesOwn(t *testing.T) {
	doc := fixFilesGGUF(9, func(str func(string), u32 func(uint32)) {
		num := func(key string, v uint32) { str(key); u32(tU32); u32(v) }
		num("other.block_count", 1<<30)
		num("testarch.block_count", 30)
		num("other.embedding_length", 1<<30)
		str("general.architecture")
		u32(tString)
		str("testarch")
		num("testarch.embedding_length", 576)
		num("other.attention.head_count_kv", 1)
		num("testarch.attention.head_count", 9)
		num("testarch.attention.head_count_kv", 3)
		num("testarch.context_length", 8192)
	})
	info, err := parseGGUF(bytes.NewReader(doc))
	if err != nil {
		t.Fatal(err)
	}
	if info.BlockCount != 30 || info.EmbeddingLength != 576 || info.HeadCount != 9 || info.HeadCountKV != 3 || info.ContextLength != 8192 {
		t.Fatalf("%+v", *info)
	}
	// A file that does not say: 0, not another architecture's number.
	doc = fixFilesGGUF(2, func(str func(string), u32 func(uint32)) {
		str("other.block_count")
		u32(tU32)
		u32(12)
		str("general.architecture")
		u32(tString)
		str("testarch")
	})
	if info, err = parseGGUF(bytes.NewReader(doc)); err != nil || info.BlockCount != 0 || info.EmbeddingLength != 0 {
		t.Fatalf("%+v, %v", info, err)
	}
}

func TestFix3Files_RealGGUFDimensions(t *testing.T) {
	p := os.Getenv("PIEDPEER_TEST_GGUF")
	if p == "" || !strings.Contains(p, "SmolLM2-135M") {
		t.Skip("PIEDPEER_TEST_GGUF is not the SmolLM2-135M model; the numbers are that model's")
	}
	info, err := ReadGGUF(p)
	if err != nil {
		t.Fatal(err)
	}
	if info.BlockCount != 30 || info.EmbeddingLength != 576 || info.HeadCount != 9 || info.HeadCountKV != 3 {
		t.Fatalf("%+v", *info)
	}
}
