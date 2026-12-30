package manifest

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// fix2FilesCtxDoc is a GGUF head with `junk` keys that end in
// ".context_length" before the one of the architecture; the architecture
// stands first or last.
func fix2FilesCtxDoc(junk int, archFirst bool) []byte {
	return fixFilesGGUF(junk+2, func(str func(string), u32 func(uint32)) {
		arch := func() {
			str("general.architecture")
			u32(tString)
			str("testarch")
		}
		if archFirst {
			arch()
		}
		for i := 0; i < junk; i++ {
			str(fmt.Sprintf("x%d.context_length", i))
			u32(tU32)
			u32(7)
		}
		str("testarch.context_length")
		u32(tU32)
		u32(2048)
		if !archFirst {
			arch()
		}
	})
}

// The context length is the value of "<architecture>.context_length",
// however many other keys with that ending the file has and wherever the
// architecture stands. Before, only the first 8 such keys were kept: with
// more of them before the real one the reader said 0, a manifest that said
// 0 matched the file, and the engine used the real value.
func TestGGUFContextLengthOfTheArchitecture(t *testing.T) {
	for _, junk := range []int{0, 8, 9, 500} {
		for _, first := range []bool{true, false} {
			info, err := parseGGUF(bytes.NewReader(fix2FilesCtxDoc(junk, first)))
			if err != nil {
				t.Fatalf("%d other keys, architecture first %v: %v", junk, first, err)
			}
			if info.ContextLength != 2048 {
				t.Errorf("%d other keys, architecture first %v: context length %d, want 2048", junk, first, info.ContextLength)
			}
		}
	}
	// The architecture named twice has no single meaning (an engine
	// refuses the file as well).
	doc := fixFilesGGUF(2, func(str func(string), u32 func(uint32)) {
		for _, a := range []string{"one", "two"} {
			str("general.architecture")
			u32(tString)
			str(a)
		}
	})
	if _, err := parseGGUF(bytes.NewReader(doc)); err == nil || !strings.Contains(err.Error(), "twice") {
		t.Fatalf("a file that names its architecture twice: %v", err)
	}
}
