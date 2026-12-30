package manifest

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
)

// GGUFInfo is the small part of GGUF metadata that goes into a manifest.
// The file is untrusted input: every length is bounded before allocation.
type GGUFInfo struct {
	Architecture   string
	Name           string
	FileType       uint32
	Quantization   string
	ContextLength  int64
	ParameterCount int64
	// ChatTemplateSHA256 is the hash of the chat template if the file has
	// that one template only, and one hash over all of them, in the order
	// of their keys, if it also has named ones ("tokenizer.chat_template.
	// <name>"): an engine may use any of them.
	ChatTemplateSHA256 string
	License            string
	BaseModel          string
	// SplitCount is the file's "split.count": above 1 the file is one
	// part of a model that is spread over several files.
	SplitCount uint64
	// What an engine's memory for the context depends on, each the value
	// of "<architecture>.<key>" and 0 if the file does not say: the number
	// of layers, the width, and the numbers of attention heads.
	BlockCount, EmbeddingLength, HeadCount, HeadCountKV uint64
}

// ggufDimSuffixes are the endings of the keys whose number is taken when
// the key is "<architecture>" and the ending.
var ggufDimSuffixes = []string{ggufCtxSuffix, ".block_count", ".embedding_length", ".attention.head_count", ".attention.head_count_kv"}

func ggufDimSuffix(key string) string {
	for _, s := range ggufDimSuffixes {
		if strings.HasSuffix(key, s) {
			return s
		}
	}
	return ""
}

const (
	ggufMaxKVs       = 1 << 16
	ggufMaxTensors   = 1 << 20
	ggufMaxKeyLen    = 1 << 10
	ggufMaxKeepStr   = 4 << 20 // longest string we keep in memory
	ggufMaxArrayLen  = 1 << 26
	ggufMaxTemplates = 32 // chat templates in one file
)

// ggufKeepStr are the only keys whose text value is kept. The chat template
// is hashed while it is read; every other text value is skipped.
var ggufKeepStr = map[string]bool{
	"general.architecture":          true,
	"general.name":                  true,
	"general.license":               true,
	"general.base_model.0.repo_url": true,
	"general.base_model.0.name":     true,
}

const (
	ggufKeyFileType     = "general.file_type"
	ggufKeyChatTemplate = "tokenizer.chat_template"
	ggufCtxSuffix       = ".context_length"
	ggufKeySplitCount   = "split.count"
)

// GGUF value type IDs, from the spec (ggml/docs/gguf.md).
const (
	tU8 = iota
	tI8
	tU16
	tI16
	tU32
	tI32
	tF32
	tBool
	tString
	tArray
	tU64
	tI64
	tF64
)

var fileTypeNames = map[uint32]string{
	0: "F32", 1: "F16", 2: "Q4_0", 3: "Q4_1", 7: "Q8_0", 8: "Q5_0", 9: "Q5_1",
	10: "Q2_K", 11: "Q3_K_S", 12: "Q3_K_M", 13: "Q3_K_L", 14: "Q4_K_S", 15: "Q4_K_M",
	16: "Q5_K_S", 17: "Q5_K_M", 18: "Q6_K", 19: "IQ2_XXS", 20: "IQ2_XS", 21: "Q2_K_S",
	22: "IQ3_XS", 23: "IQ3_XXS", 24: "IQ1_S", 25: "IQ4_NL", 26: "IQ3_S", 27: "IQ3_M",
	28: "IQ2_S", 29: "IQ2_M", 30: "IQ4_XS", 31: "IQ1_M", 32: "BF16",
}

type ggufReader struct {
	r *bufio.Reader
}

func (g *ggufReader) u32() (uint32, error) {
	var b [4]byte
	if _, err := io.ReadFull(g.r, b[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b[:]), nil
}

func (g *ggufReader) u64() (uint64, error) {
	var b [8]byte
	if _, err := io.ReadFull(g.r, b[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b[:]), nil
}

func (g *ggufReader) skip(n uint64) error {
	if n > 1<<62 {
		// As an int64 it would be negative, and nothing would be skipped.
		return errors.New("gguf: length too large")
	}
	_, err := io.CopyN(io.Discard, g.r, int64(n))
	return err
}

// str reads a GGUF string. Strings longer than max are skipped and returned
// as "" with keep=false.
func (g *ggufReader) str(max uint64) (s string, keep bool, err error) {
	n, err := g.u64()
	if err != nil {
		return "", false, err
	}
	if n > 1<<32 {
		return "", false, errors.New("gguf: string too long")
	}
	if n > max {
		return "", false, g.skip(n)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(g.r, b); err != nil {
		return "", false, err
	}
	return string(b), true, nil
}

func scalarSize(t uint32) uint64 {
	switch t {
	case tU8, tI8, tBool:
		return 1
	case tU16, tI16:
		return 2
	case tU32, tI32, tF32:
		return 4
	case tU64, tI64, tF64:
		return 8
	}
	return 0
}

// hashStr reads a GGUF string of any allowed length and returns the
// SHA-256 of its bytes. The string is hashed as it is read, never held.
func (g *ggufReader) hashStr() (sum [sha256.Size]byte, err error) {
	n, err := g.u64()
	if err != nil {
		return sum, err
	}
	if n > 1<<32 {
		return sum, errors.New("gguf: string too long")
	}
	h := sha256.New()
	if _, err := io.CopyN(h, g.r, int64(n)); err != nil {
		return sum, err
	}
	h.Sum(sum[:0])
	return sum, nil
}

// uint reads a whole number of any width.
func (g *ggufReader) uint(t uint32) (uint64, error) {
	var b [8]byte
	sz := scalarSize(t)
	if sz == 0 || t == tF32 || t == tF64 || t == tBool {
		return 0, errors.New("not a whole number")
	}
	if _, err := io.ReadFull(g.r, b[:sz]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b[:]), nil
}

// templatesHash is the value of GGUFInfo.ChatTemplateSHA256.
func templatesHash(tpls map[string][sha256.Size]byte) string {
	if len(tpls) == 0 {
		return ""
	}
	if sum, ok := tpls[ggufKeyChatTemplate]; ok && len(tpls) == 1 {
		return hex.EncodeToString(sum[:])
	}
	keys := make([]string, 0, len(tpls))
	for k := range tpls {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		var n [8]byte
		binary.LittleEndian.PutUint64(n[:], uint64(len(k)))
		h.Write(n[:])
		h.Write([]byte(k))
		sum := tpls[k]
		h.Write(sum[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// value reads one value. Integers come back as uint64; everything else,
// text too, is skipped without being kept and returned as nil.
func (g *ggufReader) value(t uint32, depth int) (any, error) {
	switch t {
	case tString:
		_, _, err := g.str(0)
		return nil, err
	case tArray:
		if depth > 2 {
			return nil, errors.New("gguf: arrays nested too deep")
		}
		et, err := g.u32()
		if err != nil {
			return nil, err
		}
		n, err := g.u64()
		if err != nil {
			return nil, err
		}
		if n > ggufMaxArrayLen {
			return nil, errors.New("gguf: array too long")
		}
		if sz := scalarSize(et); sz > 0 {
			return nil, g.skip(n * sz)
		}
		for i := uint64(0); i < n; i++ {
			if et == tString {
				if _, _, err := g.str(0); err != nil {
					return nil, err
				}
			} else if _, err := g.value(et, depth+1); err != nil {
				return nil, err
			}
		}
		return nil, nil
	case tU32, tI32:
		v, err := g.u32()
		return uint64(v), err
	case tU64, tI64:
		return g.u64()
	}
	sz := scalarSize(t)
	if sz == 0 {
		return nil, fmt.Errorf("gguf: unknown value type %d", t)
	}
	return nil, g.skip(sz)
}

// ReadGGUF parses the header, metadata and tensor list of a GGUF file.
func ReadGGUF(filePath string) (*GGUFInfo, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseGGUF(f)
}

func parseGGUF(r io.Reader) (*GGUFInfo, error) {
	g := &ggufReader{r: bufio.NewReaderSize(r, 1<<20)}
	magic, err := g.u32()
	if err != nil {
		return nil, fmt.Errorf("gguf: %w", err)
	}
	if magic != 0x46554747 { // "GGUF"
		return nil, errors.New("gguf: bad magic, not a GGUF file")
	}
	ver, err := g.u32()
	if err != nil {
		return nil, err
	}
	if ver < 2 || ver > 3 {
		return nil, fmt.Errorf("gguf: unsupported version %d", ver)
	}
	nTensors, err := g.u64()
	if err != nil {
		return nil, err
	}
	nKV, err := g.u64()
	if err != nil {
		return nil, err
	}
	if nKV > ggufMaxKVs || nTensors > ggufMaxTensors {
		return nil, errors.New("gguf: too many metadata entries or tensors")
	}
	info := &GGUFInfo{}
	ints := map[string]uint64{}
	strs := map[string]string{}
	tpls := map[string][sha256.Size]byte{} // chat templates by key
	// The context length is the value of "<architecture>.context_length",
	// and so for the other endings in ggufDimSuffixes.
	// Once the architecture is read, only that key is taken. Keys with
	// such an ending that stand before it are kept by the hash of the key,
	// 40 bytes each, so their number needs no bound of its own
	// (ggufMaxKVs): with a bound, enough of them before the real one made
	// the reader say 0 while an engine used the real value.
	dims := map[string]uint64{}
	dimBefore := map[[sha256.Size]byte]uint64{}
	for i := uint64(0); i < nKV; i++ {
		key, keep, err := g.str(ggufMaxKeyLen)
		if err != nil {
			return nil, fmt.Errorf("gguf: key %d: %w", i, err)
		}
		if !keep {
			return nil, errors.New("gguf: key too long")
		}
		t, err := g.u32()
		if err != nil {
			return nil, err
		}
		// Only what is used below is kept: a file decides how many
		// entries it has and how long they are.
		var v any
		switch {
		case key == ggufKeyChatTemplate || strings.HasPrefix(key, ggufKeyChatTemplate+"."):
			// Every template an engine could take from the file is part
			// of the hash, so none can ride along unseen. One that is
			// not text, or that is there twice, has no single meaning.
			if t != tString {
				return nil, fmt.Errorf("gguf: the chat template %q is not text", key)
			}
			if _, twice := tpls[key]; twice || len(tpls) >= ggufMaxTemplates {
				return nil, fmt.Errorf("gguf: the chat template %q is there twice, or the file has more than %d chat templates", key, ggufMaxTemplates)
			}
			var sum [sha256.Size]byte
			if sum, err = g.hashStr(); err == nil {
				tpls[key] = sum
			}
		case key == ggufKeySplitCount:
			var c uint64
			if c, err = g.uint(t); err != nil {
				err = fmt.Errorf("gguf: %s: %w", ggufKeySplitCount, err)
			}
			info.SplitCount = max(info.SplitCount, c)
		case t == tString && ggufKeepStr[key]:
			if _, twice := strs[key]; twice && key == "general.architecture" {
				return nil, errors.New("gguf: the architecture is named twice")
			}
			var s string
			if s, _, err = g.str(ggufMaxKeepStr); err == nil {
				strs[key] = s
			}
		default:
			v, err = g.value(t, 0)
		}
		if err != nil {
			return nil, fmt.Errorf("gguf: value of %q: %w", key, err)
		}
		if x, ok := v.(uint64); ok {
			arch, known := strs["general.architecture"]
			suffix := ggufDimSuffix(key)
			switch {
			case key == ggufKeyFileType:
				ints[key] = x
			case suffix == "":
			case !known:
				dimBefore[sha256.Sum256([]byte(key))] = x
			case key == arch+suffix:
				dims[suffix] = x
			}
		}
	}
	info.Architecture = strs["general.architecture"]
	info.Name = strs["general.name"]
	info.License = strs["general.license"]
	info.BaseModel = strs["general.base_model.0.repo_url"]
	if info.BaseModel == "" {
		info.BaseModel = strs["general.base_model.0.name"]
	}
	if ft, ok := ints[ggufKeyFileType]; ok {
		info.FileType = uint32(ft)
		info.Quantization = fileTypeNames[uint32(ft)]
		if info.Quantization == "" {
			info.Quantization = fmt.Sprintf("ftype-%d", ft)
		}
	}
	for _, suffix := range ggufDimSuffixes {
		if _, found := dims[suffix]; !found {
			dims[suffix] = dimBefore[sha256.Sum256([]byte(info.Architecture+suffix))]
		}
	}
	info.ContextLength = int64(dims[ggufCtxSuffix])
	info.BlockCount, info.EmbeddingLength = dims[".block_count"], dims[".embedding_length"]
	info.HeadCount, info.HeadCountKV = dims[".attention.head_count"], dims[".attention.head_count_kv"]
	info.ChatTemplateSHA256 = templatesHash(tpls)
	// Tensor infos: name, n_dims, dims[n_dims], type, offset.
	// There is no parameter-count key in GGUF, so we sum the tensor shapes.
	var params uint64
	for i := uint64(0); i < nTensors; i++ {
		if _, _, err := g.str(0); err != nil {
			return nil, fmt.Errorf("gguf: tensor %d: %w", i, err)
		}
		nd, err := g.u32()
		if err != nil {
			return nil, err
		}
		if nd > 8 {
			return nil, errors.New("gguf: tensor has too many dimensions")
		}
		n := uint64(1)
		for d := uint32(0); d < nd; d++ {
			dim, err := g.u64()
			if err != nil {
				return nil, err
			}
			if dim != 0 && n > (1<<62)/dim {
				return nil, errors.New("gguf: tensor size overflow")
			}
			n *= dim
		}
		if err := g.skip(4 + 8); err != nil {
			return nil, err
		}
		if params+n < params || params+n > 1<<62 {
			return nil, errors.New("gguf: parameter count overflow")
		}
		params += n
	}
	info.ParameterCount = int64(params)
	return info, nil
}
