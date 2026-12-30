// Package testutil has helpers shared by tests.
package testutil

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"os"
)

// WriteGGUF writes a small but valid GGUF file: real header and metadata,
// one tensor entry, then pseudo-random padding up to size bytes. The content
// depends only on seed, so two calls give byte-identical files.
func WriteGGUF(path string, size int, seed int64) error {
	return FixFilesWriteGGUF(path, size, seed, nil)
}

// FixFilesKV is one more metadata entry for FixFilesWriteGGUF: a key, the
// GGUF type of its value (8 = string, 4 = uint32, 2 = uint16) and the
// value's bytes as they stand in the file.
type FixFilesKV struct {
	Key   string
	Type  uint32
	Value []byte
}

// FixFilesStr is the bytes of a GGUF string value.
func FixFilesStr(s string) []byte {
	b := binary.LittleEndian.AppendUint64(nil, uint64(len(s)))
	return append(b, s...)
}

// FixFilesWriteGGUF is WriteGGUF with more metadata entries after the
// usual six. Without any it writes the same bytes as WriteGGUF.
func FixFilesWriteGGUF(path string, size int, seed int64, extra []FixFilesKV) error {
	var b bytes.Buffer
	le := binary.LittleEndian
	str := func(s string) {
		_ = binary.Write(&b, le, uint64(len(s)))
		b.WriteString(s)
	}
	kvStr := func(k, v string) { str(k); _ = binary.Write(&b, le, uint32(8)); str(v) }
	kvU32 := func(k string, v uint32) { str(k); _ = binary.Write(&b, le, uint32(4)); _ = binary.Write(&b, le, v) }

	b.WriteString("GGUF")
	_ = binary.Write(&b, le, uint32(3))            // version
	_ = binary.Write(&b, le, uint64(1))            // tensors
	_ = binary.Write(&b, le, uint64(6+len(extra))) // metadata entries
	kvStr("general.architecture", "testarch")
	kvStr("general.name", "Test Model")
	kvU32("general.file_type", 15)
	kvStr("general.license", "apache-2.0")
	kvU32("testarch.context_length", 4096)
	kvStr("tokenizer.chat_template", "{{ messages }}")
	for _, kv := range extra {
		str(kv.Key)
		_ = binary.Write(&b, le, kv.Type)
		b.Write(kv.Value)
	}
	// one tensor: name, n_dims, dims, type, offset
	str("w")
	_ = binary.Write(&b, le, uint32(2))
	_ = binary.Write(&b, le, uint64(100))
	_ = binary.Write(&b, le, uint64(10))
	_ = binary.Write(&b, le, uint32(0))
	_ = binary.Write(&b, le, uint64(0))
	if pad := size - b.Len(); pad > 0 {
		r := rand.New(rand.NewSource(seed))
		p := make([]byte, pad)
		_, _ = r.Read(p)
		b.Write(p)
	}
	return os.WriteFile(path, b.Bytes(), 0o644)
}
