package manifest

import (
	"os"
	"testing"
)

// Reads a real GGUF file if PIEDPEER_TEST_GGUF points to one.
func TestReadRealGGUF(t *testing.T) {
	p := os.Getenv("PIEDPEER_TEST_GGUF")
	if p == "" {
		t.Skip("PIEDPEER_TEST_GGUF not set; skipping real GGUF test")
	}
	info, err := ReadGGUF(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", *info)
	if info.Architecture == "" || info.ParameterCount == 0 || info.ContextLength == 0 {
		t.Fatalf("missing fields: %+v", *info)
	}
}
