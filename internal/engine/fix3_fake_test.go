package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

func init() { testutil.FakeEngine() }

// fix3FakeEngine is an engine that runs the stand-in for llama-server
// (testutil.FakeEngine), with a limit of 400 MiB: the stand-in holds less
// than 100 MiB until it is told to grow, also under the race detector.
func fix3FakeEngine(t *testing.T) (l *Llama, dir string) {
	t.Helper()
	dir = t.TempDir()
	t.Setenv(testutil.FakeEngineEnv, dir)
	model := filepath.Join(dir, "model.gguf")
	if err := os.WriteFile(model, []byte("not a model"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &Llama{Binary: os.Args[0], ModelPath: model, Alias: "fake", Parallel: 1, MemoryLimit: 400 << 20}, dir
}
