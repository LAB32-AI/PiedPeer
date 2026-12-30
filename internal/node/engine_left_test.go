package node

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// Finding 4 of the 2-hour run (an engine that outlived its killed node):
// the node gives its llama-server engines a place in its data directory
// where they are written down, and looks there when it starts. What is
// killed and what is not: internal/engine, TestStopLeftEngines.
func TestNodeLooksForEnginesLeftInItsDataDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil { // as a data directory is
		t.Fatal(err)
	}
	run := filepath.Join(dir, "engines")
	if err := os.MkdirAll(run, 0o700); err != nil {
		t.Fatal(err)
	}
	// A record nobody can use: a start that looks at the records clears it.
	stale := filepath.Join(run, "4000.json")
	if err := os.WriteFile(stale, []byte(`{"pid":4000}`), 0o600); err != nil {
		t.Fatal(err)
	}
	n := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.DataDir = dir })
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("the node did not look at the engine records of its data directory when it started: %v", err)
	}
	n.Cfg.Engine.Kind = "llama-server"
	l, ok := n.defaultEngine("model-id", &manifest.Manifest{}, filepath.Join(dir, "x.gguf")).(*engine.Llama)
	if !ok || l.RunDir != run {
		t.Fatalf("the node's llama-server engine is written down in %q, want %q", l.RunDir, run)
	}
}
