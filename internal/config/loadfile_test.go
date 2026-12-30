package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/app"
)

// LoadFile gives what the files say and nothing of the environment; Load
// still applies the environment on top.
func TestLoadFileTakesNothingFromTheEnvironment(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte("node_name = \"from-file\"\n[relay]\nmode = \"open\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(app.EnvPrefix+"RELAY_MODE", "groups")
	t.Setenv(app.EnvPrefix+"RELAY_GROUPS", "a,b")
	t.Setenv(app.EnvPrefix+"NODE_NAME", "from-env")
	t.Setenv(app.EnvPrefix+"API_LISTEN", "127.0.0.1:1")
	f, err := LoadFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if f.Relay.Mode != "open" || len(f.Relay.Groups) != 0 || f.NodeName != "from-file" || f.API.Listen != Default().API.Listen || f.DataDir != dir {
		t.Errorf("LoadFile took the environment: %+v", f)
	}
	l, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if l.Relay.Mode != "groups" || len(l.Relay.Groups) != 2 || l.NodeName != "from-env" || l.API.Listen != "127.0.0.1:1" || l.DataDir != dir {
		t.Errorf("Load lost the environment: %+v", l)
	}
	// Both refuse a file that is not valid, and one with an unknown key.
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte("[relay]\nmode = \"nonsense\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(app.EnvPrefix+"RELAY_MODE", "")
	os.Unsetenv(app.EnvPrefix + "RELAY_MODE")
	if _, err := LoadFile(dir); err == nil {
		t.Error("LoadFile took an invalid file")
	}
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte("nonsense = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(dir); err == nil {
		t.Error("LoadFile took an unknown key")
	}
	if _, err := Load(dir); err == nil {
		t.Error("Load took an unknown key")
	}
}
