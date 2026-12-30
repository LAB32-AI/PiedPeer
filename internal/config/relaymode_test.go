package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/app"
)

// A relay has no mode any more (the owner's decision of 2026-12-29): it
// serves only the groups and owners it lists. A config file from before
// may still say one.
func TestRelayModeOfAnOldConfigFile(t *testing.T) {
	load := func(t *testing.T, text string) (Config, error) {
		t.Helper()
		dir := t.TempDir()
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if text != "" {
			if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return Load(dir)
	}
	t.Run("none", func(t *testing.T) {
		for _, text := range []string{"", Example, "[relay]\ngroups = []\n"} {
			c, err := load(t, text)
			if err != nil {
				t.Fatal(err)
			}
			if note, err := c.Relay.RelayMode(); note != "" || err != nil {
				t.Fatalf("no mode in the file: note %q, error %v", note, err)
			}
		}
		if d := Default(); d.Relay.Mode != "" {
			t.Fatalf("the default has a relay mode: %q", d.Relay.Mode)
		}
	})
	// "open" is refused by the relay command with a message that says
	// what changed, where the line is and what to do. The file itself
	// still loads: a node with the same file is not stopped by a section
	// that is for the relay command only.
	t.Run("open", func(t *testing.T) {
		c, err := load(t, "# my relay\n[p2p]\nmdns = false\n\n[relay]\ndaily_gb = 5\n  mode = \"open\"   # everybody\n")
		if err != nil {
			t.Fatalf("the file did not load: %v", err)
		}
		note, err := c.Relay.RelayMode()
		if err == nil || note != "" {
			t.Fatalf("mode \"open\": note %q, error %v; want a refusal", note, err)
		}
		for _, want := range []string{"config.toml, line 7", "Open relays no longer exist", app.Name + " relay allow ID", "never everybody"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the refusal does not say %q: %v", want, err)
			}
		}
	})
	t.Run("groups", func(t *testing.T) {
		c, err := load(t, "[relay]\nmode = \"groups\"\ngroups = [\"12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo\"]\n")
		if err != nil {
			t.Fatal(err)
		}
		note, err := c.Relay.RelayMode()
		if err != nil || !strings.Contains(note, "line 2") || !strings.Contains(note, "ignored") {
			t.Fatalf("mode \"groups\": note %q, error %v; want one line that says it is ignored", note, err)
		}
		if len(c.Relay.Groups) != 1 {
			t.Fatalf("the list of the old file was lost: %v", c.Relay.Groups)
		}
	})
	t.Run("environment", func(t *testing.T) {
		t.Setenv(app.EnvPrefix+"RELAY_MODE", "open")
		c, err := load(t, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Relay.RelayMode(); err == nil || !strings.Contains(err.Error(), app.EnvPrefix+"RELAY_MODE") {
			t.Fatalf("mode \"open\" from the environment: %v; want a refusal that names the variable", err)
		}
	})
	t.Run("unknown", func(t *testing.T) {
		if _, err := load(t, "[relay]\nmode = \"public\"\n"); err == nil {
			t.Fatal("an unknown relay mode loaded")
		}
	})
}
