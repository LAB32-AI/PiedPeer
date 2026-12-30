package config

import (
	"os"
	"path/filepath"
	"testing"
)

// R2-ROUTE-5. The owner's statement about the server behind engine kind
// "openai" is a key of its own, false unless the file says otherwise.
func TestFix3ReqUpstreamKeepsNoPromptsIsFalseUnlessSet(t *testing.T) {
	if Default().Engine.UpstreamKeepsNoPrompts {
		t.Fatal("the default says the upstream keeps no prompts")
	}
	for text, want := range map[string]bool{
		"[engine]\nkind = \"openai\"\nbase_url = \"http://127.0.0.1:8000/v1\"\n":                                   false,
		"[engine]\nkind = \"openai\"\nbase_url = \"http://127.0.0.1:8000/v1\"\nupstream_keeps_no_prompts = true\n": true,
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		if c.Engine.UpstreamKeepsNoPrompts != want {
			t.Fatalf("%q: read as %v", text, c.Engine.UpstreamKeepsNoPrompts)
		}
	}
}
