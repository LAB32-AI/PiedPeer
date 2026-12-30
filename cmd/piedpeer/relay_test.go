package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

func relayTestCLI(t *testing.T) *cli {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return &cli{dataDir: dir}
}

func relayTestOwner(t *testing.T) (owner, groupID string) {
	t.Helper()
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	gid, err := group.NewID(id.ID)
	if err != nil {
		t.Fatal(err)
	}
	return id.ID.String(), gid
}

// "relay allow", "relay remove" and "relay list" keep the relay's list in
// a file of the data directory that only its owner can read.
func TestRelayListCommands(t *testing.T) {
	c := relayTestCLI(t)
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		err := c.relay(args, &out)
		return out.String(), err
	}
	alice, aliceGroup := relayTestOwner(t)
	bob, _ := relayTestOwner(t)
	path := filepath.Join(c.dataDir, p2p.RelayAllowFile)

	out, err := run("list")
	if err != nil || !strings.Contains(out, "serves nobody") || !strings.Contains(out, "relay allow ID") {
		t.Fatalf("an empty list: %q %v; want it to say that nobody is served and how to change that", out, err)
	}
	// Nothing is written for a list with something that is not an ID.
	for _, bad := range [][]string{{"allow", "everybody"}, {"allow", alice, "open"}, {"allow", "*"}, {"allow", alice + "x"}} {
		if out, err := run(bad...); err == nil {
			t.Fatalf("relay %v: %q, want a refusal", bad, out)
		}
		if _, err := os.Stat(path); err == nil {
			t.Fatalf("relay %v wrote the list file", bad)
		}
	}
	for _, bad := range [][]string{{"allow"}, {"remove"}, {"list", "x"}, {"serve", alice}, {"open"}} {
		if _, err := run(bad...); err == nil || !strings.Contains(err.Error(), "usage: relay") {
			t.Fatalf("relay %v: %v, want the usage", bad, err)
		}
	}

	out, err = run("allow", alice, aliceGroup+","+bob)
	if err != nil || strings.Count(out, "Added: ") != 3 || !strings.Contains(out, "now serves 3") {
		t.Fatalf("allow: %q %v", out, err)
	}
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("the list file: mode %v, %v; want 600", st.Mode().Perm(), err)
	}
	if got, err := p2p.ReadRelayAllow(path); err != nil || len(got) != 3 {
		t.Fatalf("the list file holds %v (%v)", got, err)
	}
	out, err = run("allow", alice)
	if err != nil || !strings.Contains(out, "Already listed") {
		t.Fatalf("allow of an entry that is there: %q %v", out, err)
	}
	out, err = run("list")
	if err != nil || !strings.Contains(out, alice+"  (every group of this owner)") || !strings.Contains(out, aliceGroup+"  (one group)") || !strings.Contains(out, bob) {
		t.Fatalf("list: %q %v", out, err)
	}

	// remove: all or nothing.
	stranger, _ := relayTestOwner(t)
	if out, err := run("remove", bob, stranger); err == nil || !strings.Contains(err.Error(), "not on this relay's list") {
		t.Fatalf("remove of an entry that is not there: %q %v", out, err)
	}
	if got, _ := p2p.ReadRelayAllow(path); len(got) != 3 {
		t.Fatalf("a refused remove changed the list: %v", got)
	}
	out, err = run("remove", bob)
	if err != nil || !strings.Contains(out, "Removed: "+bob) || !strings.Contains(out, "now serves 2") {
		t.Fatalf("remove: %q %v", out, err)
	}
	if got, _ := p2p.ReadRelayAllow(path); len(got) != 2 || got[0] != alice || got[1] != aliceGroup {
		t.Fatalf("after remove the list file holds %v", got)
	}

	// An entry of the config file is listed, counted and not removed here.
	if err := os.WriteFile(filepath.Join(c.dataDir, "config.toml"), []byte("[relay]\ngroups = [\""+bob+"\"]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err = run("list")
	if err != nil || !strings.Contains(out, bob+"  (every group of this owner; listed in config.toml)") {
		t.Fatalf("list with an entry of the config file: %q %v", out, err)
	}
	if _, err := run("remove", bob); err == nil || !strings.Contains(err.Error(), "config.toml") {
		t.Fatalf("remove of an entry of the config file: %v", err)
	}
	if out, err := run("allow", bob); err != nil || !strings.Contains(out, "Already listed") {
		t.Fatalf("allow of an entry of the config file: %q %v", out, err)
	}

	// The bound.
	var many []string
	for len(many) < p2p.MaxRelayAllowed-2 {
		_, g := relayTestOwner(t)
		many = append(many, g)
	}
	if _, err := run(append([]string{"allow"}, many...)...); err == nil || !strings.Contains(err.Error(), "at most 256") {
		t.Fatalf("allow up to %d entries: %v, want a refusal", len(many)+3, err)
	}
	if got, _ := p2p.ReadRelayAllow(path); len(got) != 2 {
		t.Fatalf("a refused allow changed the list: %d entries", len(got))
	}
	if _, err := run(append([]string{"allow"}, many[1:]...)...); err != nil {
		t.Fatalf("allow up to %d entries: %v", p2p.MaxRelayAllowed, err)
	}
}

// "relay --owner" takes owners' peer IDs and "relay --group" group IDs;
// what is wrong is refused before anything is started or written.
func TestRelayOwnerAndGroupFlags(t *testing.T) {
	c := relayTestCLI(t)
	alice, aliceGroup := relayTestOwner(t)
	for _, bad := range [][]string{{"--owner", aliceGroup}, {"--group", alice}, {"--owner", "everybody"}, {"--owner", alice, "extra"}, {"--open"}} {
		if err := c.relay(bad, &bytes.Buffer{}); err == nil {
			t.Fatalf("relay %v started", bad)
		}
		if _, err := os.Stat(filepath.Join(c.dataDir, p2p.RelayAllowFile)); err == nil {
			t.Fatalf("relay %v wrote the list file", bad)
		}
		if _, err := os.Stat(filepath.Join(c.dataDir, "identity.key")); err == nil {
			t.Fatalf("relay %v made a key", bad)
		}
	}
}

// A config file from before that says mode = "open": the relay does not
// start, and says why and what to do. It does not go on as a relay that
// serves nobody, or only the groups that happen to be listed.
func TestRelayRefusesAnOldOpenConfig(t *testing.T) {
	c := relayTestCLI(t)
	alice, _ := relayTestOwner(t)
	if err := os.WriteFile(filepath.Join(c.dataDir, "config.toml"), []byte("[relay]\nmode = \"open\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{nil, {"--owner", alice}} {
		err := c.relay(args, &bytes.Buffer{})
		if err == nil {
			t.Fatalf("relay %v started with mode = \"open\"", args)
		}
		for _, want := range []string{"line 2", "Open relays no longer exist", app.Name + " relay allow ID"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("relay %v: the refusal does not say %q: %v", args, want, err)
			}
		}
	}
	if _, err := os.Stat(filepath.Join(c.dataDir, p2p.RelayAllowFile)); err == nil {
		t.Fatal("a relay that did not start wrote its list file")
	}
}
