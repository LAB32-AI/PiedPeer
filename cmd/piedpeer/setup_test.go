package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
)

// The tests of this package never reach the computer they run on: no
// program is started, no browser opened, and the home directory is a
// temporary one. A test that needs one of these gives its own stand-in.
func TestMain(m *testing.M) {
	runCommand = func(name string, args ...string) (string, error) {
		return "", fmt.Errorf("a test tried to run %s %s", name, strings.Join(args, " "))
	}
	openInBrowser = func(string) error { return errors.New("a test tried to open the browser") }
	uiLinger = 0
	home, err := os.MkdirTemp("", "piedpeer-test-home-")
	if err != nil {
		panic(err)
	}
	os.Setenv("HOME", home)
	os.Unsetenv(app.EnvPrefix + "DATA_DIR")
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

const (
	testOwnerA = "12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"
	testGroupB = "12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo.0123456789abcdef"
)

func testFreePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// testDataDir is a data directory whose config keeps the node on
// loopback, on free ports, and off the local network.
func testDataDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data dir")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := fmt.Sprintf("log_level = \"debug\"\n[api]\nlisten = \"127.0.0.1:%d\"\n[p2p]\nlisten = [\"/ip4/127.0.0.1/tcp/%d\"]\nmdns = false\n", testFreePort(t), testFreePort(t))
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// testWiz records what a wizard did outside the data directory.
type testWiz struct {
	*wizard
	out      *bytes.Buffer
	home     string
	cmds     []string   // programs "run"
	allowed  [][]string // relayAllow calls
	opened   int
	fg       int
	have     map[string]bool // programs found on the PATH
	allowErr error
	env      []string // the environment a service install looks at
}

func newTestWiz(t *testing.T, dataDir, input string, o setupOpts) *testWiz {
	t.Helper()
	tw := &testWiz{out: &bytes.Buffer{}, home: t.TempDir(), have: map[string]bool{"llama-server": true}}
	run := func(name string, args ...string) (string, error) {
		tw.cmds = append(tw.cmds, name+" "+strings.Join(args, " "))
		return "", nil
	}
	w := &wizard{c: &cli{dataDir: dataDir}, opts: o, out: tw.out, goos: "darwin",
		lookPath: func(p string) (string, error) {
			if tw.have[p] {
				return "/opt/homebrew/bin/" + p, nil
			}
			return "", errors.New("not found")
		},
		run: run,
		newService: func(dir, role string) (*service, error) {
			return &service{goos: "darwin", home: tw.home, uid: 501, exe: "/Users/me/.local/bin/" + app.Name, dataDir: dir, role: role,
				enginePath: "/opt/homebrew/Cellar/llama.cpp/1/bin/llama-server", run: run, environ: func() []string { return tw.env },
				trusted: func(p string) (string, error) { return p, nil }, allowed: testAllowedList}, nil
		},
		startNode: startNodeHere,
		// The stand-in for "relay allow": the list is kept in a file of
		// the data directory, as the real one keeps it.
		relayAllow: func(dir string, ids []string) error {
			tw.allowed = append(tw.allowed, ids)
			if tw.allowErr != nil {
				return tw.allowErr
			}
			have, _ := testAllowedList(dir)
			return os.WriteFile(filepath.Join(dir, "test-allowed"), []byte(strings.Join(append(have, ids...), "\n")), 0o600)
		},
		localIPs:   func() []net.IP { return []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("192.168.1.20")} },
		openPage:   func(string, string, string) { tw.opened++ },
		foreground: func() error { tw.fg++; return nil },
	}
	if !o.yes {
		w.in = bufio.NewReader(strings.NewReader(input))
		w.secret = func(prompt string) (string, error) {
			fmt.Fprint(w.out, prompt)
			s, err := w.line()
			fmt.Fprintln(w.out)
			return s, err
		}
	}
	tw.wizard = w
	return tw
}

func testAllowedList(dir string) ([]string, error) {
	b, _ := os.ReadFile(filepath.Join(dir, "test-allowed"))
	return strings.Fields(string(b)), nil
}

var testTokenRe = regexp.MustCompile(`inv1\.[A-Za-z0-9_-]+`)

// transcript is what the person saw, with what they typed after each
// question, tokens replaced. With PIEDPEER_TEST_TRANSCRIPTS=1 it is printed.
func (tw *testWiz) transcript(t *testing.T, name string) string {
	s := testTokenRe.ReplaceAllString(tw.out.String(), "<token>")
	if os.Getenv("PIEDPEER_TEST_TRANSCRIPTS") != "" {
		t.Logf("---- %s ----\n%s", name, s)
	}
	return s
}

func testWant(t *testing.T, text string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(text, w) {
			t.Errorf("missing %q in:\n%s", w, text)
		}
	}
}

// testNoHalf: nothing half-written is left: no temporary file, a config
// that loads, a key that loads.
func testNoHalf(t *testing.T, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		_ = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
			if err == nil && strings.HasPrefix(info.Name(), ".tmp-") {
				t.Errorf("a temporary file was left: %s", p)
			}
			if err == nil && !info.IsDir() && info.Size() == 0 && (info.Name() == "config.toml" || info.Name() == "identity.key" || strings.HasSuffix(info.Name(), ".plist")) {
				t.Errorf("an empty file was left: %s", p)
			}
			return nil
		})
	}
	if _, err := os.Stat(filepath.Join(dirs[0], "config.toml")); err == nil {
		if _, err := config.Load(dirs[0]); err != nil {
			t.Errorf("the config does not load: %v", err)
		}
	}
}

// Node, new group, an invitation for a friend. The questions are the ones
// a person sees; the invitation carries the statement about who can read
// prompts, and the token once.
func TestSetupNodeCreatesAGroupAndAnInvitation(t *testing.T) {
	dir := testDataDir(t)
	tw := newTestWiz(t, dir, "1\n2\nbook club\n\nn\nn\n", setupOpts{})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	raw := tw.out.String()
	out := tw.transcript(t, "node, create a group")
	testWant(t, out,
		"What do you want to set up?",
		"1) Use it on this computer (chat, share models with my group)",
		"2) A relay server for my group (needs a server with a public address)",
		"Type 1 or 2, then Enter [1]:",
		"The engine that runs models (llama-server) was found.",
		"Do you have an invitation?",
		"1) Yes, I have an invitation", "2) No, I want to create a new group", "3) Not now",
		"A name for the group [friends]:",
		`The group "book club" is created.`,
		"Create an invitation for a friend now? [Y/n]:",
		"the member whose computer runs a model can read the prompts sent to it and the answers",
		app.InstallStep,
		`choose "I have an invitation" and paste this:`,
		"Start it automatically when this computer starts? (recommended) [Y/n]:",
		"To start it by hand",
		"Open the page now? [Y/n]:",
		"can read the prompt and the answer",
	)
	if n := len(testTokenRe.FindAllString(raw, -1)); n != 1 {
		t.Errorf("the token is on the screen %d times, want once", n)
	}
	if len(tw.cmds) != 0 || tw.opened != 0 || tw.fg != 0 {
		t.Errorf("no service and no page were wanted: %v, opened %d, foreground %d", tw.cmds, tw.opened, tw.fg)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, roleFile)); strings.TrimSpace(string(b)) != "node" {
		t.Errorf("role file: %q", b)
	}
	testNoHalf(t, dir, tw.home)
	// The token is in no log.
	token := testTokenRe.FindString(raw)
	log, err := os.ReadFile(filepath.Join(dir, "node.log"))
	if err != nil || len(log) == 0 {
		t.Fatalf("no node log to look at: %v", err)
	}
	testNoTokenIn(t, string(log), token)

	// Run again: nothing is started over, and the next step is offered.
	key, _ := os.ReadFile(filepath.Join(dir, "identity.key"))
	cfg, _ := os.ReadFile(filepath.Join(dir, "config.toml"))
	tw2 := newTestWiz(t, dir, "\nn\ny\n", setupOpts{})
	if err := tw2.start(); err != nil {
		t.Fatal(err)
	}
	out2 := tw2.transcript(t, "node, run again")
	testWant(t, out2, "This was set up before, as a node of this computer.", `You are in the group "book club" (you own it, 1 member(s)).`,
		"What next?", `1) Invite a friend to "book club"`, "2) Join another group with an invitation", "3) Create another group", "4) Nothing more",
		"Type 1, 2, 3 or 4, then Enter [1]:", "<token>", "Starting it in this window.")
	if strings.Contains(out2, "What do you want to set up?") {
		t.Error("the first question was asked again")
	}
	key2, _ := os.ReadFile(filepath.Join(dir, "identity.key"))
	cfg2, _ := os.ReadFile(filepath.Join(dir, "config.toml"))
	if !bytes.Equal(key, key2) || !bytes.Equal(cfg, cfg2) {
		t.Error("the key or the config file was changed by a second run")
	}
	if tw2.fg != 1 || tw2.opened != 0 {
		t.Errorf("\"open the page\" without a service runs the node in the window: foreground %d, opened %d", tw2.fg, tw2.opened)
	}
}

// testNoTokenIn fails when text holds the token or a piece of it.
func testNoTokenIn(t *testing.T, text, token string) {
	t.Helper()
	if len(token) < 60 {
		t.Fatalf("not a token: %d characters", len(token))
	}
	for i := 0; i+24 <= len(token); i += 12 {
		if strings.Contains(text, token[i:i+24]) {
			t.Fatalf("a piece of the token (characters %d to %d) is in the text", i, i+24)
		}
	}
}

// Node, joining with an invitation: two real nodes on loopback.
func TestSetupNodeJoinsWithAnInvitation(t *testing.T) {
	ownerDir := testDataDir(t)
	stop, err := startNodeHere(ownerDir)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	owner := &cli{dataDir: ownerDir}
	if err := owner.call("POST", "/admin/group/create", map[string]any{"name": "family"}, nil); err != nil {
		t.Fatal(err)
	}
	var inv struct{ Token string }
	if err := owner.call("POST", "/admin/group/invite", map[string]any{"ttl_seconds": 3600, "uses": 2}, &inv); err != nil {
		t.Fatal(err)
	}

	dir := testDataDir(t)
	// A wrong paste is asked again without being repeated; then the token.
	tw := newTestWiz(t, dir, "computer\nyes\n"+inv.Token[:40]+"\n"+inv.Token+"\nno\nno\n", setupOpts{})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	out := tw.transcript(t, "node, join with an invitation")
	testWant(t, out, "Do you have an invitation?", "Paste the invitation you were sent",
		"Paste it here and press Enter (it is not shown; Enter alone skips this):",
		"That is not a whole invitation (40 characters arrived).",
		`You joined the group "family" with 2 member(s).`,
		"Its members cannot use your models until you choose them on the Group page.")
	testNoTokenIn(t, tw.out.String(), inv.Token)
	for _, d := range []string{dir, ownerDir} {
		log, err := os.ReadFile(filepath.Join(d, "node.log"))
		if err != nil || len(log) == 0 {
			t.Fatalf("no node log in %s: %v", d, err)
		}
		testNoTokenIn(t, string(log), inv.Token)
	}
	s, err := (&wizard{c: owner}).status()
	if err != nil || len(s.Groups) != 1 || len(s.Groups[0].Members) != 2 {
		t.Fatalf("the owner does not see the new member: %v %+v", err, s)
	}
	testNoHalf(t, dir, tw.home)

	// The same from a file, with no questions.
	dir2 := testDataDir(t)
	f := filepath.Join(t.TempDir(), "invite.txt")
	if err := os.WriteFile(f, []byte(inv.Token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tw2 := newTestWiz(t, dir2, "", setupOpts{role: "node", inviteFile: f, service: "no", open: "no", yes: true})
	if err := tw2.start(); err != nil {
		t.Fatal(err)
	}
	testWant(t, tw2.transcript(t, "node, --invite-file"), `You joined the group "family" with 3 member(s).`)
	testNoTokenIn(t, tw2.out.String(), inv.Token)

	// An invitation that cannot be used (both uses are gone): said in
	// plain words, an error for a script.
	dir3 := testDataDir(t)
	tw3 := newTestWiz(t, dir3, "", setupOpts{role: "node", inviteFile: f, service: "no", open: "no", yes: true})
	if err := tw3.start(); err == nil {
		t.Error("a used-up invitation gave no error")
	}
	testWant(t, tw3.out.String(), "Joining did not work")
	testNoTokenIn(t, tw3.out.String(), inv.Token)
}

// Node, no group now, on a computer with nothing yet: the data directory,
// the key and the config file are made; the service is installed.
func TestSetupNodeLaterOnAnEmptyComputer(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fresh")
	t.Setenv(app.EnvPrefix+"API_LISTEN", fmt.Sprintf("127.0.0.1:%d", testFreePort(t)))
	t.Setenv(app.EnvPrefix+"P2P_LISTEN", fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", testFreePort(t)))
	t.Setenv(app.EnvPrefix+"MDNS", "false")
	tw := newTestWiz(t, dir, "\n3\n\n", setupOpts{})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	out := tw.transcript(t, "node, not now, start automatically")
	if _, err := os.Stat(filepath.Join(dir, "config.toml")); err != nil {
		t.Fatal("no config file was made")
	}
	testWant(t, out, "A new key was made for this computer.", "No group for now.",
		"Done. It starts when this computer starts, and is starting now.",
		"Service file: "+filepath.Join(tw.home, "Library", "LaunchAgents", app.Name+".plist"),
		"What it prints: "+filepath.Join(dir, "node.log"),
		"To stop starting it automatically: "+app.Name+" service remove",
		"It does not answer yet.")
	for _, f := range []string{"identity.key", "config.toml", roleFile} {
		if st, err := os.Stat(filepath.Join(dir, f)); err != nil || st.Mode().Perm()&0o077 != 0 {
			t.Errorf("%s: %v", f, err)
		}
	}
	plist := filepath.Join(tw.home, "Library", "LaunchAgents", app.Name+".plist")
	if _, err := os.Stat(plist); err != nil {
		t.Fatal(err)
	}
	want := []string{"launchctl bootout gui/501/" + app.Name, "launchctl bootstrap gui/501 " + plist}
	if strings.Join(tw.cmds, "|") != strings.Join(want, "|") {
		t.Errorf("commands: %q, want %q", tw.cmds, want)
	}
	// The stand-in service started nothing, so no page is offered.
	if strings.Contains(out, "Open the page now?") || tw.opened != 0 || tw.fg != 0 {
		t.Error("a page was offered for a node that does not answer")
	}
	testNoHalf(t, dir, tw.home)
}

// A node that runs already (started by its service) gets the page opened
// with a one-time code.
func TestSetupOpensThePageOfARunningNode(t *testing.T) {
	dir := testDataDir(t)
	stop, err := startNodeHere(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	tw := newTestWiz(t, dir, "1\n3\nn\ny\n", setupOpts{})
	code := ""
	tw.openPage = func(d, addr, c string) { tw.opened++; code = c }
	tw.startNode = func(string) (func(), error) { return nil, errors.New("a second node was started") }
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	if tw.opened != 1 || len(code) != 32 || tw.fg != 0 {
		t.Errorf("opened %d times, code of %d characters, foreground %d", tw.opened, len(code), tw.fg)
	}
	if strings.Contains(tw.out.String(), code) {
		t.Error("the sign-in code is in the setup's own text")
	}
}

// The engine is missing. macOS with Homebrew: it is offered, and runs
// only after a yes. Elsewhere it is explained and nothing runs.
func TestSetupEngineMissing(t *testing.T) {
	for _, c := range []struct {
		name    string
		goos    string
		brew    bool
		input   string
		opts    setupOpts
		wantRun bool
		wants   []string
	}{
		{"macOS, Homebrew, Enter", "darwin", true, "1\n\n3\nn\nn\n", setupOpts{}, false,
			[]string{"Install it now with Homebrew? This runs: brew install llama.cpp [y/N]:", "Not installed. Later: brew install llama.cpp"}},
		{"macOS, Homebrew, yes", "darwin", true, "1\ny\n3\nn\nn\n", setupOpts{}, true, []string{"Installing; this can take a few minutes..."}},
		{"macOS, no Homebrew", "darwin", false, "1\n3\nn\nn\n", setupOpts{}, false, []string{"install Homebrew, then run: brew install llama.cpp"}},
		{"Linux", "linux", true, "1\n3\nn\nn\n", setupOpts{}, false, []string{"Nothing is installed for you here."}},
		{"no questions", "darwin", true, "", setupOpts{role: "node", later: true, service: "no", open: "no", yes: true}, false, []string{"Install it now with Homebrew? This runs: brew install llama.cpp -> no"}},
	} {
		tw := newTestWiz(t, testDataDir(t), c.input, c.opts)
		tw.goos = c.goos
		tw.have = map[string]bool{"brew": c.brew}
		if err := tw.start(); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		out := tw.transcript(t, "engine missing: "+c.name)
		testWant(t, out, append(c.wants, `The engine "llama-server" was not found. It is the free program, from the llama.cpp project, that runs a model on this computer.`,
			"Without it you can still chat with models that other members run, and write messages; you cannot run a model here.")...)
		ran := strings.Join(tw.cmds, "|")
		if c.wantRun != (ran == "brew install llama.cpp") || !c.wantRun && ran != "" {
			t.Errorf("%s: ran %q", c.name, ran)
		}
	}
}

// The relay: one ID, several, a wrong one asked again; the public
// address; the service; what to give to the owner.
func TestSetupRelay(t *testing.T) {
	dir := testDataDir(t)
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config.Example), 0o600); err != nil {
		t.Fatal(err)
	}
	tw := newTestWiz(t, dir, "2\n\nnot-an-id\n"+testOwnerA+" "+testGroupB+"x\n"+testOwnerA+", "+testGroupB+"\n192.168.1.9\nnonsense\n93.184.216.34\n\n", setupOpts{})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	out := tw.transcript(t, "relay, several IDs, a wrong one first")
	id, _, err := tw.c.prepare()
	if err != nil {
		t.Fatal(err)
	}
	testWant(t, out,
		"A relay is a small server with a public address.",
		"Whoever runs it can see which computers connect, their IP addresses, when and how much data passes, and the group's list of member IDs. It can never read prompts, answers, messages or files.",
		"It is private: it serves only the groups you name here, and nobody else.",
		"Ask the group's owner for the ID shown on their Group page, under Relays.",
		"Paste the ID (several: with spaces between), then Enter:",
		"An ID is needed: without one the relay serves nobody.",
		"That does not look right: number 1 of them is not an ID",
		"That does not look right: number 2 of them is not an ID",
		"This relay now serves 2 more group(s).",
		"No public address was found on this server",
		"Type this server's public IP address or name (Enter alone skips this):",
		"That is not an address other networks can reach",
		"neither an IP address (like 203.0.113.7) nor a name",
		"Start the relay automatically when this server starts? (recommended) [Y/n]:",
		"Give these addresses to the group owner (they paste them on the Group page under Relays):",
		"  /ip4/93.184.216.34/tcp/4801/p2p/"+id.ID.String(),
		"  /ip4/93.184.216.34/udp/4801/quic-v1/p2p/"+id.ID.String(),
		"Open these ports in the server's firewall: TCP 4801 and UDP 4801.",
		"Keep the file "+filepath.Join(dir, "identity.key"),
	)
	if len(tw.allowed) != 1 || strings.Join(tw.allowed[0], " ") != testOwnerA+" "+testGroupB {
		t.Errorf("allowed: %q", tw.allowed)
	}
	cfg, err := config.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(cfg.P2P.Announce, " ") != "/ip4/93.184.216.34/tcp/4801 /ip4/93.184.216.34/udp/4801/quic-v1" {
		t.Errorf("announce: %q", cfg.P2P.Announce)
	}
	// Every other line of the config file is as it was.
	now, _ := os.ReadFile(filepath.Join(dir, "config.toml"))
	if strings.Replace(string(now), "announce = [\"/ip4/93.184.216.34/tcp/4801\", \"/ip4/93.184.216.34/udp/4801/quic-v1\"]\n", "", 1) != config.Example {
		t.Error("the config file changed in more than the announce line")
	}
	plist := filepath.Join(tw.home, "Library", "LaunchAgents", app.Name+"-relay.plist")
	b, err := os.ReadFile(plist)
	if err != nil || !strings.Contains(string(b), "<string>relay</string>") {
		t.Fatalf("relay service file: %v", err)
	}
	if len(tw.cmds) != 2 || !strings.HasPrefix(tw.cmds[1], "launchctl bootstrap gui/501 ") {
		t.Errorf("commands: %q", tw.cmds)
	}
	testNoHalf(t, dir, tw.home)

	// Run again: no explanation, another ID may be added or not.
	tw2 := newTestWiz(t, dir, "\n", setupOpts{})
	tw2.home = tw.home
	if err := tw2.start(); err != nil {
		t.Fatal(err)
	}
	out2 := tw2.transcript(t, "relay, run again")
	testWant(t, out2, "This was set up before, as a relay server.", "Enter alone adds none", "The relay already starts when this server starts; it was started again.",
		"/ip4/93.184.216.34/tcp/4801/p2p/"+id.ID.String())
	if len(tw2.allowed) != 0 || strings.Contains(out2, "A relay is a small server") {
		t.Errorf("second run: allowed %q", tw2.allowed)
	}
}

func TestSetupRelayOneIDNoQuestions(t *testing.T) {
	dir := testDataDir(t)
	tw := newTestWiz(t, dir, "", setupOpts{role: "relay", owners: []string{testOwnerA}, announce: []string{"relay.example.org"}, service: "no", yes: true})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	out := tw.transcript(t, "relay, --owner, --announce")
	testWant(t, out, "This relay now serves 1 more group(s).", "/dns4/relay.example.org/tcp/", "To start the relay by hand, run this and leave it running:  "+app.Name+" relay")
	if len(tw.allowed) != 1 || len(tw.allowed[0]) != 1 || len(tw.cmds) != 0 {
		t.Errorf("allowed %q, commands %q", tw.allowed, tw.cmds)
	}
	// Without an ID a relay is not set up, and a wrong one is refused.
	for _, o := range []setupOpts{{role: "relay", yes: true}, {role: "relay", owners: []string{"nope"}, yes: true}} {
		d := testDataDir(t)
		tw := newTestWiz(t, d, "", o)
		if err := tw.start(); err == nil {
			t.Errorf("%+v: no error", o)
		}
		if _, err := os.Stat(filepath.Join(d, roleFile)); err == nil || len(tw.allowed) != 0 || len(tw.cmds) != 0 {
			t.Errorf("%+v: something was set up", o)
		}
	}
}

// A relay that cannot be told its groups is not set up: no service, no
// role. (Before the private relay is merged, "relay allow" does not
// exist, and this is what a person gets.)
func TestSetupRelayStopsWhenAllowFails(t *testing.T) {
	dir := testDataDir(t)
	tw := newTestWiz(t, dir, "2\n"+testOwnerA+"\n\n\n", setupOpts{})
	tw.allowErr = errors.New(`unknown command "relay allow"`)
	err := tw.start()
	if err == nil || !strings.Contains(err.Error(), "so it is not set up") {
		t.Fatalf("error: %v", err)
	}
	if _, serr := os.Stat(filepath.Join(dir, roleFile)); serr == nil || len(tw.cmds) != 0 {
		t.Error("a relay was set up although its groups could not be set")
	}
	if strings.Contains(tw.out.String(), "Start the relay automatically") {
		t.Error("the service was offered")
	}
}

// relayAllow goes through the program's own commands, returns, and
// refuses what is not an ID. It must never start a relay.
func TestRelayAllowGoesThroughTheCLI(t *testing.T) {
	done := make(chan error, 1)
	go func() { done <- relayAllow(testDataDir(t), []string{"not an id"}) }()
	select {
	case err := <-done:
		if err == nil {
			t.Error("\"relay allow\" took something that is not an ID")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("\"relay allow\" did not return: it started a relay")
	}
}

// The input ends (Ctrl-D, a closed window) after any number of answers:
// the setup stops with a plain message, nothing half-written stays, and a
// later run goes on.
func TestSetupStoppedMidWayLeavesNoHalfState(t *testing.T) {
	for name, lines := range map[string][]string{
		"node":  {"1", "2", "club", "y", "n", "n"},
		"relay": {"2", testOwnerA, "93.184.216.34", "y"},
	} {
		for n := 0; n < len(lines); n++ {
			dir := testDataDir(t)
			if name == "relay" {
				if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(config.Example), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			input := strings.Join(lines[:n], "\n")
			if n > 0 {
				input += "\n"
			}
			tw := newTestWiz(t, dir, input, setupOpts{})
			if err := tw.start(); !errors.Is(err, errStopped) {
				t.Fatalf("%s, %d answers: error %v", name, n, err)
			}
			testNoHalf(t, dir, tw.home)
			again := newTestWiz(t, dir, "", setupOpts{role: name, later: true, owners: []string{testOwnerA}, service: "no", open: "no", yes: true})
			again.home = tw.home
			if err := again.start(); err != nil {
				t.Fatalf("%s, %d answers, then again: %v", name, n, err)
			}
			testNoHalf(t, dir, tw.home)
		}
	}
}

// The form without questions.
func TestSetupWithoutQuestions(t *testing.T) {
	dir := testDataDir(t)
	tw := newTestWiz(t, dir, "", setupOpts{role: "node", create: "lab", createSet: true, service: "yes", open: "no", yes: true})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	out := tw.transcript(t, "node, --create, --service yes")
	testWant(t, out, `The group "lab" is created.`, "Create an invitation for a friend now? -> no", "group invite --message",
		"Start it automatically when this computer starts? (recommended) -> yes")
	// Nobody asked for an invitation, so none is made or shown.
	if testTokenRe.MatchString(tw.out.String()) {
		t.Error("an invitation was printed although nobody asked for one")
	}
	if len(tw.cmds) != 2 {
		t.Errorf("commands: %q", tw.cmds)
	}

	for _, c := range []struct {
		args []string
		ok   bool
	}{
		{[]string{"--role", "node", "--create", "x", "--service", "no", "--open", "no", "--yes"}, true},
		{[]string{"--role", "relay", "--owner", testOwnerA, "--owner", testGroupB, "--announce", "93.184.216.34", "--yes"}, true},
		{[]string{}, true},
		{[]string{"--yes"}, false},
		{[]string{"--role", "both"}, false},
		{[]string{"--role", "node", "--create", "x", "--later"}, false},
		{[]string{"--role", "node", "--service", "maybe"}, false},
		{[]string{"--role", "node", "extra"}, false},
	} {
		o, err := parseSetup(c.args)
		if (err == nil) != c.ok {
			t.Errorf("%q: %v", c.args, err)
		}
		if len(c.args) > 3 && c.args[1] == "relay" && len(o.owners) != 2 {
			t.Errorf("owners: %q", o.owners)
		}
	}
	// --create with an empty name still means "create".
	if o, _ := parseSetup([]string{"--role", "node", "--create", ""}); !o.createSet {
		t.Error("--create \"\" was lost")
	}
}

// Answers are taken as a number, as a word, and with a default on Enter.
func TestSetupAnswers(t *testing.T) {
	opts := []option{{"first", []string{"one"}}, {"second", []string{"two", "other"}}, {"third", nil}}
	for in, want := range map[string]int{"\n": 1, "1\n": 0, "3)\n": 2, "TWO\n": 1, " other \n": 1, "9\nx\n\n": 1, "one": 0} {
		w := &wizard{in: bufio.NewReader(strings.NewReader(in)), out: &bytes.Buffer{}}
		if got, err := w.choose("Q?", opts, 1, -1); err != nil || got != want {
			t.Errorf("%q: %d %v, want %d", in, got, err, want)
		}
	}
	for in, want := range map[string]bool{"\n": true, "y\n": true, "Yes\n": true, "n\n": false, "NO\n": false, "what\nn\n": false} {
		w := &wizard{in: bufio.NewReader(strings.NewReader(in)), out: &bytes.Buffer{}}
		if got, err := w.yesNo("Q?", true, "", false); err != nil || got != want {
			t.Errorf("%q: %v %v, want %v", in, got, err, want)
		}
	}
	w := &wizard{in: bufio.NewReader(strings.NewReader("")), out: &bytes.Buffer{}}
	if _, err := w.choose("Q?", opts, 0, -1); !errors.Is(err, errStopped) {
		t.Errorf("end of input: %v", err)
	}
	if _, err := w.yesNo("Q?", true, "", false); !errors.Is(err, errStopped) {
		t.Errorf("end of input: %v", err)
	}
}

func TestAnnounceAddresses(t *testing.T) {
	listen := config.Default().P2P.Listen
	for _, c := range []struct {
		given string
		want  string
	}{
		{"93.184.216.34", "/ip4/93.184.216.34/tcp/4801 /ip4/93.184.216.34/udp/4801/quic-v1"},
		{" Relay.Example.org ", "/dns4/relay.example.org/tcp/4801 /dns4/relay.example.org/udp/4801/quic-v1"},
		{"2001:db8::7", "/ip6/2001:db8::7/tcp/4801 /ip6/2001:db8::7/udp/4801/quic-v1"},
		{"/ip4/93.184.216.34/tcp/9000", "/ip4/93.184.216.34/tcp/9000"},
		{"/ip4/93.184.216.34/tcp/9000/p2p/" + testOwnerA, ""},
		{"/nonsense", ""},
		{"localhost", ""},
		{"a b", ""},
		{"", ""},
		{"\"]\nmode = \"open\"", ""},
	} {
		got, err := announceAddrs(c.given, listen)
		if strings.Join(got, " ") != c.want || (err == nil) != (c.want != "") {
			t.Errorf("%q: %q %v", c.given, got, err)
		}
	}
	cfg := config.Default()
	pub, other := relayAddrs(cfg, []net.IP{net.ParseIP("10.0.0.5"), net.ParseIP("93.184.216.35"), net.ParseIP("fe80::1")})
	if strings.Join(pub, " ") != "/ip4/93.184.216.35/tcp/4801 /ip4/93.184.216.35/udp/4801/quic-v1" || len(other) != 2 {
		t.Errorf("public %q, other %q", pub, other)
	}
	if got := ports(listen); got != "TCP 4801 and UDP 4801" {
		t.Errorf("ports: %q", got)
	}
}

func TestSetAnnounceKeepsTheRestOfTheConfig(t *testing.T) {
	addrs := []string{"/ip4/203.0.113.7/tcp/4801"}
	line := "announce = [\"/ip4/203.0.113.7/tcp/4801\"]"
	for name, c := range map[string]struct{ before, after string }{
		"the example":     {config.Example, strings.Replace(config.Example, "[p2p]\n", "[p2p]\n"+line+"\n", 1)},
		"no p2p section":  {"node_name = \"x\"\n", "node_name = \"x\"\n\n[p2p]\n" + line + "\n"},
		"announce is set": {"[p2p]\nmdns = false\n  announce = [\"/ip4/198.51.100.1/tcp/1\"] # old\n[relay]\ndaily_gb = 3\n", "[p2p]\nmdns = false\n" + line + "\n[relay]\ndaily_gb = 3\n"},
		"over several":    {"[p2p]\nannounce = [\n \"/ip4/198.51.100.1/tcp/1\",\n]\n", ""},
		"broken file":     {"[p2p\n", ""},
	} {
		dir := t.TempDir()
		p := filepath.Join(dir, "config.toml")
		if err := os.WriteFile(p, []byte(c.before), 0o600); err != nil {
			t.Fatal(err)
		}
		err := setAnnounce(dir, addrs)
		got, _ := os.ReadFile(p)
		if c.after == "" {
			if err == nil || string(got) != c.before || !strings.Contains(err.Error(), line) {
				t.Errorf("%s: error %v, file changed: %v", name, err, string(got) != c.before)
			}
			continue
		}
		if err != nil || string(got) != c.after {
			t.Errorf("%s: %v\n%s", name, err, got)
		}
		if st, _ := os.Stat(p); st.Mode().Perm() != 0o600 {
			t.Errorf("%s: mode %o", name, st.Mode().Perm())
		}
	}
}

// showUI hands the browser a private file and never the code as an
// argument; in a test the browser is a stand-in.
func TestShowUIUsesTheReplaceableBrowser(t *testing.T) {
	dir := t.TempDir()
	old := openInBrowser
	defer func() { openInBrowser = old }()
	var file, content string
	openInBrowser = func(f string) error {
		b, err := os.ReadFile(f)
		file, content = f, string(b)
		return err
	}
	showUI(dir, "127.0.0.1:1", "abcdef0123456789")
	if filepath.Dir(file) != dir || !strings.Contains(content, "#c=abcdef0123456789") {
		t.Errorf("file %q, content %q", file, content)
	}
	if _, err := os.Stat(file); err == nil {
		t.Error("the forwarding file was left")
	}
}

// The wizard's relay path looks at what the relay will serve before a
// service is offered, and at the environment before one is installed
// (the two findings of a later review, seen from the questions).
func TestSetupRelayChecksWhatTheServiceWillRun(t *testing.T) {
	// "relay allow" said yes, but the list a service would read is empty.
	dir := testDataDir(t)
	tw := newTestWiz(t, dir, "2\n"+testOwnerA+"\n\n\n", setupOpts{})
	tw.relayAllow = func(string, []string) error { return nil }
	err := tw.start()
	if err == nil || !strings.Contains(err.Error(), "no list of groups to serve") {
		t.Fatalf("error: %v", err)
	}
	if _, serr := os.Stat(filepath.Join(dir, roleFile)); serr == nil || len(tw.cmds) != 0 || strings.Contains(tw.out.String(), "Start the relay automatically") {
		t.Error("a relay with nothing to serve was set up")
	}

	// A setting that only this window has: the service is not installed,
	// the person is told which one, and how to start by hand.
	for _, role := range []string{"node", "relay"} {
		dir := testDataDir(t)
		tw := newTestWiz(t, dir, "", setupOpts{role: role, later: true, owners: []string{testOwnerA}, announce: []string{"93.184.216.34"}, service: "yes", open: "no", yes: true})
		tw.env = []string{"PIEDPEER_P2P_LISTEN=/ip4/0.0.0.0/tcp/1", "PIEDPEER_API_KEY=secret-value"}
		if err := tw.start(); err != nil {
			t.Fatal(err)
		}
		out := tw.out.String()
		testWant(t, out, "That did not work: these settings come from the environment of this window and a service would start without them: PIEDPEER_P2P_LISTEN, PIEDPEER_API_KEY.",
			"by hand, run this")
		if strings.Contains(out, "secret-value") || len(tw.cmds) != 0 {
			t.Errorf("%s: value shown or commands run: %q", role, tw.cmds)
		}
		if entries, _ := os.ReadDir(filepath.Join(tw.home, "Library")); len(entries) != 0 {
			t.Errorf("%s: a service file was written", role)
		}
	}
}

// Second finding of a later review on the relay path: what the relay
// serves was read with this window's environment on top, so the check
// could pass on a setting the service never gets. Now such a setting
// stops the relay path at its start: nothing is allowed, no role is
// written, no address is printed, no service is offered.
func TestSetupRelayStopsOnRelaySettingsOfTheWindow(t *testing.T) {
	for _, env := range [][]string{{"PIEDPEER_RELAY_GROUPS=" + testOwnerA}, {"PATH=/bin", "PIEDPEER_RELAY_MODE=groups"}} {
		for _, o := range []setupOpts{{}, {role: "relay", owners: []string{testOwnerA}, announce: []string{"93.184.216.34"}, service: "yes", yes: true}} {
			dir := testDataDir(t)
			tw := newTestWiz(t, dir, "2\n"+testOwnerA+"\n93.184.216.34\ny\n", o)
			tw.env = env
			err := tw.start()
			if err == nil || !strings.Contains(err.Error(), "PIEDPEER_RELAY_") || !strings.Contains(err.Error(), "the relay was not set up") {
				t.Fatalf("%v: error %v", env, err)
			}
			if strings.Contains(err.Error(), testOwnerA) {
				t.Error("the message holds the setting's value")
			}
			out := tw.out.String()
			if _, serr := os.Stat(filepath.Join(dir, roleFile)); serr == nil || len(tw.allowed) != 0 || len(tw.cmds) != 0 ||
				strings.Contains(out, "Give these addresses") || strings.Contains(out, "Start the relay automatically") || strings.Contains(out, "Paste the ID") {
				t.Errorf("%v: the relay path went on:\n%s", env, out)
			}
		}
	}
}

// A relay service that is installed and cannot be installed again (here:
// a setting of the window it would lose): the setup ends with an error
// and says that the old service keeps running as it was.
func TestSetupRelayReinstallRefusedIsAnError(t *testing.T) {
	dir := testDataDir(t)
	tw := newTestWiz(t, dir, "", setupOpts{role: "relay", owners: []string{testOwnerA}, announce: []string{"93.184.216.34"}, service: "yes", yes: true})
	if err := tw.start(); err != nil {
		t.Fatal(err)
	}
	plist := filepath.Join(tw.home, "Library", "LaunchAgents", app.Name+"-relay.plist")
	before, err := os.ReadFile(plist)
	if err != nil {
		t.Fatal(err)
	}
	tw2 := newTestWiz(t, dir, "", setupOpts{role: "relay", yes: true})
	tw2.home = tw.home
	tw2.env = []string{"PIEDPEER_P2P_ANNOUNCE=/ip4/93.184.216.35/tcp/4801"}
	err = tw2.start()
	if err == nil {
		t.Fatal("no error")
	}
	for _, want := range []string{"could not be installed again", "PIEDPEER_P2P_ANNOUNCE", "WARNING: the service installed before (" + plist + ") is still there and keeps running with its previous settings", "service remove --relay"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error lacks %q: %v", want, err)
		}
	}
	after, _ := os.ReadFile(plist)
	if !bytes.Equal(before, after) || len(tw2.cmds) != 0 || strings.Contains(tw2.out.String(), "Give these addresses") {
		t.Errorf("the old service was touched, or the setup went on: %q", tw2.cmds)
	}
}
