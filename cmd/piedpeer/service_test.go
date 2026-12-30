package main

import (
	"bytes"
	"encoding/xml"
	"errors"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/config"
)

func testService(t *testing.T, goos, role string, uid int) (*service, *[]string) {
	t.Helper()
	home := filepath.Join(t.TempDir(), "home of me")
	var cmds []string
	s := &service{goos: goos, home: home, uid: uid, exe: "/Users/Ann & Co/My \"Apps\"/piedpeer", dataDir: filepath.Join(t.TempDir(), "data <1>"),
		role: role, enginePath: "/opt/homebrew/Cellar/llama.cpp/1/bin/llama-server",
		environ: func() []string { return []string{"HOME=/x", "PIEDPEER_DATA_DIR=/y", "PATH=/bin"} },
		trusted: func(p string) (string, error) { return p, nil },
		allowed: func(string) ([]string, error) {
			return []string{"12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"}, nil
		},
		run: func(name string, args ...string) (string, error) {
			cmds = append(cmds, name+" "+strings.Join(args, " "))
			return "", nil
		}}
	return s, &cmds
}

// The whole launchd file, byte for byte: the program, the data directory,
// a PATH, the log. Paths with spaces and with characters XML reads
// specially arrive as they are. Nothing else is in it: no key, no token,
// no other environment.
func TestServicePlist(t *testing.T) {
	s, _ := testService(t, "darwin", "node", 501)
	s.dataDir = "/Users/Ann & Co/data <1>"
	got, err := s.file()
	if err != nil {
		t.Fatal(err)
	}
	const want = `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>piedpeer</string>
	<key>ProgramArguments</key>
	<array>
		<string>/Users/Ann &amp; Co/My &#34;Apps&#34;/piedpeer</string>
		<string>--data-dir</string>
		<string>/Users/Ann &amp; Co/data &lt;1&gt;</string>
		<string>run</string>
	</array>
	<key>EnvironmentVariables</key>
	<dict>
		<key>PATH</key>
		<string>/usr/bin:/bin:/usr/sbin:/sbin</string>
	</dict>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
	<key>ThrottleInterval</key>
	<integer>10</integer>
	<key>StandardOutPath</key>
	<string>/Users/Ann &amp; Co/data &lt;1&gt;/node.log</string>
	<key>StandardErrorPath</key>
	<string>/Users/Ann &amp; Co/data &lt;1&gt;/node.log</string>
</dict>
</plist>
`
	if string(got) != want {
		t.Errorf("plist:\n%s", got)
	}
	// It is well-formed XML, and the paths come out of it unchanged.
	var texts []string
	d := xml.NewDecoder(bytes.NewReader(got))
	d.Strict = false
	for {
		tok, err := d.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if c, ok := tok.(xml.CharData); ok && strings.TrimSpace(string(c)) != "" {
			texts = append(texts, string(c))
		}
	}
	all := strings.Join(texts, "\n")
	for _, p := range []string{s.exe, s.dataDir, s.logPath()} {
		if !strings.Contains(all, "\n"+p+"\n") {
			t.Errorf("%q does not come out of the file as it went in", p)
		}
	}
	p, _ := s.path()
	if p != filepath.Join(s.home, "Library", "LaunchAgents", "piedpeer.plist") {
		t.Errorf("path %q", p)
	}

	r, _ := testService(t, "darwin", "relay", 501)
	r.dataDir = s.dataDir
	got, _ = r.file()
	testWant(t, string(got), "<string>piedpeer-relay</string>", "\t\t<string>relay</string>\n\t</array>", "data &lt;1&gt;/relay.log")
}

func TestServiceUnit(t *testing.T) {
	s, _ := testService(t, "linux", "node", 1000)
	s.exe, s.dataDir = `/home/me/my apps/piedpeer`, `/home/me/100% "data" $HOME\x`
	got, err := s.file()
	if err != nil {
		t.Fatal(err)
	}
	const want = `[Unit]
Description=piedpeer node

[Service]
ExecStart="/home/me/my apps/piedpeer" --data-dir "/home/me/100%% \"data\" $$HOME\\x" run
Environment="PATH=/usr/bin:/bin:/usr/sbin:/sbin"
Restart=always
RestartSec=10
NoNewPrivileges=yes
UMask=0077

[Install]
WantedBy=default.target
`
	if string(got) != want {
		t.Errorf("user unit:\n%s", got)
	}
	if p, _ := s.path(); p != filepath.Join(s.home, ".config", "systemd", "user", "piedpeer.service") {
		t.Errorf("path %q", p)
	}

	// The relay's unit is one of the same user as well: there is no unit
	// of the whole system, and none that runs as root.
	r, _ := testService(t, "linux", "relay", 1000)
	r.exe, r.dataDir = "/home/relay/.local/bin/piedpeer", "/home/relay/.piedpeer"
	got, _ = r.file()
	const wantRelay = `[Unit]
Description=piedpeer relay

[Service]
ExecStart="/home/relay/.local/bin/piedpeer" --data-dir "/home/relay/.piedpeer" relay
Environment="PATH=/usr/bin:/bin:/usr/sbin:/sbin"
Restart=always
RestartSec=10
NoNewPrivileges=yes
UMask=0077

[Install]
WantedBy=default.target
`
	if string(got) != wantRelay {
		t.Errorf("relay unit:\n%s", got)
	}
	if p, _ := r.path(); p != filepath.Join(r.home, ".config", "systemd", "user", "piedpeer-relay.service") {
		t.Errorf("path %q", p)
	}
	for _, text := range []string{string(got), want} {
		for _, bad := range []string{"User=root", "multi-user.target", "/etc/systemd"} {
			if strings.Contains(text, bad) {
				t.Errorf("the unit holds %q", bad)
			}
		}
	}
}

// A path that cannot be written safely is refused, and another system
// gets a plain answer.
func TestServiceRefusals(t *testing.T) {
	for _, bad := range []string{"relative/piedpeer", "/a\nb/piedpeer", ""} {
		s, _ := testService(t, "darwin", "node", 501)
		s.exe = bad
		if _, err := s.file(); err == nil {
			t.Errorf("%q was written into a service file", bad)
		}
		if err := s.install(); err == nil {
			t.Errorf("%q: installed", bad)
		}
		testNoHalf(t, s.home)
	}
	s, cmds := testService(t, "windows", "node", 501)
	if err := s.install(); err == nil || !strings.Contains(err.Error(), "start it by hand") || len(*cmds) != 0 {
		t.Errorf("windows: %v %q", err, *cmds)
	}
}

// install, status and remove: the file, the commands given to the system
// (stand-ins here: nothing is loaded on this computer), and the data
// directory untouched.
func TestServiceInstallStatusRemove(t *testing.T) {
	for _, c := range []struct {
		goos, role string
		uid        int
		install    []string
		remove     []string
	}{
		{"darwin", "node", 501,
			[]string{"launchctl bootout gui/501/piedpeer", "launchctl bootstrap gui/501 {file}"},
			[]string{"launchctl bootout gui/501/piedpeer"}},
		{"linux", "node", 1000,
			[]string{"systemctl --user daemon-reload", "systemctl --user enable piedpeer.service", "systemctl --user restart piedpeer.service"},
			[]string{"systemctl --user disable --now piedpeer.service", "systemctl --user daemon-reload"}},
		{"linux", "relay", 1001,
			[]string{"systemctl --user daemon-reload", "systemctl --user enable piedpeer-relay.service", "systemctl --user restart piedpeer-relay.service"},
			[]string{"systemctl --user disable --now piedpeer-relay.service", "systemctl --user daemon-reload"}},
		{"darwin", "relay", 502,
			[]string{"launchctl bootout gui/502/piedpeer-relay", "launchctl bootstrap gui/502 {file}"},
			[]string{"launchctl bootout gui/502/piedpeer-relay"}},
	} {
		s, cmds := testService(t, c.goos, c.role, c.uid)
		s.dataDir = t.TempDir()
		keep := filepath.Join(s.dataDir, "identity.key")
		if err := os.WriteFile(keep, []byte("k"), 0o600); err != nil {
			t.Fatal(err)
		}
		file, _ := s.path()
		check := func(what string, want []string) {
			t.Helper()
			for i := range want {
				want[i] = strings.ReplaceAll(want[i], "{file}", file)
			}
			if strings.Join(*cmds, "|") != strings.Join(want, "|") {
				t.Errorf("%s %s, %s: commands %q, want %q", c.goos, c.role, what, *cmds, want)
			}
			*cmds = nil
		}
		var out bytes.Buffer
		if err := serviceDo(s, "status", &out); err != nil || !strings.Contains(out.String(), "Not installed.") {
			t.Errorf("status before: %v %q", err, out.String())
		}
		check("status before", nil)
		if err := serviceDo(s, "install", &out); err != nil {
			t.Fatal(err)
		}
		check("install", c.install)
		st, err := os.Stat(file)
		if err != nil || st.Mode().Perm() != 0o644 {
			t.Fatalf("service file: %v", err)
		}
		testWant(t, out.String(), "Service file: "+file, "service remove")
		if c.goos == "linux" {
			testWant(t, out.String(), "loginctl enable-linger")
		}
		// A second install writes the same file and starts it again.
		if err := s.install(); err != nil {
			t.Fatal(err)
		}
		check("install again", c.install)
		out.Reset()
		if err := serviceDo(s, "status", &out); err != nil || !strings.Contains(out.String(), "Installed ("+file+"), not running now.") {
			t.Errorf("status: %v %q", err, out.String())
		}
		*cmds = nil
		if err := serviceDo(s, "remove", &out); err != nil {
			t.Fatal(err)
		}
		check("remove", c.remove)
		if _, err := os.Stat(file); err == nil {
			t.Error("the service file is still there")
		}
		if _, err := os.Stat(keep); err != nil {
			t.Error("removing the service touched the data directory")
		}
		out.Reset()
		if err := serviceDo(s, "remove", &out); err != nil || !strings.Contains(out.String(), "No service is installed") {
			t.Errorf("remove twice: %v %q", err, out.String())
		}
		check("remove twice", nil)
		testNoHalf(t, s.home)
	}
	s, _ := testService(t, "darwin", "node", 501)
	if err := serviceDo(s, "start", io.Discard); err == nil {
		t.Error("an unknown service command was taken")
	}
}

// "running" reads the system's answer.
func TestServiceRunning(t *testing.T) {
	s, _ := testService(t, "darwin", "node", 501)
	s.run = func(string, ...string) (string, error) { return "gui/501/piedpeer = {\n\tstate = running\n}", nil }
	if !s.running() {
		t.Error("darwin: not running")
	}
	l, _ := testService(t, "linux", "node", 1000)
	l.run = func(string, ...string) (string, error) { return "active\n", nil }
	if !l.running() {
		t.Error("linux: not running")
	}
	l.run = func(string, ...string) (string, error) { return "inactive\n", os.ErrNotExist }
	if l.running() {
		t.Error("linux: running")
	}
}

// Finding of a later review (medium): a service of the whole system ran
// the program as root from wherever it was installed, so whoever could
// write to that file or a folder above it got root. Now no service runs
// as root, and a service is installed only when nobody but this user (or
// root) can replace the program: the one check of engine.TrustedPath,
// whose cases are tested there. Nothing is written and nothing is run
// when it is refused.
func TestServiceIsNotInstalledWhereTheProgramCanBeReplaced(t *testing.T) {
	const exe = "/home/me/.local/bin/piedpeer"
	for _, goos := range []string{"linux", "darwin"} {
		for _, role := range []string{"node", "relay"} {
			for name, c := range map[string]struct {
				uid  int
				fail string
				want string
			}{
				"nobody else can write": {1000, "", ""},
				"as root":               {0, "", "does not install a service that runs as root"},
				"somebody else can":     {1000, "the members of group 50 can write to /home/me/.local/bin (mode 775)", "no service is installed for " + exe + ": the members of group 50 can write to /home/me/.local/bin (mode 775)"},
			} {
				s, cmds := testService(t, goos, role, c.uid)
				s.exe, s.dataDir = exe, t.TempDir()
				asked := ""
				s.trusted = func(p string) (string, error) {
					if p != exe {
						return p, nil
					}
					asked = p
					if c.fail != "" {
						return "", errors.New(c.fail)
					}
					return p, nil
				}
				err := s.install()
				if c.want == "" {
					if err != nil || !s.installed() || len(*cmds) == 0 || asked != exe {
						t.Errorf("%s (%s, %s): %v, asked about %q", name, goos, role, err, asked)
					}
					continue
				}
				if err == nil || !strings.Contains(err.Error(), c.want) {
					t.Errorf("%s (%s, %s): %v", name, goos, role, err)
				}
				if s.installed() || len(*cmds) != 0 {
					t.Errorf("%s (%s, %s): a file was written or a command run: %q", name, goos, role, *cmds)
				}
				var out bytes.Buffer
				if err := serviceDo(s, "install", &out); err == nil || out.Len() != 0 {
					t.Errorf("%s: \"service install\" went on: %q", name, out.String())
				}
			}
		}
	}
	// The service as it is really made asks the real check, for this user.
	real, err := newService(t.TempDir(), "node")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := real.trusted("/bin/sh"); err != nil {
		t.Errorf("/bin/sh: %v", err)
	}
	if _, err := real.trusted(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Error("a file that is not there is trusted")
	}
}

// Finding of a later review (medium): a service starts with the config
// file alone, so a relay (or node) set up in a window with PIEDPEER_
// settings would have run with other, possibly weaker, settings than the
// person saw; and nothing looked at what the relay would serve. Now a
// service is not installed while such settings are in force (their names
// are said, never their values), and a relay's only with a list of
// groups, read as the service will read it.
func TestServiceRunsWithWhatThePersonSaw(t *testing.T) {
	for _, role := range []string{"node", "relay"} {
		for _, env := range [][]string{
			{"PIEDPEER_RELAY_MODE=groups"}, {"PIEDPEER_RELAY_GROUPS=12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"},
			{"PATH=/bin", "PIEDPEER_API_KEY=very-secret-value", "PIEDPEER_P2P_ANNOUNCE=/ip4/93.184.216.34/tcp/4801"}, {"PIEDPEER_MDNS=false"},
		} {
			s, cmds := testService(t, "linux", role, 1000)
			s.environ = func() []string { return env }
			err := s.install()
			if err == nil || s.installed() || len(*cmds) != 0 {
				t.Fatalf("%s, %v: installed", role, env)
			}
			for _, kv := range env {
				name, value, _ := strings.Cut(kv, "=")
				if strings.HasPrefix(name, "PIEDPEER_") != strings.Contains(err.Error(), name) {
					t.Errorf("%s: the message names the wrong settings: %v", name, err)
				}
				if strings.HasPrefix(name, "PIEDPEER_") && strings.Contains(err.Error(), value) {
					t.Errorf("the message holds the value of %s", name)
				}
			}
			if !strings.Contains(err.Error(), "a service would start without them") {
				t.Errorf("message: %v", err)
			}
		}
		// What does not change the node's settings does not stand in the way.
		s, _ := testService(t, "darwin", role, 501)
		s.environ = func() []string {
			return []string{"PIEDPEER_DATA_DIR=/x", "PIEDPEER_TTY=/dev/tty", "PIEDPEER_BASE_URL=https://x", "XPIEDPEER_API_KEY=1"}
		}
		if err := s.install(); err != nil {
			t.Errorf("%s: %v", role, err)
		}
	}
	// A relay with no list of groups is not started by a service; a node
	// has no such list and is.
	for _, c := range []struct {
		list []string
		err  error
		ok   bool
	}{{nil, nil, false}, {[]string{}, nil, false}, {nil, os.ErrPermission, false}, {[]string{"12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"}, nil, true}} {
		s, cmds := testService(t, "linux", "relay", 1000)
		asked := ""
		s.allowed = func(dir string) ([]string, error) { asked = dir; return c.list, c.err }
		err := s.install()
		if (err == nil) != c.ok || s.installed() != c.ok || (len(*cmds) > 0) != c.ok || asked != s.dataDir {
			t.Errorf("list %v, %v: error %v, commands %q", c.list, c.err, err, *cmds)
		}
		if !c.ok && c.err == nil && !strings.Contains(err.Error(), "has no list of groups to serve") {
			t.Errorf("message: %v", err)
		}
		n, _ := testService(t, "linux", "node", 1000)
		n.allowed = func(string) ([]string, error) { t.Error("a node was asked for a relay's list"); return nil, nil }
		if err := n.install(); err != nil {
			t.Error(err)
		}
	}
}

// The list as the relay has it: the entries of the config file and those
// of the list file that "relay allow" keeps. A relay with none serves
// nobody, so no service starts it.
func TestRelayAllowedReadsTheFilesAsAServiceWould(t *testing.T) {
	const id = "12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"
	for _, c := range []struct {
		cfg, list string
		want      int
	}{
		{"", "", 0},
		{"[relay]\nmode = \"groups\"\n", "", 0},
		{"[relay]\ngroups = [\"" + id + "\"]\n", "", 1},
		{"[relay]\nmode = \"groups\"\ngroups = [\"" + id + "\"]\n", "", 1},
		{"", id + "\n", 1},
	} {
		// What this window's environment says does not count: a service
		// has none of it (second finding of a later review on this).
		t.Setenv("PIEDPEER_RELAY_GROUPS", id+","+id)
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(c.cfg), 0o600); err != nil {
			t.Fatal(err)
		}
		if c.list != "" {
			if err := os.WriteFile(filepath.Join(dir, p2p.RelayAllowFile), []byte(c.list), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		got, err := relayAllowed(dir)
		if err != nil || len(got) != c.want {
			t.Errorf("%q %q: %v %v", c.cfg, c.list, got, err)
		}
	}
}

// Findings of a later review on the engine (medium, four times): its
// folder was first on the service's PATH and never looked at; the folders
// holding links on the way were not looked at; a path the config file
// named already was taken because a file was there; and a path that was
// not taken stayed in the config file, to be used later. Now the PATH is
// the system's folders alone, and ONE rule decides the engine in every
// case (pinEngine): the named path if the check passes, else the engine
// that was found if the check passes, else none, with the named path
// taken out of the file. The check itself is engine.TrustedPath, made
// again by the node each time it starts an engine.
func TestServiceEngineIsDecidedByOneCheck(t *testing.T) {
	// A layout like Homebrew's, with real links: bin/llama-server -> ../Cellar/2.0/llama-server.
	root := t.TempDir()
	if r, err := filepath.EvalSymlinks(root); err == nil {
		root = r
	}
	for _, d := range []string{"bin", "Cellar/1.0", "Cellar/2.0", "own"} {
		if err := os.MkdirAll(filepath.Join(root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	real, named, link := filepath.Join(root, "Cellar/2.0/llama-server"), filepath.Join(root, "own/llama-server"), filepath.Join(root, "bin/llama-server")
	gone := filepath.Join(root, "Cellar/1.0/llama-server") // where it was before an upgrade
	for _, f := range []string{real, named} {
		if err := os.WriteFile(f, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("../Cellar/2.0/llama-server", link); err != nil {
		t.Fatal(err)
	}
	const system = "/usr/bin:/bin:/usr/sbin:/sbin"
	bad := "the members of group 50 can write to it"
	for name, c := range map[string]struct {
		cfg      string            // the config file before
		found    string            // the engine on the window's PATH
		distrust map[string]string // path -> why the check fails
		role     string
		wantPath string // engine.llama_server_path afterwards
		wantCfg  string // "" = the file is as it was
		refused  bool
		says     []string
	}{
		"nothing named, found, trusted: the real file is written": {
			"[engine]\nparallel = 3\n", link, nil, "node", real, "[engine]\nllama_server_path = \"" + real + "\"\nparallel = 3\n", false,
			[]string{"The service uses the engine at " + real, "service install\" again"}},
		"named and trusted: kept, the found one is not looked at": {
			"[engine]\nllama_server_path = \"" + named + "\"\n", link, map[string]string{link: bad, real: bad}, "node", named, "", false, nil},
		"named, there, but NOT trusted; the found one is: replaced (flag 1)": {
			"[engine]\nllama_server_path = \"" + named + "\"\n", link, map[string]string{named: bad}, "node", real, "[engine]\nllama_server_path = \"" + real + "\"\n", false,
			[]string{"The config file named " + named + ", which is not used: " + bad, "The service uses the engine at " + real}},
		"named and not trusted, the found one neither: taken out (flag 2)": {
			"[engine]\nllama_server_path = \"" + named + "\"\nparallel = 3\n", link, map[string]string{named: bad, link: bad}, "node", "", "[engine]\nllama_server_path = \"\"\nparallel = 3\n", false,
			[]string{"The service runs WITHOUT an engine", "The config file named " + named + ", which is not used: " + bad, "The engine found at " + link + " is not used: " + bad, "That line of the config file was emptied."}},
		"named and not trusted, none found: taken out": {
			"[engine]\nllama_server_path = \"" + named + "\"\n", "", map[string]string{named: bad}, "node", "", "[engine]\nllama_server_path = \"\"\n", false,
			[]string{"The service runs WITHOUT an engine", "That line of the config file was emptied."}},
		"after an upgrade: the named file is gone, the new place is found": {
			"[engine]\nllama_server_path = \"" + gone + "\"\n", link, map[string]string{gone: gone + " is not there"}, "node", real, "[engine]\nllama_server_path = \"" + real + "\"\n", false,
			[]string{"The config file named " + gone + ", which is not used: " + gone + " is not there", "The service uses the engine at " + real}},
		"named, not trusted, and it cannot be taken out: no service": {
			"engine.llama_server_path = \"" + named + "\"\n", "", map[string]string{named: bad}, "node", named, "", true, nil},
		"nothing named, nothing found": {"", "", nil, "node", "", "", false, []string{"The service runs WITHOUT an engine", "None was found."}},
		"another kind of engine":       {"[engine]\nkind = \"fake\"\nllama_server_path = \"" + named + "\"\n", link, map[string]string{named: bad}, "node", named, "", false, nil},
		"a relay starts no engine":     {"[engine]\nllama_server_path = \"" + named + "\"\n", "", map[string]string{named: bad}, "relay", named, "", false, nil},
	} {
		for _, goos := range []string{"darwin", "linux"} {
			s, cmds := testService(t, goos, c.role, 501)
			s.dataDir = t.TempDir()
			s.enginePath = c.found
			cfgFile := filepath.Join(s.dataDir, "config.toml")
			if err := os.WriteFile(cfgFile, []byte(c.cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			// The stand-in for the check: it says no where the case says
			// so, and else gives the real file (the link leads to it).
			s.trusted = func(p string) (string, error) {
				if why, ok := c.distrust[p]; ok {
					return "", errors.New(why)
				}
				if p == link {
					return real, nil
				}
				return p, nil
			}
			err := s.install()
			if c.refused {
				if err == nil || s.installed() || len(*cmds) != 0 || !strings.Contains(err.Error(), "could not be taken out of the file, so no service is installed") {
					t.Errorf("%s (%s): %v", name, goos, err)
				}
			} else if err != nil || !s.installed() {
				t.Fatalf("%s (%s): %v", name, goos, err)
			}
			cfg, err := config.LoadFile(s.dataDir)
			if err != nil || cfg.Engine.LlamaServerPath != c.wantPath {
				t.Errorf("%s (%s): the config names %q, want %q (%v)", name, goos, cfg.Engine.LlamaServerPath, c.wantPath, err)
			}
			want := c.wantCfg
			if want == "" {
				want = c.cfg
			}
			if now, _ := os.ReadFile(cfgFile); string(now) != want {
				t.Errorf("%s (%s): config file:\n%s", name, goos, now)
			}
			hints := strings.Join(s.hints(), "\n")
			testWant(t, hints, c.says...)
			if c.says == nil && s.engineNote != "" {
				t.Errorf("%s (%s): said %q", name, goos, s.engineNote)
			}
			// The service file never knows of the engine.
			file, _ := s.file()
			if s.envPath() != system || strings.Contains(string(file), "llama") || strings.Contains(string(file), root) {
				t.Errorf("%s (%s): the service file knows of the engine:\n%s", name, goos, file)
			}
		}
	}
}
