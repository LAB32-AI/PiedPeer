package main

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

// runCommand runs another program (launchctl, systemctl, brew) and returns
// what it printed. A variable so that tests replace it: a test never loads
// a service or installs anything on the computer it runs on.
var runCommand = func(name string, args ...string) (string, error) {
	out, err := exec.Command(name, args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// service is the per-user background service that starts the node (or the
// relay) when the computer starts: a launchd user agent on macOS, a
// systemd unit on Linux. Its file holds the program's path, the data
// directory and a PATH; no key, no token and no other environment.
type service struct {
	goos    string // "darwin" or "linux"
	home    string
	uid     int
	exe     string // the installed program
	dataDir string
	role    string // "node" or "relay"
	// enginePath is the engine program found on this window's PATH. The
	// service is never left to find an engine by itself: install decides
	// which one it gets (pinEngine).
	enginePath string
	engineNote string // what install has to say about the engine
	run        func(name string, args ...string) (string, error)
	// What install looks at before it writes anything (safe).
	environ func() []string // this program's environment
	// trusted says why somebody else could replace the program at path
	// (engine.TrustedPath for this user): the one check for this
	// program and for the engine.
	trusted func(path string) (real string, err error)
	allowed func(dataDir string) ([]string, error) // the groups a relay here serves
}

// newService describes the service of this computer and data directory.
func newService(dataDir, role string) (*service, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	if p, err := filepath.EvalSymlinks(exe); err == nil {
		exe = p
	}
	s := &service{goos: runtime.GOOS, home: home, uid: os.Getuid(), exe: exe, dataDir: dataDir, role: role,
		run: runCommand, environ: os.Environ, allowed: relayAllowed}
	s.trusted = func(p string) (string, error) { return engine.TrustedPath(p, s.uid) }
	if p, err := exec.LookPath("llama-server"); err == nil && role == "node" {
		if abs, err := filepath.Abs(p); err == nil {
			s.enginePath = abs
		}
	}
	return s, nil
}

// name is the service's label (launchd) and unit name (systemd). It comes
// from the project name alone.
func (s *service) name() string {
	if s.role == "relay" {
		return app.Name + "-relay"
	}
	return app.Name
}

func (s *service) command() string {
	if s.role == "relay" {
		return "relay"
	}
	return "run"
}

// relayAllowed lists the groups the relay of this data directory serves,
// as the relay started by a service will see them: from the files of the
// data directory alone. An empty list means that the relay must not be
// started.
//
// The list is what "relay list" prints: the entries of the config file
// and of the list file that "relay allow" keeps.
var relayAllowed = func(dataDir string) ([]string, error) {
	// The files alone: nothing of this window's environment.
	cfg, err := config.LoadFile(dataDir)
	if err != nil {
		return nil, err
	}
	inFile, err := p2p.ReadRelayAllow(filepath.Join(dataDir, p2p.RelayAllowFile))
	if err != nil {
		return nil, err
	}
	return append(append([]string{}, cfg.Relay.Groups...), inFile...), nil
}

// pinEngine decides which engine the service gets, and writes it into the
// config file (engine.llama_server_path): a service must not look for the
// engine on a PATH that it does not have. One rule for every case, a
// first install and a later one alike:
//
//  1. the path the config file names, if the check (trusted) passes;
//  2. else the engine found on this window's PATH, if the check passes:
//     the real file the check arrived at is written into the config file;
//  3. else none: a path the config file names is taken out, so that
//     nothing untrusted waits there, and the service runs without an
//     engine. If it cannot be taken out, the install is refused.
//
// The node makes the same check again each time it starts an engine
// (engine.Llama), so a path that stops passing later is not run either.
// What happened is kept in engineNote, in plain words.
func (s *service) pinEngine() error {
	s.engineNote = ""
	if s.role != "node" {
		return nil
	}
	cfg, err := config.LoadFile(s.dataDir)
	if err != nil || cfg.Engine.Kind != "llama-server" {
		return nil
	}
	cfgFile := filepath.Join(s.dataDir, "config.toml")
	if _, err := os.Stat(cfgFile); errors.Is(err, os.ErrNotExist) {
		// No config file yet: the one "init" writes, so that there is a
		// place for the engine's path.
		if err := config.PrivateDir(s.dataDir); err != nil {
			return err
		}
		if err := writeFileAtomic(cfgFile, []byte(config.Example), 0o600); err != nil {
			return err
		}
	}
	set := func(path string) error {
		return setConfigValue(s.dataDir, "engine", "llama_server_path", strconv.Quote(path), func(c config.Config) bool { return c.Engine.LlamaServerPath == path })
	}
	was := cfg.Engine.LlamaServerPath
	why := "" // why the named path is not used
	if was != "" {
		if _, err := s.trusted(was); err == nil {
			return nil
		} else {
			why = fmt.Sprintf(" The config file named %s, which is not used: %v.", was, err)
		}
	}
	if s.enginePath != "" {
		// The check goes the way through the links and gives the real
		// file: that one is written, so that no link is left to follow.
		real, err := s.trusted(s.enginePath)
		if err == nil {
			if err := set(real); err != nil {
				return err
			}
			s.engineNote = fmt.Sprintf("The service uses the engine at %s; that path is now in %s (engine.llama_server_path).%s When an upgrade of llama.cpp moves the engine, run \"%s service install\" again.", real, cfgFile, why, app.Name)
			return nil
		}
		why += fmt.Sprintf(" The engine found at %s is not used: %v.", s.enginePath, err)
	}
	if was != "" {
		if err := set(""); err != nil {
			return fmt.Errorf("the engine the config file names must not be run by a service, and it could not be taken out of the file, so no service is installed.%s %w", why, err)
		}
		why += " That line of the config file was emptied."
	}
	if why == "" {
		why = " None was found. Install llama.cpp, then run \"" + app.Name + " service install\" again."
	}
	s.engineNote = "The service runs WITHOUT an engine: no model can be loaded here." + why
	return nil
}

// lostOverrides names the environment settings of this program that
// change what the node or relay does and that a service would not get: a
// service runs with the config file alone. Names only: a value may be a key.
func lostOverrides(environ []string) []string {
	var out []string
	for _, kv := range environ {
		name, _, _ := strings.Cut(kv, "=")
		for _, k := range config.EnvOverrides {
			if name == app.EnvPrefix+k {
				out = append(out, name)
			}
		}
	}
	return out
}

// safe says why the service must not be installed, before anything is
// written:
//   - never as root: a service that starts with the computer would run a
//     program with every right, for a job that needs none;
//   - not while environment settings are in force that the service would
//     lose, so that it never runs with other settings than the person saw;
//   - not when someone else could replace the program: the file and every
//     folder above it belong to this user or to root, and only their owner
//     can write to them;
//   - a relay only when it has a list of groups to serve.
func (s *service) safe() error {
	if s.uid == 0 {
		return fmt.Errorf("this is the administrator account (root), and %s does not install a service that runs as root. Make an ordinary account for it, log in as that account and run \"%s setup\" there", app.Name, app.Name)
	}
	if lost := lostOverrides(s.environ()); len(lost) > 0 {
		return fmt.Errorf("these settings come from the environment of this window and a service would start without them: %s. Put them into %s (or unset them), then run this again",
			strings.Join(lost, ", "), filepath.Join(s.dataDir, "config.toml"))
	}
	if _, err := s.trusted(s.exe); err != nil {
		return fmt.Errorf("no service is installed for %s: %w. Or install %s in a folder of your own (scripts/install.sh does), and run this again", s.exe, err, app.Name)
	}
	if s.role == "relay" {
		ids, err := s.allowed(s.dataDir)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return fmt.Errorf("the relay of %s has no list of groups to serve, and a relay is started only for the groups it is told. Run \"%s setup --role relay\" and give it the ID from the group owner's Group page", s.dataDir, app.Name)
		}
	}
	return nil
}

// path is the file the service is described in.
func (s *service) path() (string, error) {
	switch s.goos {
	case "darwin":
		return filepath.Join(s.home, "Library", "LaunchAgents", s.name()+".plist"), nil
	case "linux":
		return filepath.Join(s.home, ".config", "systemd", "user", s.name()+".service"), nil
	}
	return "", fmt.Errorf("starting automatically is not built for this system (%s); start it by hand: %s %s", s.goos, app.Name, s.command())
}

// logPath is where launchd writes what the program prints. Under systemd
// the journal keeps it.
func (s *service) logPath() string { return filepath.Join(s.dataDir, s.role+".log") }

// envPath is the PATH the service runs with: the system's own folders
// and nothing else. The engine is not found through it (pinEngine).
func (s *service) envPath() string { return "/usr/bin:/bin:/usr/sbin:/sbin" }

// file returns the content of the service's file.
func (s *service) file() ([]byte, error) {
	for _, p := range []string{s.exe, s.dataDir} {
		if !filepath.IsAbs(p) || strings.ContainsAny(p, "\n\r\x00") {
			return nil, fmt.Errorf("the path %q cannot be written into a service file", p)
		}
	}
	switch s.goos {
	case "darwin":
		return s.plist(), nil
	case "linux":
		return s.unit(), nil
	}
	_, err := s.path()
	return nil, err
}

func xmlText(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func (s *service) plist() []byte {
	var b strings.Builder
	str := func(v string) string { return "<string>" + xmlText(v) + "</string>" }
	b.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" +
		"<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n" +
		"<plist version=\"1.0\">\n<dict>\n")
	b.WriteString("\t<key>Label</key>\n\t" + str(s.name()) + "\n")
	b.WriteString("\t<key>ProgramArguments</key>\n\t<array>\n")
	for _, a := range []string{s.exe, "--data-dir", s.dataDir, s.command()} {
		b.WriteString("\t\t" + str(a) + "\n")
	}
	b.WriteString("\t</array>\n")
	b.WriteString("\t<key>EnvironmentVariables</key>\n\t<dict>\n\t\t<key>PATH</key>\n\t\t" + str(s.envPath()) + "\n\t</dict>\n")
	b.WriteString("\t<key>RunAtLoad</key>\n\t<true/>\n\t<key>KeepAlive</key>\n\t<true/>\n")
	b.WriteString("\t<key>ThrottleInterval</key>\n\t<integer>10</integer>\n")
	b.WriteString("\t<key>StandardOutPath</key>\n\t" + str(s.logPath()) + "\n")
	b.WriteString("\t<key>StandardErrorPath</key>\n\t" + str(s.logPath()) + "\n")
	b.WriteString("</dict>\n</plist>\n")
	return []byte(b.String())
}

// unitWord writes one word of a systemd command line or setting: in
// double quotes, with the characters systemd reads specially made plain.
func unitWord(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`, `$`, `$$`)
	return `"` + r.Replace(s) + `"`
}

func (s *service) unit() []byte {
	var b strings.Builder
	what := "node"
	if s.role == "relay" {
		what = "relay"
	}
	b.WriteString("[Unit]\nDescription=" + app.Name + " " + what + "\n")
	b.WriteString("\n[Service]\n")
	b.WriteString("ExecStart=" + unitWord(s.exe) + " --data-dir " + unitWord(s.dataDir) + " " + s.command() + "\n")
	b.WriteString("Environment=" + unitWord("PATH="+s.envPath()) + "\n")
	b.WriteString("Restart=always\nRestartSec=10\n")
	// The program and what it starts can never gain rights (no setuid
	// program helps them), and files they make are for this user alone.
	b.WriteString("NoNewPrivileges=yes\nUMask=0077\n")
	b.WriteString("\n[Install]\nWantedBy=default.target\n")
	return []byte(b.String())
}

// systemctl returns the arguments of a systemctl call for this unit: one
// of this user, never of the whole system.
func (s *service) systemctl(args ...string) []string {
	return append([]string{"--user"}, args...)
}

func (s *service) domain() string { return "gui/" + strconv.Itoa(s.uid) }

// installed says whether the service's file is there.
func (s *service) installed() bool {
	p, err := s.path()
	if err != nil {
		return false
	}
	_, err = os.Stat(p)
	return err == nil
}

// install writes the service's file and starts the service. The file is
// written whole or not at all.
func (s *service) install() error {
	p, err := s.path()
	if err != nil {
		return err
	}
	content, err := s.file()
	if err != nil {
		return err
	}
	if err := s.safe(); err != nil {
		return err
	}
	if err := s.pinEngine(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if err := writeFileAtomic(p, content, 0o644); err != nil {
		return err
	}
	switch s.goos {
	case "darwin":
		// A service of this name that is loaded is taken out first; that
		// fails when none is, which is the usual case.
		_, _ = s.run("launchctl", "bootout", s.domain()+"/"+s.name())
		if out, err := s.run("launchctl", "bootstrap", s.domain(), p); err != nil {
			return fmt.Errorf("the file %s was written, but launchctl could not load it: %v %s", p, err, out)
		}
	case "linux":
		if out, err := s.run("systemctl", s.systemctl("daemon-reload")...); err != nil {
			return fmt.Errorf("the file %s was written, but systemctl could not read it: %v %s", p, err, out)
		}
		if out, err := s.run("systemctl", s.systemctl("enable", s.name()+".service")...); err != nil {
			return fmt.Errorf("the file %s was written, but systemctl could not enable it: %v %s", p, err, out)
		}
		if out, err := s.run("systemctl", s.systemctl("restart", s.name()+".service")...); err != nil {
			return fmt.Errorf("the service is enabled, but systemctl could not start it: %v %s", err, out)
		}
	}
	return nil
}

// remove stops the service and deletes its file. The data directory is
// not touched.
func (s *service) remove() error {
	p, err := s.path()
	if err != nil {
		return err
	}
	if !s.installed() {
		return nil
	}
	switch s.goos {
	case "darwin":
		_, _ = s.run("launchctl", "bootout", s.domain()+"/"+s.name())
	case "linux":
		_, _ = s.run("systemctl", s.systemctl("disable", "--now", s.name()+".service")...)
	}
	if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if s.goos == "linux" {
		_, _ = s.run("systemctl", s.systemctl("daemon-reload")...)
	}
	return nil
}

// running asks the system whether the service runs now.
func (s *service) running() bool {
	switch s.goos {
	case "darwin":
		out, err := s.run("launchctl", "print", s.domain()+"/"+s.name())
		return err == nil && strings.Contains(out, "state = running")
	case "linux":
		out, err := s.run("systemctl", s.systemctl("is-active", s.name()+".service")...)
		return err == nil && strings.TrimSpace(out) == "active"
	}
	return false
}

// hints are the lines a person needs after the service was installed.
func (s *service) hints() []string {
	p, _ := s.path()
	out := []string{"Service file: " + p}
	if s.engineNote != "" {
		out = append(out, s.engineNote)
	}
	switch {
	case s.goos == "darwin":
		out = append(out, "What it prints: "+s.logPath())
	default:
		out = append(out, "What it prints: journalctl --user -u "+s.name(),
			"On a server, so that it also runs while you are not logged in, run once: loginctl enable-linger")
	}
	return append(out, "To stop starting it automatically: "+app.Name+" service remove"+map[bool]string{true: " --relay", false: ""}[s.role == "relay"])
}

// writeFileAtomic writes a file so that it is there whole or not at all:
// to a temporary file in the same directory, which is then renamed.
func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, err = f.Write(data)
	if err == nil {
		err = f.Chmod(mode)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// serviceCmd is "service install|remove|status [--relay]".
func (c *cli) serviceCmd(args []string, out io.Writer) error {
	relay, args := takeBool(args, "relay")
	if len(args) != 1 {
		return errors.New("usage: service install|remove|status [--relay]")
	}
	role := "node"
	if relay {
		role = "relay"
	}
	s, err := newService(c.dataDir, role)
	if err != nil {
		return err
	}
	return serviceDo(s, args[0], out)
}

func serviceDo(s *service, what string, out io.Writer) error {
	p, err := s.path()
	if err != nil {
		return err
	}
	switch what {
	case "install":
		if err := s.install(); err != nil {
			return err
		}
		fmt.Fprintf(out, "The %s now starts when this computer starts, and is started now.\n", s.role)
		for _, h := range s.hints() {
			fmt.Fprintln(out, "  "+h)
		}
		return nil
	case "remove":
		if !s.installed() {
			fmt.Fprintf(out, "No service is installed (%s is not there).\n", p)
			return nil
		}
		if err := s.remove(); err != nil {
			return err
		}
		fmt.Fprintf(out, "The %s no longer starts automatically, and was stopped. %s is removed; the data directory is untouched.\n", s.role, p)
		return nil
	case "status":
		if !s.installed() {
			fmt.Fprintf(out, "Not installed. (%s service install%s sets it up.)\n", app.Name, map[bool]string{true: " --relay", false: ""}[s.role == "relay"])
			return nil
		}
		state := "not running now"
		if s.running() {
			state = "running"
		}
		fmt.Fprintf(out, "Installed (%s), %s.\n", p, state)
		return nil
	}
	return errors.New("usage: service install|remove|status [--relay]")
}
