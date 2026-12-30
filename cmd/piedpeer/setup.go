package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/LAB32-AI/PiedPeer/internal/api"
	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/node"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

// "setup" is the first-run assistant: a few questions in plain words that
// end with a working node (or relay). Every step writes its files whole
// when it is done, so leaving with Ctrl-C keeps what the finished steps
// made and nothing of the one that was left. Running it again shows what
// is there and goes on; a key or a config file is never replaced.

// errStopped: the input ended (Ctrl-D, a closed terminal) in a question.
var errStopped = errors.New("setup was stopped before its end; what was done so far is kept. Run \"" + app.Name + " setup\" again to go on")

// roleFile remembers in the data directory what this computer was set up as.
const roleFile = "setup.role"

type setupOpts struct {
	role       string // "node", "relay" or "" (ask)
	create     string
	createSet  bool
	inviteFile string
	later      bool
	owners     []string
	announce   []string
	service    string // "yes", "no" or "" (ask)
	open       string
	yes        bool // ask nothing: flags, then the defaults
}

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

func parseSetup(args []string) (setupOpts, error) {
	var o setupOpts
	fs := flag.NewFlagSet("setup", flag.ContinueOnError)
	fs.StringVar(&o.role, "role", "", "node or relay")
	fs.StringVar(&o.create, "create", "", "create a group with this name")
	fs.StringVar(&o.inviteFile, "invite-file", "", "join with the invitation in this file")
	fs.BoolVar(&o.later, "later", false, "no group now")
	fs.Var((*listFlag)(&o.owners), "owner", "relay: an ID from a group owner's Group page (may be repeated)")
	fs.Var((*listFlag)(&o.announce), "announce", "relay: this server's public address (may be repeated)")
	fs.StringVar(&o.service, "service", "", "yes or no: start automatically when the computer starts")
	fs.StringVar(&o.open, "open", "", "yes or no: open the control page at the end")
	fs.BoolVar(&o.yes, "yes", false, "ask nothing: take the flags, and the default for the rest")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	fs.Visit(func(f *flag.Flag) { o.createSet = o.createSet || f.Name == "create" })
	if fs.NArg() > 0 {
		return o, fmt.Errorf("setup: unexpected %q", fs.Arg(0))
	}
	if o.role != "" && o.role != "node" && o.role != "relay" {
		return o, errors.New("setup: --role is node or relay")
	}
	for _, v := range []string{o.service, o.open} {
		if v != "" && v != "yes" && v != "no" {
			return o, errors.New("setup: --service and --open take yes or no")
		}
	}
	n := 0
	for _, set := range []bool{o.createSet, o.inviteFile != "", o.later} {
		if set {
			n++
		}
	}
	if n > 1 {
		return o, errors.New("setup: give one of --create, --invite-file and --later")
	}
	if o.yes && o.role == "" {
		return o, errors.New("setup: --yes needs --role node or --role relay")
	}
	return o, nil
}

// wizard holds what "setup" talks to. Everything that reaches outside the
// data directory is a field, so that a test replaces it.
type wizard struct {
	c    *cli
	opts setupOpts
	in   *bufio.Reader // answers; nil when nobody is asked
	out  io.Writer
	// secret reads the invitation without showing it.
	secret func(prompt string) (string, error)

	goos       string
	lookPath   func(string) (string, error)
	run        func(name string, args ...string) (string, error)
	newService func(dataDir, role string) (*service, error)
	// startNode starts the node inside this program for the time of the
	// questions; stop ends it.
	startNode  func(dataDir string) (stop func(), err error)
	relayAllow func(dataDir string, ids []string) error
	localIPs   func() []net.IP
	openPage   func(dataDir, addr, code string)
	// foreground runs the node in this window with its page open.
	foreground func() error
	upWait     time.Duration // how long a started service may take to answer

	stop func() // the node this wizard started, if any
}

// setupCmd is "setup": the real terminal, the real system.
func (c *cli) setupCmd(args []string) error {
	o, err := parseSetup(args)
	if err != nil {
		return err
	}
	w := &wizard{c: c, opts: o, out: os.Stdout, goos: runtime.GOOS, lookPath: exec.LookPath, run: runCommand,
		newService: newService, startNode: startNodeHere, relayAllow: relayAllow, localIPs: localIPs,
		openPage: showUI, foreground: func() error { return c.runNode(true) }, upWait: 30 * time.Second}
	if !o.yes {
		// The questions are asked at the terminal also when standard input
		// is a pipe, as in "curl ... | sh".
		tty := os.Stdin
		if st, err := os.Stdin.Stat(); err != nil || st.Mode()&os.ModeCharDevice == 0 {
			f, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
			if err != nil {
				return fmt.Errorf("setup asks its questions at a terminal and found none. Run it in a terminal window, or answer with flags: %s setup --role node|relay ... --yes", app.Name)
			}
			defer f.Close()
			tty = f
		}
		w.in = bufio.NewReader(tty)
		w.secret = func(prompt string) (string, error) {
			restore, ok := hideInput(tty)
			if !ok {
				fmt.Fprint(w.out, prompt)
				return joinToken(nil, w.in, nil)
			}
			fmt.Fprint(w.out, prompt)
			tok, err := typedToken(tty)
			restore()
			fmt.Fprintln(w.out)
			return tok, err
		}
	}
	return w.start()
}

// relayAllow adds owner or group IDs to the list of groups this relay
// serves, through the program's own "relay allow" command.
func relayAllow(dataDir string, ids []string) error {
	return run(append([]string{"--data-dir", dataDir, "relay", "allow"}, ids...))
}

// startNodeHere runs the node inside this program. What it logs goes to
// node.log in the data directory, not between the questions.
func startNodeHere(dataDir string) (func(), error) {
	cfg, err := config.Load(dataDir)
	if err != nil {
		return nil, err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return nil, fmt.Errorf("config: log_level: %w", err)
	}
	logf, err := os.OpenFile(filepath.Join(dataDir, "node.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	n, err := node.New(cfg, slog.New(slog.NewTextHandler(logf, &slog.HandlerOptions{Level: level})), node.Options{})
	if err != nil {
		logf.Close()
		return nil, err
	}
	srv, err := api.New(n)
	if err == nil {
		err = srv.Start()
	}
	if err != nil {
		n.Close()
		logf.Close()
		return nil, fmt.Errorf("cannot listen on %s: %w", cfg.API.Listen, err)
	}
	n.StartEngines()
	return func() { srv.Close(); n.Close(); logf.Close() }, nil
}

func localIPs() []net.IP {
	var out []net.IP
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if ipn, ok := a.(*net.IPNet); ok {
			out = append(out, ipn.IP)
		}
	}
	return out
}

// ---------- asking ----------

func (w *wizard) say(format string, a ...any) { fmt.Fprintf(w.out, format+"\n", a...) }

// line reads one answer. The end of the input stops the setup.
func (w *wizard) line() (string, error) {
	s, err := w.in.ReadString('\n')
	if err != nil && s == "" {
		fmt.Fprintln(w.out)
		return "", errStopped
	}
	return strings.TrimSpace(s), nil
}

type option struct {
	text  string
	words []string // answers that mean this option, besides its number
}

// choose asks a question with numbered answers and returns the index of
// the one taken. Enter takes def. With flag >= 0 the answer was given on
// the command line; when nobody is asked, def is taken.
func (w *wizard) choose(question string, opts []option, def, flag int) (int, error) {
	w.say("\n%s", question)
	for i, o := range opts {
		w.say("  %d) %s", i+1, o.text)
	}
	if flag >= 0 || w.in == nil {
		if flag < 0 {
			flag = def
		}
		w.say("-> %d", flag+1)
		return flag, nil
	}
	nums := make([]string, len(opts))
	for i := range opts {
		nums[i] = strconv.Itoa(i + 1)
	}
	for {
		fmt.Fprintf(w.out, "Type %s or %s, then Enter [%d]: ", strings.Join(nums[:len(nums)-1], ", "), nums[len(nums)-1], def+1)
		a, err := w.line()
		if err != nil {
			return 0, err
		}
		a = strings.ToLower(strings.TrimSuffix(a, ")"))
		if a == "" {
			return def, nil
		}
		for i, o := range opts {
			if a == nums[i] {
				return i, nil
			}
			for _, word := range o.words {
				if a == word {
					return i, nil
				}
			}
		}
		w.say("That is not one of the answers.")
	}
}

// yesNo asks a yes-or-no question. flag is "yes", "no" or "" (ask);
// quiet is the answer when nobody is asked.
func (w *wizard) yesNo(question string, def bool, flag string, quiet bool) (bool, error) {
	hint := "[Y/n]"
	if !def {
		hint = "[y/N]"
	}
	if flag != "" || w.in == nil {
		a := quiet
		if flag != "" {
			a = flag == "yes"
		}
		w.say("\n%s -> %s", question, map[bool]string{true: "yes", false: "no"}[a])
		return a, nil
	}
	for {
		fmt.Fprintf(w.out, "\n%s %s: ", question, hint)
		a, err := w.line()
		if err != nil {
			return false, err
		}
		switch strings.ToLower(a) {
		case "":
			return def, nil
		case "y", "yes":
			return true, nil
		case "n", "no":
			return false, nil
		}
		w.say("Please answer yes or no.")
	}
}

// ---------- the flow ----------

func (w *wizard) start() error {
	defer func() {
		if w.stop != nil {
			w.stop()
		}
	}()
	w.say("%s %s setup", app.Name, app.Version)
	role := w.opts.role
	was := ""
	if b, err := os.ReadFile(filepath.Join(w.c.dataDir, roleFile)); err == nil {
		was = strings.TrimSpace(string(b))
	}
	if role == "" && (was == "node" || was == "relay") {
		role = was
	}
	if was != "" {
		w.say("\nThis was set up before, as %s. Nothing is started over: the key and the config file stay as they are.",
			map[string]string{"node": "a node of this computer", "relay": "a relay server"}[was])
		if w.opts.role == "" {
			w.say("(For the other kind, run: %s setup --role %s)", app.Name, map[string]string{"node": "relay", "relay": "node"}[was])
		}
	}
	if role == "" {
		i, err := w.choose("What do you want to set up?", []option{
			{"Use it on this computer (chat, share models with my group)", []string{"computer", "node", "use"}},
			{"A relay server for my group (needs a server with a public address)", []string{"relay", "server"}},
		}, 0, -1)
		if err != nil {
			return err
		}
		role = []string{"node", "relay"}[i]
	}
	if role == "relay" {
		return w.relay(was == "relay")
	}
	return w.node()
}

// prepare makes the data directory, the key and the config file when they
// are missing, as "init" does.
func (w *wizard) prepare() (*identity.Identity, error) {
	_, kerr := os.Stat(filepath.Join(w.c.dataDir, "identity.key"))
	id, _, err := w.c.prepare()
	if err != nil {
		return nil, err
	}
	w.say("\nData directory: %s", w.c.dataDir)
	if kerr != nil {
		w.say("A new key was made for this computer. Its ID: %s", id.ID)
	} else {
		w.say("This computer's ID: %s", id.ID)
	}
	return id, nil
}

func (w *wizard) setRole(role string) error {
	return writeFileAtomic(filepath.Join(w.c.dataDir, roleFile), []byte(role+"\n"), 0o600)
}

func (w *wizard) status() (*node.Status, error) {
	var s node.Status
	if err := w.c.call("GET", "/admin/status", nil, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// up makes sure a node answers: one that runs already, or one started
// here for the time of the questions.
func (w *wizard) up() (*node.Status, error) {
	if s, err := w.status(); err == nil {
		return s, nil
	}
	stop, err := w.startNode(w.c.dataDir)
	if err != nil {
		return nil, fmt.Errorf("the node could not be started: %w", err)
	}
	w.stop = stop
	return w.status()
}

func (w *wizard) down() {
	if w.stop != nil {
		w.stop()
		w.stop = nil
	}
}

func (w *wizard) node() error {
	if _, err := w.prepare(); err != nil {
		return err
	}
	if err := w.setRole("node"); err != nil {
		return err
	}
	cfg, err := config.Load(w.c.dataDir)
	if err != nil {
		return err
	}
	if err := w.engine(cfg); err != nil {
		return err
	}
	s, err := w.up()
	if err != nil {
		return err
	}
	if err := w.groups(s); err != nil {
		return err
	}

	// Starting by itself.
	svc, err := w.newService(w.c.dataDir, "node")
	if err != nil {
		return err
	}
	byItself := svc.installed()
	if _, perr := svc.path(); perr != nil {
		w.say("\n%v", perr)
	} else if byItself {
		w.say("\nIt already starts when this computer starts.")
		if w.stop != nil {
			// Installed but not running: started again below.
			w.down()
			if err := svc.install(); err != nil {
				w.say("It could not be started: %v", err)
			}
		}
	} else {
		yes, err := w.yesNo("Start it automatically when this computer starts? (recommended)", true, w.opts.service, true)
		if err != nil {
			return err
		}
		if yes {
			w.down()
			if err := svc.install(); err != nil {
				w.say("That did not work: %v", err)
			} else {
				byItself = true
				w.say("Done. It starts when this computer starts, and is starting now.")
				for _, h := range svc.hints() {
					w.say("  %s", h)
				}
			}
		}
	}
	running := w.stop == nil && w.waitUp(byItself)
	if byItself && !running {
		w.say("It does not answer yet. Give it a moment, then open its page with: %s ui", app.Name)
	}
	if !byItself {
		w.say("\nTo start it by hand, run this and leave the window open:  %s run --open", app.Name)
	}

	// The control page.
	w.say("\nThe control page is at http://%s/ui/ and opens only with a one-time link from this program: %s ui", cfg.API.Listen, app.Name)
	w.say("Know the limit: the member whose computer runs a model can read the prompt and the answer. Share only with people you trust.")
	if byItself && !running {
		return nil
	}
	open, err := w.yesNo("Open the page now?", true, w.opts.open, false)
	if err != nil {
		return err
	}
	if !open {
		return nil
	}
	if running {
		var out struct {
			Code string `json:"code"`
		}
		if err := w.c.call("POST", "/admin/ui/code", nil, &out); err != nil {
			return err
		}
		w.openPage(w.c.dataDir, cfg.API.Listen, out.Code)
		return nil
	}
	w.down()
	w.say("Starting it in this window. It runs until you press Ctrl-C or close the window.")
	return w.foreground()
}

// waitUp waits for a node that is not this wizard's own to answer.
func (w *wizard) waitUp(expected bool) bool {
	end := time.Now().Add(w.upWait)
	for {
		if _, err := w.status(); err == nil {
			return true
		}
		if !expected || time.Now().After(end) {
			return false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// engine looks for the program that runs models and says what to do when
// it is missing. Nothing is installed without a yes.
func (w *wizard) engine(cfg config.Config) error {
	if cfg.Engine.Kind != "llama-server" {
		return nil
	}
	find := func() bool {
		if p := cfg.Engine.LlamaServerPath; p != "" {
			st, err := os.Stat(p)
			return err == nil && !st.IsDir()
		}
		_, err := w.lookPath("llama-server")
		return err == nil
	}
	if find() {
		w.say("The engine that runs models (llama-server) was found.")
		return nil
	}
	w.say("\nThe engine \"llama-server\" was not found. It is the free program, from the llama.cpp project, that runs a model on this computer.")
	w.say("Without it you can still chat with models that other members run, and write messages; you cannot run a model here.")
	if p := cfg.Engine.LlamaServerPath; p != "" {
		w.say("The config file names it at %s, and nothing is there: an upgrade of llama.cpp may have moved it. It is looked for again when the service is installed (below, or: %s service install).", p, app.Name)
		return nil
	}
	if w.goos != "darwin" {
		w.say("To get it: install llama.cpp (a package of your system, or a release of the llama.cpp project) so that the command \"llama-server\" is found. Nothing is installed for you here.")
		return nil
	}
	if _, err := w.lookPath("brew"); err != nil {
		w.say("To get it: install Homebrew, then run: brew install llama.cpp   (and run \"%s setup\" again)", app.Name)
		return nil
	}
	yes, err := w.yesNo("Install it now with Homebrew? This runs: brew install llama.cpp", false, "", false)
	if err != nil {
		return err
	}
	if !yes {
		w.say("Not installed. Later: brew install llama.cpp")
		return nil
	}
	w.say("Installing; this can take a few minutes...")
	if out, err := w.run("brew", "install", "llama.cpp"); err != nil {
		w.say("Homebrew did not finish: %v\n%s", err, out)
	} else if find() {
		w.say("Installed.")
	} else {
		w.say("Homebrew finished, but llama-server is still not found on the PATH of this window. Open a new window and run \"%s setup\" again.", app.Name)
	}
	return nil
}

// groups is the step about the group: join, create, invite, or later.
func (w *wizard) groups(s *node.Status) error {
	owned := -1
	for i, g := range s.Groups {
		role := "you are a member"
		if g.Owned {
			role = "you own it"
			if owned < 0 {
				owned = i
			}
		}
		w.say("You are in the group %q (%s, %d member(s)).", g.Name, role, len(g.Members))
	}
	const join, create, invite, later = "join", "create", "invite", "later"
	var act string
	switch {
	case w.opts.createSet:
		act = create
	case w.opts.inviteFile != "":
		act = join
	case w.opts.later || w.in == nil:
		act = later
	case len(s.Groups) == 0:
		i, err := w.choose("Do you have an invitation?", []option{
			{"Yes, I have an invitation", []string{"yes", "y", "invitation"}},
			{"No, I want to create a new group", []string{"no", "n", "create", "new"}},
			{"Not now", []string{"later", "not now", "skip"}},
		}, 0, -1)
		if err != nil {
			return err
		}
		act = []string{join, create, later}[i]
	default:
		opts := []option{}
		acts := []string{}
		def := 0
		if owned >= 0 {
			opts = append(opts, option{fmt.Sprintf("Invite a friend to %q", s.Groups[owned].Name), []string{"invite"}})
			acts = append(acts, invite)
		}
		opts = append(opts, option{"Join another group with an invitation", []string{"join"}}, option{"Create another group", []string{"create"}}, option{"Nothing more", []string{"nothing", "no", "n"}})
		acts = append(acts, join, create, later)
		if owned < 0 || len(s.Groups[owned].Members) > 1 {
			def = len(opts) - 1
		}
		i, err := w.choose("What next?", opts, def, -1)
		if err != nil {
			return err
		}
		act = acts[i]
	}
	switch act {
	case join:
		return w.join()
	case create:
		return w.create()
	case invite:
		return w.invite(s.Groups[owned].ID, false)
	}
	if len(s.Groups) == 0 {
		w.say("No group for now. Later: run \"%s setup\" again, or use the control page.", app.Name)
	}
	return nil
}

func (w *wizard) join() error {
	var token string
	if f := w.opts.inviteFile; f != "" {
		fh, err := os.Open(f)
		if err != nil {
			return err
		}
		token, err = joinToken(nil, fh, nil)
		fh.Close()
		if err != nil {
			return err
		}
		if _, _, err := group.ParseInvite(token); err != nil {
			return fmt.Errorf("the file %s does not hold an invitation: %w", f, err)
		}
	} else {
		w.say("\nPaste the invitation you were sent: the long text that starts with \"inv1.\". The person who invited you must have their computer on.")
		for try := 0; ; try++ {
			t, err := w.secret("Paste it here and press Enter (it is not shown; Enter alone skips this): ")
			if errors.Is(err, errStopped) {
				return err
			}
			if t == "" {
				w.say("No invitation was given. Later: run \"%s setup\" again.", app.Name)
				return nil
			}
			if _, _, perr := group.ParseInvite(t); perr == nil {
				token = t
				break
			}
			// Neither the text nor a part of it is repeated.
			w.say("That is not a whole invitation (%d characters arrived). Copy all of it, from \"inv1.\" to its end, and paste again.", len(t))
			if try == 2 {
				w.say("Later: run \"%s setup\" again.", app.Name)
				return nil
			}
		}
	}
	w.say("Joining...")
	var out struct {
		GroupID string `json:"group_id"`
	}
	if err := w.c.call("POST", "/admin/group/join", map[string]any{"token": token}, &out); err != nil {
		w.say("Joining did not work: %v", err)
		w.say("The computer of the person who invited you must be on and reachable. Try again later with: %s setup", app.Name)
		if w.in == nil {
			return errors.New("the group was not joined")
		}
		return nil
	}
	g, err := w.c.pickGroup(out.GroupID)
	if err != nil {
		return err
	}
	w.say("You joined the group %q with %d member(s).", g.Name, len(g.Members))
	w.say("Its members cannot use your models until you choose them on the Group page.")
	return nil
}

func (w *wizard) create() error {
	name := w.opts.create
	if !w.opts.createSet {
		fmt.Fprint(w.out, "\nA name for the group [friends]: ")
		var err error
		if name, err = w.line(); err != nil {
			return err
		}
	}
	if name == "" {
		name = "friends"
	}
	var out struct {
		GroupID string `json:"group_id"`
	}
	if err := w.c.call("POST", "/admin/group/create", map[string]any{"name": name}, &out); err != nil {
		return fmt.Errorf("the group could not be created: %w", err)
	}
	w.say("The group %q is created. This computer is its owner: only it can invite and remove people.", name)
	return w.invite(out.GroupID, true)
}

// invite makes an invitation and prints the text to send. ask: the person
// is asked first; when nobody is asked, none is made, since an invitation
// is shown only to someone who wanted one.
func (w *wizard) invite(groupID string, ask bool) error {
	if ask {
		yes, err := w.yesNo("Create an invitation for a friend now?", true, "", false)
		if err != nil {
			return err
		}
		if !yes {
			w.say("Later: %s group invite --message   (or the Group page)", app.Name)
			return nil
		}
	}
	var out struct {
		Message string `json:"message"`
	}
	if err := w.c.call("POST", "/admin/group/invite", map[string]any{"group": groupID, "ttl_seconds": 24 * 3600, "uses": 1}, &out); err != nil {
		return fmt.Errorf("the invitation could not be created: %w", err)
	}
	w.say("\nSend your friend everything between the lines, in a private message:")
	w.say("----------------------------------------------------------------")
	fmt.Fprint(w.out, out.Message)
	w.say("----------------------------------------------------------------")
	w.say("Your computer must be on when they join. For another person, make another invitation.")
	return nil
}

// ---------- relay ----------

// typedIDs splits what was typed into IDs and checks each one: a group ID
// or the peer ID of a group's owner.
func typedIDs(text string) ([]string, error) {
	ids := strings.FieldsFunc(text, func(r rune) bool { return r == ' ' || r == ',' || r == '\t' || r == ';' })
	for i, id := range ids {
		if _, err := p2p.CheckRelayEntry(id); err != nil {
			return nil, fmt.Errorf("number %d of them is not an ID of a group or of its owner", i+1)
		}
	}
	return ids, nil
}

func (w *wizard) relay(again bool) error {
	if !again {
		w.say("\nA relay is a small server with a public address. It passes encrypted traffic between group members whose computers cannot reach each other directly.")
		w.say("Whoever runs it can see which computers connect, their IP addresses, when and how much data passes, and the group's list of member IDs. It can never read prompts, answers, messages or files.")
		w.say("It is private: it serves only the groups you name here, and nobody else.")
	}
	id, err := w.prepare()
	if err != nil {
		return err
	}
	svc, err := w.newService(w.c.dataDir, "relay")
	if err != nil {
		return err
	}
	// Settings of this window that say what the relay serves would be
	// gone in a service; nothing is set up on what they say.
	var relaySettings []string
	for _, name := range lostOverrides(svc.environ()) {
		if strings.HasPrefix(name, app.EnvPrefix+"RELAY_") {
			relaySettings = append(relaySettings, name)
		}
	}
	if len(relaySettings) > 0 {
		return fmt.Errorf("%s set(s) in this window what the relay serves, and a relay started later would not have it. Unset it (the groups are given here, by their ID), then run this again; the relay was not set up", strings.Join(relaySettings, ", "))
	}

	// Which groups.
	var ids []string
	if len(w.opts.owners) > 0 {
		if ids, err = typedIDs(strings.Join(w.opts.owners, " ")); err != nil {
			return fmt.Errorf("--owner: %w", err)
		}
	} else if w.in == nil {
		if !again {
			return errors.New("a relay serves only the groups it is told: give --owner ID (the ID from the group owner's Group page)")
		}
	} else {
		w.say("\nWhich group is this relay for? Ask the group's owner for the ID shown on their Group page, under Relays.")
		for {
			if again {
				fmt.Fprint(w.out, "Paste the ID of another group to add (several: with spaces between; Enter alone adds none): ")
			} else {
				fmt.Fprint(w.out, "Paste the ID (several: with spaces between), then Enter: ")
			}
			a, err := w.line()
			if err != nil {
				return err
			}
			if a == "" && again {
				break
			}
			if a == "" {
				w.say("An ID is needed: without one the relay serves nobody.")
				continue
			}
			if ids, err = typedIDs(a); err != nil {
				w.say("That does not look right: %v. An ID starts with \"12D3KooW\" and has no spaces inside.", err)
				continue
			}
			break
		}
	}
	if len(ids) > 0 {
		if err := w.relayAllow(w.c.dataDir, ids); err != nil {
			return fmt.Errorf("the relay could not be told which groups to serve, so it is not set up (%w)", err)
		}
		w.say("This relay now serves %d more group(s).", len(ids))
	}
	// What the relay will serve when it is started, as a service sees it.
	serves, err := svc.allowed(w.c.dataDir)
	if err != nil {
		return err
	}
	if len(serves) == 0 {
		return errors.New("this relay has no list of groups to serve, so it is not set up: a relay is started only for the groups it is told")
	}
	if err := w.setRole("relay"); err != nil {
		return err
	}

	// The public address, from the config file alone: what a relay
	// started by a service announces.
	cfg, err := config.LoadFile(w.c.dataDir)
	if err != nil {
		return err
	}
	if len(w.opts.announce) > 0 {
		var all []string
		for _, a := range w.opts.announce {
			addrs, err := announceAddrs(a, cfg.P2P.Listen)
			if err != nil {
				return fmt.Errorf("--announce: %w", err)
			}
			all = append(all, addrs...)
		}
		if err := setAnnounce(w.c.dataDir, all); err != nil {
			return err
		}
		cfg.P2P.Announce = all
	}
	public, other := relayAddrs(cfg, w.localIPs())
	for len(public) == 0 && w.in != nil {
		w.say("\nNo public address was found on this server, so computers on other networks could not reach the relay.")
		fmt.Fprint(w.out, "Type this server's public IP address or name (Enter alone skips this): ")
		a, err := w.line()
		if err != nil {
			return err
		}
		if a == "" {
			break
		}
		addrs, err := announceAddrs(a, cfg.P2P.Listen)
		if err != nil {
			w.say("That does not look right: %v", err)
			continue
		}
		if err := setAnnounce(w.c.dataDir, addrs); err != nil {
			return err
		}
		cfg.P2P.Announce = addrs
		public, other = relayAddrs(cfg, w.localIPs())
		if len(public) == 0 {
			w.say("That is not an address other networks can reach (it is a private or local one).")
		}
	}

	// Starting by itself.
	byItself := svc.installed()
	if _, perr := svc.path(); perr != nil {
		w.say("\n%v", perr)
	} else if byItself {
		// Started again, so that a new address or group counts.
		if err := svc.install(); err != nil {
			p, _ := svc.path()
			return fmt.Errorf("the relay's service could not be installed again: %w.\nWARNING: the service installed before (%s) is still there and keeps running with its previous settings; stop it with \"%s service remove --relay\" if those are wrong", err, p, app.Name)
		} else {
			w.say("\nThe relay already starts when this server starts; it was started again.")
		}
	} else {
		yes, err := w.yesNo("Start the relay automatically when this server starts? (recommended)", true, w.opts.service, true)
		if err != nil {
			return err
		}
		if yes {
			if err := svc.install(); err != nil {
				w.say("That did not work: %v", err)
			} else {
				byItself = true
				w.say("Done. The relay starts when this server starts, and is starting now.")
				for _, h := range svc.hints() {
					w.say("  %s", h)
				}
			}
		}
	}
	if !byItself {
		w.say("\nTo start the relay by hand, run this and leave it running:  %s relay", app.Name)
	}

	// What to hand over.
	w.say("")
	if len(public) == 0 {
		w.say("WARNING: no public address is known. Computers on other networks cannot use this relay until [p2p] announce in %s names one (run \"%s setup\" again).", filepath.Join(w.c.dataDir, "config.toml"), app.Name)
		public = other
	}
	w.say("Give these addresses to the group owner (they paste them on the Group page under Relays):")
	for _, a := range public {
		w.say("  %s/p2p/%s", a, id.ID)
	}
	w.say("Open these ports in the server's firewall: %s.", ports(cfg.P2P.Listen))
	w.say("Keep the file %s: it is this relay's identity. Without it the relay gets a new address, and the owner has to add that one.", filepath.Join(w.c.dataDir, "identity.key"))
	return nil
}

var portRe = regexp.MustCompile(`/(tcp|udp)/(\d+)`)

// ports names the ports of the listen addresses: "TCP 4801 and UDP 4801".
func ports(listen []string) string {
	var out []string
	for _, l := range listen {
		if m := portRe.FindStringSubmatch(l); m != nil {
			p := strings.ToUpper(m[1]) + " " + m[2]
			seen := false
			for _, have := range out {
				seen = seen || have == p
			}
			if !seen {
				out = append(out, p)
			}
		}
	}
	return strings.Join(out, " and ")
}

var hostRe = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9.-]{0,251}[a-zA-Z0-9])?$`)

// announceAddrs turns what a person gives as the server's public address
// (an IP address, a name, or a full address like /ip4/203.0.113.7/tcp/4801)
// into the addresses to announce: the given host with every port and
// protocol the relay listens on.
func announceAddrs(given string, listen []string) ([]string, error) {
	given = strings.TrimSpace(given)
	if strings.HasPrefix(given, "/") {
		if strings.Contains(given, "/p2p/") {
			return nil, errors.New("give the address without the /p2p/... part")
		}
		if _, err := p2p.PublicAddr(given); err != nil {
			return nil, errors.New("this is not an address like /ip4/203.0.113.7/tcp/4801")
		}
		return []string{given}, nil
	}
	head := ""
	if ip := net.ParseIP(given); ip != nil {
		if ip.To4() != nil {
			head = "/ip4/" + ip.String()
		} else {
			head = "/ip6/" + ip.String()
		}
	} else if hostRe.MatchString(given) && strings.Contains(given, ".") {
		head = "/dns4/" + strings.ToLower(given)
	} else {
		return nil, errors.New("this is neither an IP address (like 203.0.113.7) nor a name (like relay.example.org)")
	}
	var out []string
	for _, l := range listen {
		// "/ip4/0.0.0.0/tcp/4801" -> "", "ip4", "0.0.0.0", "tcp/4801"
		parts := strings.SplitN(l, "/", 4)
		if len(parts) != 4 || parts[1] != "ip4" && parts[1] != "ip6" {
			continue
		}
		a := head + "/" + parts[3]
		if _, err := p2p.PublicAddr(a); err != nil {
			continue
		}
		dup := false
		for _, have := range out {
			dup = dup || have == a
		}
		if !dup {
			out = append(out, a)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("the config file's [p2p] listen has no address to take the port from")
	}
	return out, nil
}

// relayAddrs lists the addresses a relay with this config is reached at:
// what it announces, and its listen addresses on this computer's own IP
// addresses. public are those other networks can dial, by the same test
// the relay uses when it starts.
func relayAddrs(cfg config.Config, ips []net.IP) (public, other []string) {
	var all []string
	all = append(all, cfg.P2P.Announce...)
	for _, l := range cfg.P2P.Listen {
		parts := strings.SplitN(l, "/", 4)
		if len(parts) != 4 {
			continue
		}
		if parts[2] != "0.0.0.0" && parts[2] != "::" {
			all = append(all, l)
			continue
		}
		for _, ip := range ips {
			if v4 := ip.To4() != nil; v4 == (parts[1] == "ip4") {
				all = append(all, "/"+parts[1]+"/"+ip.String()+"/"+parts[3])
			}
		}
	}
	seen := map[string]bool{}
	for _, a := range all {
		if seen[a] {
			continue
		}
		seen[a] = true
		if ok, err := p2p.PublicAddr(a); err != nil {
			continue
		} else if ok {
			public = append(public, a)
		} else {
			other = append(other, a)
		}
	}
	return public, other
}

// setAnnounce writes "announce" into the [p2p] section of the config file.
func setAnnounce(dataDir string, addrs []string) error {
	quoted := make([]string, len(addrs))
	for i, a := range addrs {
		quoted[i] = strconv.Quote(a)
	}
	return setConfigValue(dataDir, "p2p", "announce", "["+strings.Join(quoted, ", ")+"]", func(c config.Config) bool {
		return strings.Join(c.P2P.Announce, " ") == strings.Join(addrs, " ")
	})
}

// setConfigValue writes "key = value" into one section of the config file
// and leaves every other line as it is. value is TOML as it stands. The
// new file is checked (it must load, and took must say that the value
// arrived) before it takes the old one's place.
func setConfigValue(dataDir, section, key, value string, took func(config.Config) bool) error {
	p := filepath.Join(dataDir, "config.toml")
	b, err := os.ReadFile(p)
	if err != nil {
		return err
	}
	line := key + " = " + value
	lines := strings.Split(string(b), "\n")
	sec, end := -1, len(lines)
	for i, l := range lines {
		t := strings.TrimSpace(l)
		switch {
		case t == "["+section+"]":
			sec = i
		case sec >= 0 && end == len(lines) && strings.HasPrefix(t, "["):
			end = i
		}
	}
	byHand := fmt.Errorf("the setting could not be written into %s; put this line into its [%s] section yourself:\n  %s", p, section, line)
	if sec < 0 {
		lines = append(lines, "["+section+"]", line, "")
	} else {
		done := false
		for i := sec + 1; i < end; i++ {
			t := strings.TrimSpace(lines[i])
			if rest, ok := strings.CutPrefix(t, key); ok && strings.HasPrefix(strings.TrimSpace(rest), "=") {
				if strings.Contains(rest, "[") && !strings.Contains(rest, "]") {
					return byHand // a list over several lines
				}
				lines[i], done = line, true
			}
		}
		if !done {
			lines = append(lines[:sec+1], append([]string{line}, lines[sec+1:]...)...)
		}
	}
	text := strings.Join(lines, "\n")
	c := config.Default()
	if _, err := toml.Decode(text, &c); err != nil {
		return byHand
	}
	if err := c.Validate(); err != nil || !took(c) {
		return byHand
	}
	return writeFileAtomic(p, []byte(text), 0o600)
}
