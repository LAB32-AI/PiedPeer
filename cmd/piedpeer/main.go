// Command node is the piedpeer node and its command-line interface.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"html"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/api"
	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/node"
)

const usage = `%[1]s %[2]s — share LLM weights and inference with a private group

Usage: %[1]s [--data-dir DIR] <command>

First steps
  setup                        asks a few questions and sets everything up: this computer
                               or a relay server, a group, starting automatically.
                               Without questions: setup --role node|relay
                               [--create NAME | --invite-file FILE | --later] [--owner ID]...
                               [--announce ADDR]... [--service yes|no] [--open yes|no] --yes
  service install|remove|status [--relay]
                               start the node (or the relay) when this computer starts

Node
  init                         create the data directory, key and config file
  run [--open]                 start the node (stays in the foreground); --open shows its page
  ui                           open the node's control page in your browser
  status                       show identity, group members and usage
  pause | resume               stop or restart sharing with peers at once

Relay (a server with a public address, run instead of a node; it serves only the
groups it was told, never everybody who knows its address)
  relay [--owner ID]... [--group ID]...
                               run the relay. --owner lets every group of that owner use
                               it, --group one group; both are remembered for the next start
  relay allow ID...            let an owner's groups (the owner's peer ID) or one group (its
                               ID) use this relay; a running relay takes it within seconds
  relay remove ID...           stop serving it; its members are disconnected
  relay list                   who this relay serves

Models
  model import FILE.gguf [--alias NAME] [--serve] [--license ID]
                               [--redistribution allowed|not_allowed|unknown]
                               [--origin-repo ORG/NAME --origin-revision COMMIT]
  model list                   models here and on connected group members
  model serve NAME             load a model so it can answer requests
  model stop NAME              unload it
  model pull NAME [--group G]  download a model from group members
  model alias ALIAS MODEL_ID [--force]
  model rm NAME_OR_MODEL_ID    delete a model's files and settings from this node

Groups (a node can be in several at once; G is a group's name or the end of its ID,
and can be left out while the node is in one group)
  group list                   every group this node is in
  group create [NAME] [--share-all]
                               start a private group owned by this node
  group join [--share-all]     reads the invite token from standard input, so that it
                               is not seen in the list of processes or kept in the
                               shell history. Pipe it in: "pbpaste | %[1]s group join"
                               (macOS, token copied) or "%[1]s group join < FILE".
                               Pasting at the prompt works too (macOS, Linux): the
                               token is not shown there.
                               "group join TOKEN" works as well
  group invite [--group G] [--ttl 24h] [--uses 1] [--message]
                               --message prints a short text to send as it is: what this
                               is, how to install, and the token
  group remove PEER_ID [--group G]
  group invites | group revoke INVITE_ID                    [--group G]
  group leave [--now]          leave a group; its owner closes it, and members are told
                               (those offline for up to 7 days, unless --now)  [--group G]
  group dismiss                clear the notices about groups that ended
  messages keep [DAYS]         how long this computer keeps messages (1 to 365 days)
  group relay add ADDRESS...   (owner) relays the whole group uses to get through NATs
  group relay remove RELAY_ID | group relay list            [--group G]

What a group gets from this computer (a new group gets nothing until you say so)
  group share MODEL [--no-download] | group unshare MODEL   [--group G]
  group share --all | group share --chosen                  [--group G]
  group pause | group resume   stop or restart sharing with one group  [--group G]
  group limits [--slots N] [--at-once N] [--per-minute N] [--tokens-per-day N] [--group G]
                               0 = this node's default, -1 = no limit (slots: 0 = no cap)
  group requests on|off        may this computer's own requests go to the group  [--group G]

The data directory defaults to ~/.%[1]s or $%[3]sDATA_DIR.

Know the limits:
  * The node that runs the model can read your prompt and the answer.
  * Checks that a remote node runs the right model are not built yet.
  * Use this only with people you trust. Public mode does not exist yet.
`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	global := flag.NewFlagSet(app.Name, flag.ContinueOnError)
	dataDir := global.String("data-dir", config.DefaultDataDir(), "data directory")
	global.Usage = func() { fmt.Fprintf(os.Stderr, usage, app.Name, app.Version, app.EnvPrefix) }
	if err := global.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	rest := global.Args()
	if len(rest) == 0 {
		global.Usage()
		return nil
	}
	dir, err := filepath.Abs(*dataDir)
	if err != nil {
		return err
	}
	c := &cli{dataDir: dir}
	cmd, rest := rest[0], rest[1:]
	switch cmd {
	case "help":
		global.Usage()
		return nil
	case "version":
		fmt.Println(app.Name, app.Version)
		return nil
	case "init":
		return c.init()
	case "setup":
		return c.setupCmd(rest)
	case "service":
		return c.serviceCmd(rest, os.Stdout)
	case "run":
		fs := flag.NewFlagSet("run", flag.ContinueOnError)
		open := fs.Bool("open", false, "open the control page in the browser once the node is up")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		return c.runNode(*open)
	case "ui":
		var out struct {
			Code string `json:"code"`
		}
		if err := c.call("POST", "/admin/ui/code", nil, &out); err != nil {
			return err
		}
		cfg, err := config.Load(c.dataDir)
		if err != nil {
			return err
		}
		showUI(c.dataDir, cfg.API.Listen, out.Code)
		return nil
	case "relay":
		return c.relay(rest, os.Stdout)
	case "status":
		return c.status()
	case "pause", "resume":
		var out map[string]bool
		if err := c.call("POST", "/admin/pause", map[string]bool{"paused": cmd == "pause"}, &out); err != nil {
			return err
		}
		if out["paused"] {
			fmt.Println("Sharing is paused. Peers get no new requests; your own requests still work.")
		} else {
			fmt.Println("Sharing is on.")
		}
		return nil
	case "model":
		return c.model(rest)
	case "group":
		return c.group(rest)
	case "messages":
		if len(rest) == 0 || rest[0] != "keep" || len(rest) > 2 {
			return errors.New("usage: messages keep [DAYS]")
		}
		if len(rest) == 2 {
			days, err := strconv.Atoi(rest[1])
			if err != nil {
				return errors.New("usage: messages keep [DAYS]")
			}
			if err := c.call("POST", "/admin/notes/settings", map[string]int{"keep_days": days}, nil); err != nil {
				return err
			}
		}
		var set struct {
			KeepDays int `json:"keep_days"`
		}
		if err := c.call("GET", "/admin/notes/settings", nil, &set); err != nil {
			return err
		}
		fmt.Printf("This computer keeps messages for %d day(s). Other members keep their copies as long as their own setting says.\n", set.KeepDays)
		return nil
	}
	return fmt.Errorf("unknown command %q; run %s help", cmd, app.Name)
}

// printGone prints groups this node closed and is still telling others
// about, and the notices about groups that ended for it.
func printGone(s *node.Status) {
	day := func(t int64) string { return time.Unix(t, 0).Format("2 Jan") }
	for _, c := range s.Closing {
		if !c.Relays && c.Waiting == 0 {
			fmt.Printf("Closed %q %s: every member was told; it is forgotten within a minute.\n", c.Name, tail(c.ID))
			continue
		}
		if c.Relays {
			fmt.Printf("Closed %q %s: a relay could not be reached yet; trying until %s (group leave --now --group %s stops that).\n", c.Name, tail(c.ID), day(c.Until), c.ID)
		} else {
			fmt.Printf("Closed %q %s: %d member(s) not told yet; trying until %s (group leave --now --group %s stops that).\n", c.Name, tail(c.ID), c.Waiting, day(c.Until), c.ID)
		}
	}
	for _, e := range s.Ended {
		why := "this node was removed from it by its owner"
		if e.Closed {
			why = "its owner closed it"
		}
		fmt.Printf("Group %q %s ended on %s: %s. (group dismiss clears these notices)\n", e.Name, tail(e.ID), day(e.At), why)
	}
}

func printRelays(s *node.Status) {
	if len(s.Relays) == 0 {
		fmt.Println("No relays.")
		return
	}
	for _, r := range s.Relays {
		state := "not connected"
		switch {
		case r.Reserved:
			state = "connected; others can reach this node through it"
		case r.Connected:
			state = "connected"
		}
		fmt.Printf("Relay     %s  %s\n", tail(r.ID), state)
		for _, a := range r.Addrs {
			fmt.Printf("            %s/p2p/%s\n", a, r.ID)
		}
	}
}

type cli struct {
	dataDir string
}

// prepare makes the data directory, the key and the config file when
// they are missing. What is there is never replaced.
func (c *cli) prepare() (id *identity.Identity, configFile string, err error) {
	if err := config.PrivateDir(c.dataDir); err != nil {
		return nil, "", err
	}
	if id, err = identity.LoadOrCreate(c.dataDir); err != nil {
		return nil, "", err
	}
	p := filepath.Join(c.dataDir, "config.toml")
	if _, err := os.Stat(p); errors.Is(err, os.ErrNotExist) {
		if err := writeFileAtomic(p, []byte(config.Example), 0o600); err != nil {
			return nil, "", err
		}
	}
	return id, p, nil
}

func (c *cli) init() error {
	id, p, err := c.prepare()
	if err != nil {
		return err
	}
	fmt.Println("Data directory:", c.dataDir)
	fmt.Println("Config file:   ", p)
	fmt.Println("Peer ID:       ", id.ID)
	return nil
}

// showUI opens the control page. The sign-in code must not appear in a
// process argument, where other users of the machine could read it, so the
// browser is given a private file that forwards to the page. The link is
// also printed: it works once and for two minutes, and is not the admin token.
// openInBrowser shows a local file in the user's browser. A variable so
// that tests replace it: a test never opens a browser.
var openInBrowser = func(file string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", file)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", file)
	default:
		cmd = exec.Command("xdg-open", file)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

// uiLinger is how long the browser gets to read the forwarding file.
var uiLinger = 5 * time.Second

func showUI(dataDir, addr, code string) {
	link := "http://" + addr + "/ui/#c=" + code
	// The code is hex and the address comes from our own config, but escape anyway.
	page := "<!DOCTYPE html><meta charset=\"utf-8\"><title>Opening…</title>" +
		"<meta http-equiv=\"refresh\" content=\"0;url=" + html.EscapeString(link) + "\">"
	f := filepath.Join(dataDir, "open-ui.html")
	opened := false
	if err := os.WriteFile(f, []byte(page), 0o600); err == nil {
		opened = openInBrowser(f) == nil
	}
	if opened {
		fmt.Fprintln(os.Stderr, "Opening the control page in your browser.")
	}
	fmt.Fprintf(os.Stderr, "If it did not open, paste this link into a browser on this computer (works once, for two minutes):\n  %s\n", link)
	// Give the browser time to read the file, then remove it.
	time.Sleep(uiLinger)
	_ = os.Remove(f)
}

func (c *cli) runNode(open bool) error {
	if err := c.init(); err != nil {
		return err
	}
	cfg, err := config.Load(c.dataDir)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return fmt.Errorf("config: log_level: %w", err)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if p, open := config.KeyFileOpen(c.dataDir); open {
		log.Warn("the config file holds a key and other users of this computer can read it; run \"chmod 600\" on it", "file", p)
	}
	n, err := node.New(cfg, log, node.Options{})
	if err != nil {
		return err
	}
	defer n.Close()
	srv, err := api.New(n)
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return fmt.Errorf("cannot listen on %s: %w", cfg.API.Listen, err)
	}
	defer srv.Close()
	n.StartEngines()
	fmt.Fprintf(os.Stderr, "\n  OpenAI-compatible API:  http://%s/v1\n  Peer ID:                %s\n  Routing policy:         %s\n\n"+
		"  The node that runs a model can read the prompt and the answer.\n  Share only with people you trust.\n\n",
		srv.Addr(), n.ID.ID, cfg.Routing.Policy)
	fmt.Fprintf(os.Stderr, "  Control page: run \"%s ui\" in another terminal.\n\n", app.Name)
	if open {
		if code, err := srv.NewUICode(); err == nil {
			go showUI(c.dataDir, srv.Addr(), code)
		}
	}
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
	log.Info("shutting down")
	return nil
}

// call talks to the running node's admin API on loopback.
func (c *cli) call(method, path string, in, out any) error {
	resp, err := c.do(method, path, in)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *cli) do(method, path string, in any) (*http.Response, error) {
	cfg, err := config.Load(c.dataDir)
	if err != nil {
		return nil, err
	}
	tok, err := api.AdminToken(c.dataDir)
	if err != nil {
		return nil, fmt.Errorf("no running node found for %s (start it with: %s run)", c.dataDir, app.Name)
	}
	var body io.Reader
	if in != nil {
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	} else if method == "POST" {
		body = strings.NewReader("{}")
	}
	req, err := http.NewRequest(method, "http://"+cfg.API.Listen+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("cannot reach the node at %s; is it running? (%s run)", cfg.API.Listen, app.Name)
	}
	if resp.StatusCode != 200 {
		defer resp.Body.Close()
		var e struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&e)
		if e.Error.Message == "" {
			e.Error.Message = resp.Status
		}
		return nil, errors.New(e.Error.Message)
	}
	return resp, nil
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func tail(id string) string {
	if len(id) > 8 {
		return "…" + id[len(id)-8:]
	}
	return id
}

func (c *cli) status() error {
	var s node.Status
	if err := c.call("GET", "/admin/status", nil, &s); err != nil {
		return err
	}
	fmt.Printf("Node      %s (%s %s)\n", s.Name, app.Name, s.Version)
	fmt.Printf("Peer ID   %s\n", s.PeerID)
	fmt.Printf("API       http://%s/v1\n", s.API)
	fmt.Printf("Engine    %s\n", s.Engine)
	fmt.Printf("Routing   %s\n", s.Policy)
	if s.Paused {
		fmt.Println("Sharing   PAUSED")
	} else {
		fmt.Println("Sharing   on")
	}
	for _, a := range s.Addrs {
		fmt.Printf("Address   %s\n", a)
	}
	printRelays(&s)
	if len(s.Groups) == 0 {
		fmt.Println("\nNot in a group. Create one (group create) or join one (group join).")
		return nil
	}
	names := map[string]string{}
	for _, g := range s.Groups {
		names[g.ID] = g.Name
		role := "member"
		if g.Owned {
			role = "owner"
		}
		share := "shares chosen models"
		if g.Set.ShareAll {
			share = "shares every model"
		}
		if g.Set.Paused {
			share = "sharing PAUSED"
		}
		fmt.Printf("\nGroup %q  …%s  (you: %s; %s)\n", g.Name, g.Short, role, share)
		for _, m := range g.Members {
			state := "offline"
			switch {
			case m.Self:
				state = "this node"
			case m.Connected && m.Relayed:
				state = "connected through a relay"
			case m.Connected:
				state = "connected"
			}
			role := ""
			if m.Owner {
				role = " (owner)"
			}
			fmt.Printf("  %-16s %s  %s%s\n", m.Name, m.ID, state, role)
		}
	}
	if len(s.Usage) > 0 {
		fmt.Println("\nUsage per group and peer (all time, counted by this node only)")
		for _, u := range s.Usage {
			fmt.Printf("  %-12s %s  served them: %d requests, %d tokens   used theirs: %d requests, %d tokens\n",
				names[u.Group], tail(u.PeerID), u.ServedRequests, u.ServedTokens, u.UsedRequests, u.UsedTokens)
		}
	}
	return nil
}

// takeFlag removes "--name value" or "--name=value" from args and returns
// the value.
func takeFlag(args []string, name string) (string, []string) {
	var rest []string
	val := ""
	for i := 0; i < len(args); i++ {
		a := strings.TrimPrefix(args[i], "-")
		a = strings.TrimPrefix(a, "-")
		switch {
		case args[i] != a && a == name && i+1 < len(args):
			val = args[i+1]
			i++
		case args[i] != a && strings.HasPrefix(a, name+"="):
			val = strings.TrimPrefix(a, name+"=")
		default:
			rest = append(rest, args[i])
		}
	}
	return val, rest
}

// takeBool removes "--name" from args and reports whether it was there.
func takeBool(args []string, name string) (bool, []string) {
	var rest []string
	found := false
	for _, a := range args {
		if a == "--"+name || a == "-"+name {
			found = true
		} else {
			rest = append(rest, a)
		}
	}
	return found, rest
}

// joinToken returns the invite token for "group join": its argument, or,
// with no argument or "-", one line read from in. Read that way the token
// is not an argument of the process, where other users of the computer
// could see it, and is not kept in the shell history. prompt is where the
// user is asked for the token; nil when nobody is typing.
func joinToken(args []string, in io.Reader, prompt io.Writer) (string, error) {
	if len(args) > 1 {
		return "", errors.New("usage: group join [TOKEN] [--share-all]   (without TOKEN it is read from standard input)")
	}
	if len(args) == 1 && args[0] != "-" {
		return args[0], nil
	}
	if prompt != nil {
		fmt.Fprintf(prompt, "A terminal line takes %d characters on macOS: a longer token cannot be pasted here.\n"+
			"Press Ctrl-C and pipe it instead:  pbpaste | %s group join   or   %s group join < FILE\n"+
			"Paste the invite token and press Enter: ", terminalLine, app.Name, app.Name)
	}
	// A token is at most group.MaxTokenLen bytes; a little more is read so
	// that spaces around it and the end of the line fit.
	line, err := bufio.NewReader(io.LimitReader(in, group.MaxTokenLen+64)).ReadString('\n')
	if err != nil && err != io.EOF {
		return "", fmt.Errorf("could not read the invite token: %w", err)
	}
	token := strings.TrimSpace(line)
	switch {
	case token == "":
		return "", errors.New("no invite token was given")
	case len(token) > group.MaxTokenLen || (err == io.EOF && len(line) == group.MaxTokenLen+64):
		return "", errors.New("this is too long for an invite token")
	}
	return token, nil
}

// typedToken reads the invite token for "group join" from a terminal
// whose input is hidden (hideInput): the bytes come as they are typed or
// pasted, so the keys that correct a line are handled here. The token
// ends at Enter or Ctrl-D. No more than a token can be long is kept; what
// follows is read to the end of the line and dropped, so that it does not
// stay in the terminal for the shell.
func typedToken(in io.Reader) (string, error) {
	const most = group.MaxTokenLen + 64
	var line []byte
	long := false
	buf := make([]byte, 4096)
read:
	for {
		n, err := in.Read(buf)
		for _, b := range buf[:n] {
			switch b {
			case '\n', '\r', 4: // Enter, Ctrl-D
				break read
			case 0x7f, '\b': // Backspace
				if len(line) > 0 {
					line = line[:len(line)-1]
				}
			case 0x15: // Ctrl-U: the whole line
				line, long = line[:0], false
			default:
				if len(line) < most {
					line = append(line, b)
				} else {
					long = true
				}
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", fmt.Errorf("could not read the invite token: %w", err)
		}
	}
	token := strings.TrimSpace(string(line))
	switch {
	case token == "":
		return "", errors.New("no invite token was given")
	case long || len(token) > group.MaxTokenLen:
		return "", errors.New("this is too long for an invite token")
	}
	return token, nil
}

// terminalLine is how many characters a line typed or pasted at a
// terminal holds on macOS. What is pasted beyond them is dropped, the
// Enter key included. (Linux: 4,095.)
const terminalLine = 1023

// pastedToken looks at a token that was read at a terminal before it is
// sent to the node: one that cannot be an invite was most likely cut by
// the terminal, and the user is told how to pass it whole. The token, or
// a part of it, is never in the message.
func pastedToken(token string) error {
	_, _, err := group.ParseInvite(token)
	if err == nil {
		return nil
	}
	pipe := fmt.Sprintf("pipe it instead: pbpaste | %s group join   (or: %s group join < FILE)", app.Name, app.Name)
	if len(token) >= terminalLine {
		return fmt.Errorf("the token looks cut off: %d characters arrived, and a terminal line takes no more than %d on macOS; %s", len(token), terminalLine, pipe)
	}
	return fmt.Errorf("%w. If the token is longer than what arrived here (%d characters), the paste was cut off; %s", err, len(token), pipe)
}

// pickGroup finds the group a user named in the node's status, with the
// same rules the node uses.
func (c *cli) pickGroup(ref string) (*node.GroupView, error) {
	var s node.Status
	if err := c.call("GET", "/admin/status", nil, &s); err != nil {
		return nil, err
	}
	if len(s.Groups) == 0 {
		return nil, errors.New("this node is not in a group")
	}
	if ref == "" {
		if len(s.Groups) == 1 {
			return &s.Groups[0], nil
		}
		return nil, errors.New("this node is in several groups; add --group NAME (see: group list)")
	}
	// A name is chosen by a group's owner and never stands in for an ID:
	// the same rules as the node's own lookup (group.Set.Resolve).
	if _, err := group.OwnerOf(ref); err == nil {
		for i := range s.Groups {
			if s.Groups[i].ID == ref {
				return &s.Groups[i], nil
			}
		}
		return nil, fmt.Errorf("no group with that ID (see: group list)")
	}
	var hit []*node.GroupView
	byID, byName := false, false
	for i := range s.Groups {
		g := &s.Groups[i]
		switch {
		case len(ref) >= 4 && strings.HasSuffix(g.ID, ref):
			byID = true
			hit = append(hit, g)
		case g.Name == ref:
			byName = true
			hit = append(hit, g)
		}
	}
	if byID && byName {
		return nil, errors.New("this fits one group's ID and another group's name; use the group's full ID (see: status)")
	}
	switch len(hit) {
	case 0:
		return nil, fmt.Errorf("no group %q (see: group list)", ref)
	case 1:
		return hit[0], nil
	}
	return nil, errors.New("several groups match; use the end of the group's ID (see: group list)")
}

func (c *cli) model(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: model import|list|serve|stop|pull|alias|rm")
	}
	sub, args := args[0], args[1:]
	switch sub {
	case "import":
		fs := flag.NewFlagSet("model import", flag.ContinueOnError)
		var req node.ImportRequest
		fs.StringVar(&req.Alias, "alias", "", "friendly name")
		fs.StringVar(&req.Name, "name", "", "name stored in the manifest (default: file name)")
		fs.StringVar(&req.License, "license", "", "license identifier, e.g. apache-2.0")
		fs.StringVar(&req.Redistribution, "redistribution", "", "allowed, not_allowed or unknown")
		fs.StringVar(&req.OriginRepo, "origin-repo", "", "Hugging Face repo the file came from")
		fs.StringVar(&req.OriginRevision, "origin-revision", "", "exact commit of that repo")
		fs.BoolVar(&req.Serve, "serve", false, "load the model after importing")
		file, err := parseOneArg(fs, args, "FILE.gguf")
		if err != nil {
			return err
		}
		if req.Path, err = filepath.Abs(file); err != nil {
			return err
		}
		fmt.Println("Hashing and importing; this reads the whole file once...")
		var v node.ModelView
		if err := c.call("POST", "/admin/models/import", req, &v); err != nil {
			return err
		}
		fmt.Printf("Imported %s\n  ModelID  %s\n  %s, %s, %d parameters, context %d, %.1f MB\n  license: %s (redistribution: %s)\n",
			strings.Join(v.Names, ", "), v.ID, v.Architecture, v.Quantization, v.Parameters, v.Context,
			float64(v.SizeBytes)/(1<<20), orDash(v.License), v.Redistribute)
		if v.Serving {
			fmt.Println("  loaded and serving")
		} else {
			fmt.Printf("  not loaded; run: %s model serve %s\n", app.Name, v.Names[0])
		}
		return nil
	case "list":
		var views []node.ModelView
		if err := c.call("GET", "/admin/models", nil, &views); err != nil {
			return err
		}
		if len(views) == 0 {
			fmt.Println("No models here or on connected group members.")
			return nil
		}
		fmt.Printf("%-28s %-13s %-18s %-9s %-9s %s\n", "NAME", "MODEL ID", "WHERE", "SIZE", "QUANT", "STATE")
		for _, v := range views {
			where := "this node"
			if v.Where != "local" {
				where = v.WhereName + " " + tail(v.Where)
			}
			state := "files only"
			switch {
			case v.Serving:
				state = fmt.Sprintf("serving (%d free slot(s) for peers)", v.FreeSlots)
			case !v.Complete:
				state = "incomplete"
			case v.State != "":
				state = v.State
			}
			name := strings.Join(v.Names, ",")
			if name == "" {
				name = "-"
			}
			fmt.Printf("%-28s %-13s %-18s %-9s %-9s %s\n", name, short(v.ID), where,
				fmt.Sprintf("%.0f MB", float64(v.SizeBytes)/(1<<20)), orDash(v.Quantization), state)
		}
		return nil
	case "serve", "stop":
		if len(args) != 1 {
			return fmt.Errorf("usage: model %s NAME", sub)
		}
		if sub == "serve" {
			fmt.Println("Loading the model...")
		}
		if err := c.call("POST", "/admin/models/serve", map[string]any{"model": args[0], "serve": sub == "serve"}, nil); err != nil {
			return err
		}
		if sub == "serve" {
			fmt.Println("Model is loaded and serving.")
		} else {
			fmt.Println("Model unloaded.")
		}
		return nil
	case "rm":
		if len(args) != 1 {
			return errors.New("usage: model rm NAME_OR_MODEL_ID")
		}
		// The node deletes by ModelID only; a name is looked up here.
		var views []node.ModelView
		if !manifest.ValidID(args[0]) {
			if err := c.call("GET", "/admin/models", nil, &views); err != nil {
				return err
			}
		}
		id := ""
		if manifest.ValidID(args[0]) {
			id = args[0] // also a model whose record cannot be listed any more
		}
		for _, v := range views {
			for _, name := range v.Names {
				if v.Where == "local" && name == args[0] {
					id = v.ID
				}
			}
		}
		if id == "" {
			return fmt.Errorf("no model on this node is named %q (see: model list)", args[0])
		}
		if err := c.call("DELETE", "/admin/models/"+id, nil, nil); err != nil {
			return err
		}
		fmt.Printf("Model %s removed: its files, names and sharing settings.\n", short(id))
		return nil
	case "alias":
		fs := flag.NewFlagSet("model alias", flag.ContinueOnError)
		force := fs.Bool("force", false, "move the alias if it points to another model")
		if err := fs.Parse(reorder(args)); err != nil {
			return err
		}
		if fs.NArg() != 2 {
			return errors.New("usage: model alias ALIAS MODEL_ID [--force]")
		}
		return c.call("POST", "/admin/models/alias", map[string]any{"alias": fs.Arg(0), "model": fs.Arg(1), "force": *force}, nil)
	case "pull":
		grp, args := takeFlag(args, "group")
		if len(args) != 1 {
			return errors.New("usage: model pull NAME [--group G]")
		}
		fmt.Println("Note: group members you download from see your IP address.")
		resp, err := c.do("POST", "/admin/models/pull", map[string]string{"model": args[0], "group": grp})
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		var last node.PullProgress
		for sc.Scan() {
			var p node.PullProgress
			if json.Unmarshal(sc.Bytes(), &p) != nil {
				continue
			}
			if p.Error != "" {
				fmt.Println()
				return errors.New(p.Error)
			}
			last = p
			pct := 0.0
			if p.TotalBytes > 0 {
				pct = 100 * float64(p.DoneBytes) / float64(p.TotalBytes)
			}
			via := ""
			if p.Relayed > 0 {
				via = fmt.Sprintf(" (%d through a relay)", p.Relayed)
			}
			fmt.Printf("\r  %5.1f%%  %d / %d MB  from %d member(s)%s  rejected pieces: %d   ",
				pct, p.DoneBytes>>20, p.TotalBytes>>20, p.Sources, via, p.BadPieces)
		}
		fmt.Println()
		if !last.Done {
			return errors.New("download ended without finishing; run the command again to resume")
		}
		ref := last.Alias
		if ref == "" {
			ref = last.ModelID
			fmt.Printf("No local name was set. Choose one with: %s model alias NAME %s\n", app.Name, last.ModelID)
		}
		fmt.Printf("Downloaded and verified %s\n  ModelID  %s\n  run: %s model serve %s\n", last.Name, last.ModelID, app.Name, ref)
		return nil
	}
	return fmt.Errorf("unknown model command %q", sub)
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// reorder moves flags before positional arguments so both orders work.
func reorder(args []string) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if strings.HasPrefix(a, "-") {
			flags = append(flags, a)
			// a flag with a separate value: "--alias name"
			if !strings.Contains(a, "=") && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") &&
				a != "--serve" && a != "-serve" && a != "--force" && a != "-force" {
				flags = append(flags, args[i+1])
				i++
			}
		} else {
			pos = append(pos, a)
		}
	}
	return append(flags, pos...)
}

func parseOneArg(fs *flag.FlagSet, args []string, what string) (string, error) {
	if err := fs.Parse(reorder(args)); err != nil {
		return "", err
	}
	if fs.NArg() != 1 {
		return "", fmt.Errorf("expected exactly one %s", what)
	}
	return fs.Arg(0), nil
}

func (c *cli) group(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: group list|create|join|invite|remove|invites|revoke|leave|relay|share|unshare|pause|resume|limits|requests")
	}
	sub, args := args[0], args[1:]
	grp, args := takeFlag(args, "group")
	switch sub {
	case "list":
		var s node.Status
		if err := c.call("GET", "/admin/status", nil, &s); err != nil {
			return err
		}
		if len(s.Groups) == 0 {
			fmt.Println("Not in a group. Create one (group create) or join one (group join).")
		}
		for _, g := range s.Groups {
			role := "member"
			if g.Owned {
				role = "owner"
			}
			shared := 0
			for _, m := range g.Models {
				if m.Use || m.Download {
					shared++
				}
			}
			state := fmt.Sprintf("shares %d of %d models", shared, len(g.Models))
			if g.Set.Paused {
				state += ", PAUSED"
			}
			fmt.Printf("%-20q …%s  %-6s  %d of %d online  %s  unread messages: %d\n", g.Name, g.Short, role, g.Online, len(g.Members)-1, state, g.Unread)
		}
		printGone(&s)
		return nil
	case "dismiss":
		return c.call("POST", "/admin/group/ended/dismiss", map[string]string{}, nil)
	case "create":
		all, args := takeBool(args, "share-all")
		name := "friends"
		if len(args) > 0 {
			name = strings.Join(args, " ")
		}
		if err := c.call("POST", "/admin/group/create", map[string]any{"name": name, "share_all": all}, nil); err != nil {
			return err
		}
		fmt.Printf("Group %q created. This node is its owner.\nInvite someone with: %s group invite --group %q\n", name, app.Name, name)
		printShareHint(all, name)
		return nil
	case "invite":
		fs := flag.NewFlagSet("group invite", flag.ContinueOnError)
		ttl := fs.Duration("ttl", 24*time.Hour, "how long the invite is valid")
		uses := fs.Int("uses", 1, "how many peers may use it")
		message := fs.Bool("message", false, "print a ready-to-send text with the token in it")
		if err := fs.Parse(args); err != nil {
			return err
		}
		var out struct {
			Token    string `json:"token"`
			InviteID string `json:"invite_id"`
			Message  string `json:"message"`
		}
		if err := c.call("POST", "/admin/group/invite", map[string]any{"group": grp, "ttl_seconds": int(ttl.Seconds()), "uses": *uses}, &out); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "Invite %s — valid for %s, %d use(s).\nAnyone who has this token can join your group until then. Send it privately:\n\n", out.InviteID, *ttl, *uses)
		if *message {
			// The whole text to send, the token in it once.
			fmt.Print(out.Message)
			return nil
		}
		fmt.Println(out.Token)
		fmt.Fprintf(os.Stderr, "\nFor a text to send as it is (what this is, how to install, the token):  %s group invite --message\n", app.Name)
		fmt.Fprintf(os.Stderr, "\nThey copy it and run:  pbpaste | %s group join   (macOS), or save it and run:  %s group join < FILE\n", app.Name, app.Name)
		if ttyHidden || len(out.Token) <= terminalLine {
			fmt.Fprintf(os.Stderr, "This token has %d characters: it can also be pasted when \"%s group join\" asks for it.\n", len(out.Token), app.Name)
		} else {
			fmt.Fprintf(os.Stderr, "This token has %d characters: too long to be pasted at the prompt of \"%s group join\" (a terminal line takes %d on macOS).\n", len(out.Token), app.Name, terminalLine)
		}
		return nil
	case "join":
		all, args := takeBool(args, "share-all")
		var prompt io.Writer
		if st, err := os.Stdin.Stat(); err == nil && st.Mode()&os.ModeCharDevice != 0 {
			prompt = os.Stderr
		}
		var token string
		var err error
		typed := prompt != nil && (len(args) == 0 || len(args) == 1 && args[0] == "-")
		var restore func()
		ok := false
		if typed {
			restore, ok = hideInput(os.Stdin)
		}
		if ok {
			// At a terminal the token is not shown while it is typed or
			// pasted, and its length is not bound by a terminal line.
			fmt.Fprint(prompt, "Paste the invite token and press Enter (it is not shown): ")
			token, err = typedToken(os.Stdin)
			restore()
			fmt.Fprintln(prompt)
			if err != nil {
				return err
			}
			if _, _, perr := group.ParseInvite(token); perr != nil {
				return fmt.Errorf("%w (%d characters arrived). If the paste was cut off, pipe the token instead: pbpaste | %s group join   (or: %s group join < FILE)", perr, len(token), app.Name, app.Name)
			}
		} else {
			if token, err = joinToken(args, os.Stdin, prompt); err != nil {
				return err
			}
			if typed {
				if err := pastedToken(token); err != nil {
					return err
				}
			}
		}
		var out struct {
			GroupID string `json:"group_id"`
		}
		if err := c.call("POST", "/admin/group/join", map[string]any{"token": token, "share_all": all}, &out); err != nil {
			return err
		}
		g, err := c.pickGroup(out.GroupID)
		if err != nil {
			return err
		}
		fmt.Printf("Joined group %q with %d member(s).\n", g.Name, len(g.Members))
		printShareHint(all, g.Name)
		return nil
	case "remove":
		if len(args) != 1 {
			return errors.New("usage: group remove PEER_ID [--group G]")
		}
		if err := c.call("POST", "/admin/group/remove", map[string]string{"group": grp, "peer": args[0]}, nil); err != nil {
			return err
		}
		fmt.Println("Removed. This node blocks that peer in this group now; other members block it when they receive the new member list (connected members: within seconds).")
		return nil
	case "invites":
		var inv []struct {
			ID      string
			Expires time.Time
			MaxUses int
			Uses    int
			Revoked bool
		}
		if err := c.call("GET", "/admin/group/invites?group="+url.QueryEscape(grp), nil, &inv); err != nil {
			return err
		}
		for _, i := range inv {
			state := "open"
			switch {
			case i.Revoked:
				state = "revoked"
			case i.Uses >= i.MaxUses:
				state = "used up"
			case time.Now().After(i.Expires):
				state = "expired"
			}
			fmt.Printf("%s  used %d of %d  expires %s  %s\n", i.ID, i.Uses, i.MaxUses, i.Expires.Format("2006-01-02 15:04"), state)
		}
		return nil
	case "revoke":
		if len(args) != 1 {
			return errors.New("usage: group revoke INVITE_ID [--group G]")
		}
		return c.call("POST", "/admin/group/revoke", map[string]string{"group": grp, "invite_id": args[0]}, nil)
	case "leave":
		now, _ := takeBool(args, "now")
		// A group this node already closed is named by its full ID: --now
		// stops telling its members and relays.
		if now && grp != "" {
			var s node.Status
			if err := c.call("GET", "/admin/status", nil, &s); err != nil {
				return err
			}
			for _, cl := range s.Closing {
				if cl.ID == grp {
					if err := c.call("POST", "/admin/group/leave", map[string]any{"group": cl.ID, "now": true}, nil); err != nil {
						return err
					}
					fmt.Printf("Group %q is forgotten. Members and relays that were not reached are not told by this computer.\n", cl.Name)
					return nil
				}
			}
		}
		g, err := c.pickGroup(grp)
		if err != nil {
			return err
		}
		if err := c.call("POST", "/admin/group/leave", map[string]any{"group": g.ID, "now": now}, nil); err != nil {
			return err
		}
		if g.Owned {
			fmt.Printf("Group %q is closed. Its members, invites, sharing and messages are deleted from this computer.\n", g.Name)
			var s node.Status
			if err := c.call("GET", "/admin/status", nil, &s); err == nil {
				printGone(&s)
			}
		} else {
			fmt.Printf("Left group %q. Its messages are deleted from this computer. Ask the owner to remove this node as well.\n", g.Name)
		}
		return nil
	case "relay":
		if len(args) >= 2 && (args[0] == "add" || args[0] == "remove") {
			body := map[string]any{"group": grp, "add": args[1:]}
			if args[0] == "remove" {
				body = map[string]any{"group": grp, "remove": args[1]}
			}
			var s node.Status
			if err := c.call("POST", "/admin/group/relay", body, &s); err != nil {
				return err
			}
			printRelays(&s)
			if args[0] == "add" {
				fmt.Printf("\nA relay serves only the groups its operator listed. Give the operator this ID, which\nstands for every group you own:\n  %s\nThey run: %s relay allow %s\n", s.PeerID, app.Name, s.PeerID)
			}
			fmt.Println("\nMembers get the new list with the member list. New invites carry it too.")
			fmt.Println("A relay sees which nodes talk, when and how much. It cannot read prompts or answers.")
			return nil
		}
		if len(args) == 1 && args[0] == "list" {
			var s node.Status
			if err := c.call("GET", "/admin/status", nil, &s); err != nil {
				return err
			}
			printRelays(&s)
			for _, g := range s.Groups {
				for _, a := range g.Relays {
					fmt.Printf("Group %q lists  %s\n", g.Name, a)
				}
			}
			return nil
		}
		return errors.New("usage: group relay add ADDRESS... | group relay remove RELAY_ID | group relay list")
	case "share", "unshare":
		g, err := c.pickGroup(grp)
		if err != nil {
			return err
		}
		all, args := takeBool(args, "all")
		chosen, args := takeBool(args, "chosen")
		noDL, args := takeBool(args, "no-download")
		if sub == "share" && (all || chosen) && len(args) == 0 {
			if err := c.call("POST", "/admin/group/settings", map[string]any{"group": g.ID, "patch": map[string]any{"share_all": all}}, nil); err != nil {
				return err
			}
			if all {
				fmt.Printf("Group %q can now use every model on this computer, also models you add later.\n", g.Name)
			} else {
				fmt.Printf("Group %q now gets only the models you choose with: group share MODEL\n", g.Name)
			}
			return nil
		}
		if len(args) != 1 {
			return errors.New("usage: group share MODEL [--no-download] | group share --all | group share --chosen | group unshare MODEL")
		}
		if g.Set.ShareAll {
			return fmt.Errorf("group %q is set to share every model; switch to chosen models first: group share --chosen", g.Name)
		}
		use := sub == "share"
		if err := c.call("POST", "/admin/group/model", map[string]any{"group": g.ID, "model": args[0], "use": use, "download": use && !noDL}, nil); err != nil {
			return err
		}
		if use {
			fmt.Printf("Members of %q can now use %s.\n", g.Name, args[0])
		} else {
			fmt.Printf("Members of %q can no longer use or download %s.\n", g.Name, args[0])
		}
		return nil
	case "pause", "resume", "requests", "limits":
		g, err := c.pickGroup(grp)
		if err != nil {
			return err
		}
		patch := map[string]any{}
		switch sub {
		case "pause", "resume":
			patch["paused"] = sub == "pause"
		case "requests":
			if len(args) != 1 || args[0] != "on" && args[0] != "off" {
				return errors.New("usage: group requests on|off [--group G]")
			}
			patch["no_requests"] = args[0] == "off"
		case "limits":
			// Only the limits named on the command line change.
			fs := flag.NewFlagSet("group limits", flag.ContinueOnError)
			slots := fs.Int("slots", 0, "requests the whole group may run here at once (0 = no cap)")
			once := fs.Int("at-once", 0, "requests at once per member")
			rpm := fs.Int("per-minute", 0, "requests per minute per member")
			day := fs.Int64("tokens-per-day", 0, "tokens per day per member")
			if err := fs.Parse(args); err != nil {
				return err
			}
			fs.Visit(func(f *flag.Flag) {
				switch f.Name {
				case "slots":
					patch["max_concurrent"] = *slots
				case "at-once":
					patch["per_peer_concurrent"] = *once
				case "per-minute":
					patch["per_peer_requests_per_minute"] = *rpm
				case "tokens-per-day":
					patch["per_peer_tokens_per_day"] = *day
				}
			})
		}
		if len(patch) > 0 {
			if err := c.call("POST", "/admin/group/settings", map[string]any{"group": g.ID, "patch": patch}, nil); err != nil {
				return err
			}
		}
		g, err = c.pickGroup(g.ID)
		if err != nil {
			return err
		}
		none := func(n int64) string {
			if n <= 0 {
				return "no limit"
			}
			return strconv.FormatInt(n, 10)
		}
		fmt.Printf("Group %q\n  sharing: %s\n  own requests may go there: %v\n  slots for the group: %s\n  per member: %s at once, %s per minute, %s tokens per day\n",
			g.Name, map[bool]string{true: "PAUSED", false: "on"}[g.Set.Paused], !g.Set.NoRequests, none(int64(g.Limits.MaxConcurrent)),
			none(int64(g.Limits.PerPeerConcurrent)), none(int64(g.Limits.PerPeerRPM)), none(g.Limits.PerPeerTokensPerDay))
		return nil
	}
	return fmt.Errorf("unknown group command %q", sub)
}

func printShareHint(all bool, name string) {
	if all {
		fmt.Println("Its members can use every model on this computer.")
		return
	}
	fmt.Printf("Its members cannot use your models yet. Share one with: %s group share MODEL --group %q\n  or everything with:  %s group share --all --group %q\n", app.Name, name, app.Name, name)
}
