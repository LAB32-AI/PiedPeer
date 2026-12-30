package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
)

const relayUsage = "usage: relay [--owner ID]... [--group ID]... | relay allow ID... | relay remove ID... | relay list"

// idList is a flag that may be given several times, each time with one ID
// or several separated by commas.
type idList []string

func (l *idList) String() string { return strings.Join(*l, ",") }
func (l *idList) Set(v string) error {
	*l = append(*l, splitIDs([]string{v})...)
	return nil
}

func splitIDs(args []string) []string {
	var out []string
	for _, a := range args {
		for _, id := range strings.Split(a, ",") {
			if id = strings.TrimSpace(id); id != "" {
				out = append(out, id)
			}
		}
	}
	return out
}

// relay is the "relay" command: run the relay, or change who it serves.
// What the list commands say goes to out.
func (c *cli) relay(args []string, out io.Writer) error {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		ids := splitIDs(args[1:])
		switch {
		case args[0] == "list" && len(args) == 1:
			return c.relayList(out)
		case args[0] == "allow" && len(ids) > 0:
			return c.relayAllow(ids, out)
		case args[0] == "remove" && len(ids) > 0:
			return c.relayRemove(ids, out)
		}
		return errors.New(relayUsage)
	}
	fs := flag.NewFlagSet("relay", flag.ContinueOnError)
	var owners, groups idList
	fs.Var(&owners, "owner", "a group owner's peer ID: every group of that owner may use this relay")
	fs.Var(&groups, "group", "a group's ID: that group may use this relay")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return errors.New(relayUsage)
	}
	for _, id := range owners {
		if owner, err := p2p.CheckRelayEntry(id); err != nil {
			return fmt.Errorf("--owner: %w", err)
		} else if !owner {
			return fmt.Errorf("--owner: %q is the ID of one group; give it with --group", id)
		}
	}
	for _, id := range groups {
		if owner, err := p2p.CheckRelayEntry(id); err != nil {
			return fmt.Errorf("--group: %w", err)
		} else if owner {
			return fmt.Errorf("--group: %q is an owner's peer ID; give it with --owner (it stands for every group of that owner)", id)
		}
	}
	return c.runRelay(append(owners, groups...))
}

// cmdName is the program as the user has to type it for this data directory.
func (c *cli) cmdName() string {
	if c.dataDir == config.DefaultDataDir() {
		return app.Name
	}
	return app.Name + " --data-dir " + c.dataDir
}

func (c *cli) allowPath() string { return filepath.Join(c.dataDir, p2p.RelayAllowFile) }

// relayLists reads both sources of the relay's list: the config file and
// the list file.
func (c *cli) relayLists() (inConfig, inFile []string, err error) {
	if err := config.PrivateDir(c.dataDir); err != nil {
		return nil, nil, err
	}
	cfg, err := config.Load(c.dataDir)
	if err != nil {
		return nil, nil, err
	}
	inFile, err = p2p.ReadRelayAllow(c.allowPath())
	return cfg.Relay.Groups, inFile, err
}

func relayEntryKind(id string) string {
	if owner, _ := p2p.CheckRelayEntry(id); owner {
		return "every group of this owner"
	}
	return "one group"
}

const relayTakes = "A running relay takes the change within a few seconds; it needs no restart."

func (c *cli) relayAllow(ids []string, out io.Writer) error {
	for _, id := range ids {
		if _, err := p2p.CheckRelayEntry(id); err != nil {
			return err
		}
	}
	inConfig, inFile, err := c.relayLists()
	if err != nil {
		return err
	}
	var added []string
	for _, id := range ids {
		if slices.Contains(inConfig, id) || slices.Contains(inFile, id) {
			fmt.Fprintf(out, "Already listed: %s\n", id)
			continue
		}
		inFile = append(inFile, id)
		added = append(added, id)
	}
	if len(added) == 0 {
		return nil
	}
	if n := countRelayEntries(inConfig, inFile); n > p2p.MaxRelayAllowed {
		return fmt.Errorf("that would be %d groups and owners, and a relay lists at most %d; nothing was added", n, p2p.MaxRelayAllowed)
	}
	if err := p2p.WriteRelayAllow(c.allowPath(), inFile); err != nil {
		return err
	}
	for _, id := range added {
		fmt.Fprintf(out, "Added: %s  (%s)\n", id, relayEntryKind(id))
	}
	fmt.Fprintf(out, "This relay now serves %d. %s\n", countRelayEntries(inConfig, inFile), relayTakes)
	return nil
}

func countRelayEntries(lists ...[]string) int {
	set := map[string]bool{}
	for _, l := range lists {
		for _, id := range l {
			set[id] = true
		}
	}
	return len(set)
}

func (c *cli) relayRemove(ids []string, out io.Writer) error {
	inConfig, inFile, err := c.relayLists()
	if err != nil {
		return err
	}
	// All or nothing: a mistake in one ID changes nothing.
	for _, id := range ids {
		switch {
		case slices.Contains(inConfig, id):
			return fmt.Errorf("%s is listed in %s ([relay] groups). Take it out there and restart the relay; nothing was removed", id, filepath.Join(c.dataDir, "config.toml"))
		case !slices.Contains(inFile, id):
			return fmt.Errorf("%s is not on this relay's list (see: %s relay list); nothing was removed", id, c.cmdName())
		}
	}
	inFile = slices.DeleteFunc(inFile, func(id string) bool { return slices.Contains(ids, id) })
	if err := p2p.WriteRelayAllow(c.allowPath(), inFile); err != nil {
		return err
	}
	for _, id := range ids {
		fmt.Fprintf(out, "Removed: %s\n", id)
	}
	fmt.Fprintf(out, "This relay now serves %d. %s\nMembers that were served only because of what you removed are disconnected from it.\n", countRelayEntries(inConfig, inFile), relayTakes)
	return nil
}

func (c *cli) relayList(out io.Writer) error {
	inConfig, inFile, err := c.relayLists()
	if err != nil {
		return err
	}
	if countRelayEntries(inConfig, inFile) == 0 {
		fmt.Fprintf(out, "This relay's list is empty: it serves nobody.\n%s", c.relayHowTo())
		return nil
	}
	fmt.Fprintln(out, "This relay serves only the members of:")
	for _, id := range inConfig {
		fmt.Fprintf(out, "  %s  (%s; listed in config.toml)\n", id, relayEntryKind(id))
	}
	for _, id := range inFile {
		if !slices.Contains(inConfig, id) {
			fmt.Fprintf(out, "  %s  (%s)\n", id, relayEntryKind(id))
		}
	}
	return nil
}

// relayHowTo says how a group gets onto the list.
func (c *cli) relayHowTo() string {
	return fmt.Sprintf("To let a group use it, ask the group's owner for their ID (it is on the Group page of\n"+
		"their node, and \"Peer ID\" in \"%s status\"), then run:\n  %s relay allow ID\n%s\n", app.Name, c.cmdName(), relayTakes)
}

// runRelay runs a standalone relay: no model, no group, no local API.
// add are IDs given on the command line: they are put on the list first.
func (c *cli) runRelay(add []string) error {
	if err := config.PrivateDir(c.dataDir); err != nil {
		return err
	}
	cfg, err := config.Load(c.dataDir)
	if err != nil {
		return err
	}
	rc := cfg.Relay
	note, err := rc.RelayMode()
	if err != nil {
		return err
	}
	id, err := identity.LoadOrCreate(c.dataDir)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		return fmt.Errorf("config: log_level: %w", err)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	if note != "" {
		log.Info(note)
	}
	if p, open := config.KeyFileOpen(c.dataDir); open {
		log.Warn("the config file holds a key and other users of this computer can read it; run \"chmod 600\" on it", "file", p)
	}
	if len(add) > 0 {
		if err := c.relayAllow(add, io.Discard); err != nil {
			return err
		}
	}
	r, err := p2p.NewRelay(id, p2p.RelayOptions{
		Prefix: cfg.ProtocolPrefix, Listen: cfg.P2P.Listen, Announce: cfg.P2P.Announce,
		Groups: rc.Groups, AllowPath: c.allowPath(), StatePath: filepath.Join(c.dataDir, "relay-groups.state"),
		MaxReservations: rc.MaxReservations, MaxReservationsPerIP: rc.MaxReservationsPerIP,
		MaxCircuitsPerPeer: rc.MaxCircuitsPerPeer,
		ConnDuration:       time.Duration(rc.ConnectionMinutes) * time.Minute,
		ConnData:           int64(rc.ConnectionMB) << 20,
		DailyData:          int64(rc.DailyGB) << 30,
	}, log)
	if err != nil {
		return err
	}
	defer r.Close()
	c.relayBanner(os.Stderr, r)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	tick := time.NewTicker(10 * time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-sig:
			log.Info("shutting down")
			return nil
		case <-hup:
			// The list file is read every few seconds anyway; this reads it now.
			if err := r.Reload(); err != nil {
				log.Error("could not read the relay's list of groups and owners; the relay goes on with the list it has", "err", err)
			}
		case <-tick.C:
			used, budget := r.UsedToday()
			log.Info("relay status", "connected_peers", r.PeerCount(), "groups_and_owners_listed", len(r.Allowed()), "passed_on_today_mb", used>>20, "daily_budget_mb", budget>>20)
		}
	}
}

// relayBanner is what a relay prints when it starts: who it serves, the
// addresses the group's owner needs, and what to keep.
func (c *cli) relayBanner(w io.Writer, r *p2p.RelayServer) {
	fmt.Fprintf(w, "\n  %s relay %s\n\n", app.Name, app.Version)
	if allowed := r.Allowed(); len(allowed) == 0 {
		fmt.Fprintf(w, "  This relay's list is empty: it serves nobody yet.\n  %s\n\n",
			strings.ReplaceAll(strings.TrimRight(c.relayHowTo(), "\n"), "\n", "\n  "))
	} else {
		fmt.Fprintln(w, "  This relay serves only the members of:")
		for _, id := range allowed {
			fmt.Fprintf(w, "    %s  (%s)\n", id, relayEntryKind(id))
		}
		fmt.Fprintf(w, "  Change that with \"%[1]s relay allow ID\" and \"%[1]s relay remove ID\".\n\n", c.cmdName())
	}
	public, other := r.Addrs()
	if len(public) == 0 {
		fmt.Fprintf(w, "  WARNING: no public address found. Nodes on other networks cannot use this relay.\n"+
			"  Set [p2p] announce in %s to this server's public address.\n\n", filepath.Join(c.dataDir, "config.toml"))
		public = other
	}
	fmt.Fprintf(w, "  Give these addresses to the group's owner. They paste them under \"Relays of this group\"\n  on their Group page (or run: %s group relay add ADDRESS...):\n", app.Name)
	for _, a := range public {
		fmt.Fprintln(w, "    "+a)
	}
	fmt.Fprintf(w, "\n  Keep the file %s and show it to nobody: it is this relay's identity. With a new\n"+
		"  one the addresses above change, and every group has to be given the new ones.\n",
		filepath.Join(c.dataDir, "identity.key"))
	fmt.Fprint(w, "\n  This relay passes encrypted traffic. It cannot read prompts or answers.\n"+
		"  It does see which nodes connect, from which IP addresses, when and how much, and it is\n"+
		"  shown the list of member IDs (no names) of each group it serves.\n\n")
}
