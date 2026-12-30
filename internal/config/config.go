// Package config loads the node configuration: defaults, then one TOML file,
// then environment overrides. CLI flags are applied by the caller.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"

	"github.com/LAB32-AI/PiedPeer/internal/app"
)

type Config struct {
	// ProtocolPrefix is the first segment of every libp2p protocol ID.
	// It is the one config key that carries the project name.
	ProtocolPrefix string `toml:"protocol_prefix"`
	NodeName       string `toml:"node_name"`
	LogLevel       string `toml:"log_level"`

	API     API     `toml:"api"`
	P2P     P2P     `toml:"p2p"`
	Engine  Engine  `toml:"engine"`
	Routing Routing `toml:"routing"`
	Limits  Limits  `toml:"limits"`
	Weights Weights `toml:"weights"`
	Relay   Relay   `toml:"relay"`

	DataDir string `toml:"-"`
}

type API struct {
	Listen string `toml:"listen"`
	// APIKey is required when Listen is not a loopback address.
	APIKey string `toml:"api_key"`
}

type P2P struct {
	Listen []string `toml:"listen"`
	// Announce lists extra addresses to tell peers about, for example the
	// public address of a router that forwards the port to this node.
	Announce []string `toml:"announce"`
	// Relays are multiaddrs (with /p2p/<id>) of relays we trust to carry
	// inference streams when a direct connection is impossible.
	Relays []string `toml:"relays"`
	MDNS   bool     `toml:"mdns"`
	// Reachability is "auto", "private" (behind a NAT) or "public".
	Reachability string `toml:"reachability"`
	// RelayService makes this node a relay for its group members.
	RelayService bool `toml:"relay_service"`
}

// Relay configures the "relay" command: a standalone server that passes
// encrypted traffic between group members who cannot reach each other.
type Relay struct {
	// Mode is not a setting any more: a relay serves only the groups and
	// owners it lists (the owner's decision of 2026-12-29). The key is
	// still read so that an old file gets an answer that says what
	// changed (RelayMode) and not "unknown key".
	Mode string `toml:"mode"`
	// Groups is who the relay serves: group IDs and owners' peer IDs.
	// "relay allow" keeps further entries in a file of the data directory.
	Groups []string `toml:"groups"`
	// modeFrom says where Mode was set, for RelayMode's message.
	modeFrom string

	MaxReservations      int `toml:"max_reservations"`
	MaxReservationsPerIP int `toml:"max_reservations_per_ip"`
	MaxCircuitsPerPeer   int `toml:"max_circuits_per_peer"`
	ConnectionMinutes    int `toml:"connection_minutes"`
	ConnectionMB         int `toml:"connection_mb"`
	// DailyGB is how much data the relay passes on in one day, all
	// connections together. 0 = no budget.
	DailyGB int `toml:"daily_gb"`
}

type Engine struct {
	// Kind is "llama-server", "openai" (any OpenAI-compatible URL) or "fake".
	Kind string `toml:"kind"`
	// LlamaServerPath is the llama-server binary; found on PATH if empty.
	LlamaServerPath string   `toml:"llama_server_path"`
	ContextSize     int      `toml:"context_size"` // tokens for each slot; 0 = from the model, at most 32768
	Parallel        int      `toml:"parallel"`     // slots per model
	GPULayers       string   `toml:"gpu_layers"`   // passed to -ngl; empty = engine default
	ExtraArgs       []string `toml:"extra_args"`
	Sandbox         bool     `toml:"sandbox"`
	// MemoryLimitMB bounds the memory the engine process of one model may
	// hold, in MiB; above it the process is stopped (see
	// internal/engine/memory.go and Node.engineOverLimit for what follows).
	// 0 = from the model's file (its size x 1.5 + its context + 320 MiB,
	// at most its size x 4 + 1 GiB and 3/4 of the computer's memory),
	// -1 = no limit.
	MemoryLimitMB int `toml:"memory_limit_mb"`
	// For kind = "openai".
	BaseURL string `toml:"base_url"` // e.g. http://127.0.0.1:8000/v1
	APIKey  string `toml:"api_key"`
	// UpstreamModel is the model name the upstream server expects.
	UpstreamModel string `toml:"upstream_model"`
	// UpstreamKeepsNoPrompts is the owner's statement that the server
	// behind BaseURL keeps nothing of one request's prompt for the next
	// (no prompt cache shared between requests). Only with it is a model
	// of kind "openai" served to group members: the node cannot tell
	// another server whose prompt it holds, and a server that keeps
	// prompts may reveal to one member how far its prompt agrees with
	// another's (finding R2-ROUTE-5). The node cannot check the statement.
	UpstreamKeepsNoPrompts bool `toml:"upstream_keeps_no_prompts"`
}

type Routing struct {
	// Policy is "local-only", "group-only" or "public-allowed".
	Policy string `toml:"policy"`
}

type Limits struct {
	// OwnerReservedSlots are engine slots remote peers can never take.
	OwnerReservedSlots int `toml:"owner_reserved_slots"`
	// MaxRemoteConcurrent caps all remote requests together. 0 = slots - reserved.
	MaxRemoteConcurrent int   `toml:"max_remote_concurrent"`
	PerPeerConcurrent   int   `toml:"per_peer_concurrent"`
	PerPeerRPM          int   `toml:"per_peer_requests_per_minute"`
	PerPeerTokensPerDay int64 `toml:"per_peer_tokens_per_day"`
	MaxOutputTokens     int   `toml:"max_output_tokens"`
	MaxRequestBytes     int   `toml:"max_request_bytes"`
	// QueueLength is how many requests of members may wait for a free
	// slot at the same time (one per member and group); QueueWaitSeconds
	// is the longest one waits. 0 for either: a request that finds no
	// free slot is refused at once.
	QueueLength      int `toml:"queue_length"`
	QueueWaitSeconds int `toml:"queue_wait_seconds"`
	// Paused stops all sharing with remote peers at startup.
	Paused bool `toml:"paused"`
}

type Weights struct {
	MaxDiskGB int  `toml:"max_disk_gb"` // 0 = no limit besides free space
	Seed      bool `toml:"seed"`
	// AllowRelayFetch lets model files move through a relay when two
	// members cannot connect directly. It counts on both sides.
	AllowRelayFetch bool `toml:"allow_relay_fetch"`
	// UploadSlots is how many pieces are sent to members at the same time.
	UploadSlots int `toml:"upload_slots"`
	// UploadKBps caps the speed of all uploads of model files together,
	// in kilobytes per second. 0 = no cap.
	UploadKBps int `toml:"upload_kbps"`
	// MaxSources is how many members one download asks at the same time.
	MaxSources int `toml:"max_sources"`
}

func Default() Config {
	host, _ := os.Hostname()
	if i := strings.IndexByte(host, '.'); i > 0 {
		host = host[:i]
	}
	return Config{
		ProtocolPrefix: app.Name,
		NodeName:       host,
		LogLevel:       "info",
		API:            API{Listen: "127.0.0.1:8742"},
		P2P: P2P{
			Listen: []string{"/ip4/0.0.0.0/tcp/4801", "/ip4/0.0.0.0/udp/4801/quic-v1"},
			MDNS:   true,

			Reachability: "auto",
		},
		Relay: Relay{
			MaxReservations: 2048, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 128,
			ConnectionMinutes: 120, ConnectionMB: 1024,
		},
		Engine:  Engine{Kind: "llama-server", Parallel: 2, Sandbox: true},
		Routing: Routing{Policy: "group-only"},
		Limits: Limits{
			OwnerReservedSlots:  1,
			PerPeerConcurrent:   1,
			PerPeerRPM:          30,
			PerPeerTokensPerDay: 200_000,
			MaxOutputTokens:     4096,
			MaxRequestBytes:     4 << 20,
			QueueLength:         8,
			QueueWaitSeconds:    20,
		},
		Weights: Weights{Seed: true, AllowRelayFetch: true, UploadSlots: 8, MaxSources: 16},
	}
}

// DefaultDataDir returns the data directory used when none is given.
func DefaultDataDir() string {
	if d := os.Getenv(app.EnvPrefix + "DATA_DIR"); d != "" {
		return d
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "." + app.Name
	}
	return filepath.Join(home, "."+app.Name)
}

// afterClose is called between the closing of an empty directory that
// others could write to and the second look at it. A variable only so
// that a test can put a file there at that moment.
var afterClose = func() {}

// PrivateDir makes the data directory if it is missing and closes it to
// other users of the computer (mode 0700). What the node keeps there (the
// database with messages, member lists and addresses) is protected by this
// mode, so a directory that is open to others and cannot be closed is
// refused. A directory that exists is taken, and its mode changed, only
// when it is the node's own. The whole rule (Unix; "open" means any
// permission for group or others, "node file" one of identity.key,
// node.db, config.toml):
//
//	owner       mode                  content                              result
//	other user  any                   any                                  refused
//	the node's  closed (0700 or less) any                                  taken as it is
//	the node's  others can write      not empty                            refused
//	the node's  others can write      empty                                closed first, then taken
//	                                                                       if still empty, else the
//	                                                                       mode is put back: refused
//	the node's  others can only read  a node file that is a link, not a    refused
//	                                  regular file, of another user or
//	                                  writable by others
//	the node's  others can only read  empty, or config.toml alone          closed and taken
//	the node's  others can only read  identity.key or node.db, and         closed and taken
//	                                  anything else
//	the node's  others can only read  other entries, no key or database    refused
//
// A refusal changes nothing and says how to go on. A directory of another
// kind (a home directory, a shared folder, /var/lib named by mistake) is
// so left to its users. In a directory that others can write to, names
// prove nothing: a file there may be theirs. A symbolic link to the data
// directory is followed; the directory is opened once and looked at,
// listed and changed through that one handle, so that it cannot be
// exchanged between the steps. On a system without Unix modes nothing is
// checked or changed.
func PrivateDir(dataDir string) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer root.Close()
	st, err := root.Stat(".")
	if err != nil || !unixModes {
		return err
	}
	was := st.Mode().Perm()
	chmodDir := fmt.Sprintf("If it is the right directory, look at what is in it and run \"chmod 700 %s\"; else choose another with --data-dir", dataDir)
	refuse := func(why, fix string) error {
		return fmt.Errorf("the data directory %s (mode %o) %s, so it is not used and its mode was not changed. %s", dataDir, was, why, fix)
	}
	if !ownedByMe(st) {
		return refuse("belongs to another user", "Choose another with --data-dir")
	}
	if was&0o077 == 0 {
		return nil
	}
	entries := func() ([]os.DirEntry, error) {
		d, err := root.Open(".")
		if err != nil {
			return nil, err
		}
		defer d.Close()
		return d.ReadDir(-1)
	}
	list, err := entries()
	if err != nil {
		return err
	}
	closeIt := func() error {
		if err := root.Chmod(".", 0o700); err != nil {
			return fmt.Errorf("the data directory %s is open to other users of this computer (mode %o) and could not be closed to them: %w. Run \"chmod 700\" on it or choose another directory", dataDir, was, err)
		}
		return nil
	}
	changed := func() error {
		slog.Info("data directory closed to other users of this computer", "path", dataDir, "mode_was", fmt.Sprintf("%o", was), "mode_now", "700")
		return nil
	}
	if was&0o022 != 0 {
		notEmpty := func(n int) error {
			return refuse(fmt.Sprintf("can be written by other users of this computer and is not empty (%d entries): the files in it may be theirs", n), chmodDir)
		}
		if len(list) > 0 {
			return notEmpty(len(list))
		}
		// Closed first and then looked at again: a file put there between
		// the look above and the change is found.
		if err := closeIt(); err != nil {
			return err
		}
		afterClose()
		if list, err = entries(); err != nil || len(list) > 0 {
			_ = root.Chmod(".", was)
			if err != nil {
				return err
			}
			return notEmpty(len(list))
		}
		return changed()
	}
	own, others := false, 0
	for _, e := range list {
		name := e.Name()
		if name != "identity.key" && name != "node.db" && name != "config.toml" {
			others++
			continue
		}
		fi, err := root.Lstat(name)
		if err != nil {
			return err
		}
		p := filepath.Join(dataDir, name)
		if !fi.Mode().IsRegular() || !ownedByMe(fi) {
			return refuse("is open to other users of this computer, and "+name+" in it is not a regular file of the user the node runs as", chmodDir)
		}
		if fi.Mode().Perm()&0o022 != 0 {
			return refuse(fmt.Sprintf("is open to other users of this computer, and they can write to %s in it (mode %o)", name, fi.Mode().Perm()),
				fmt.Sprintf("Look at that file: if it is as you left it, run \"chmod 600 %s\" and start again", p))
		}
		own = own || name != "config.toml"
	}
	if !own && others > 0 {
		return refuse(fmt.Sprintf("is open to other users of this computer and holds %d other entries but no key or database of a node: it does not look like a data directory", others), chmodDir)
	}
	if err := closeIt(); err != nil {
		return err
	}
	return changed()
}

// KeyFileOpen reports whether <dataDir>/config.toml holds a key and can be
// read by other users of the computer. It returns the file's path.
func KeyFileOpen(dataDir string) (string, bool) {
	p := filepath.Join(dataDir, "config.toml")
	st, err := os.Stat(p)
	if err != nil || st.Mode().Perm()&0o077 == 0 {
		return p, false
	}
	var c Config
	if _, err := toml.DecodeFile(p, &c); err != nil {
		return p, false
	}
	return p, c.API.APIKey != "" || c.Engine.APIKey != ""
}

// EnvOverrides are the settings Load takes from the environment, without
// the prefix. A program started without that environment (a background
// service) runs with the config file alone.
var EnvOverrides = []string{"API_LISTEN", "API_KEY", "P2P_LISTEN", "P2P_ANNOUNCE", "P2P_REACHABILITY", "RELAY_MODE", "RELAY_GROUPS",
	"P2P_RELAYS", "ENGINE_KIND", "LOG_LEVEL", "NODE_NAME", "MDNS"}

// LoadFile reads <dataDir>/config.toml if it exists, and nothing else:
// no setting is taken from the environment. It is what a program started
// without this environment (a background service) runs with.
func LoadFile(dataDir string) (Config, error) {
	c, err := loadFile(dataDir)
	if err != nil {
		return c, err
	}
	return c, c.Validate()
}

// Load reads <dataDir>/config.toml if it exists and applies env overrides.
func Load(dataDir string) (Config, error) {
	c, err := loadFile(dataDir)
	if err != nil {
		return c, err
	}
	return applyEnv(c)
}

func loadFile(dataDir string) (Config, error) {
	c := Default()
	c.DataDir = dataDir
	p := filepath.Join(dataDir, "config.toml")
	if fi, err := os.Stat(p); err == nil {
		// The file decides what the node does, down to the program it
		// runs as its engine: one that another user can change is not
		// read. (A file of the administrator is as good as the node's own.)
		if unixModes && (fi.Mode().Perm()&0o022 != 0 || !(ownedByMe(fi) || ownedByRoot(fi))) {
			return c, fmt.Errorf("config: %s can be changed by other users of this computer (mode %o, or it belongs to another user), and it decides what the node runs. Look at it: if it is as you left it, run \"chmod 600 %s\" (and \"chown\" it to yourself if needed)", p, fi.Mode().Perm(), p)
		}
		md, err := toml.DecodeFile(p, &c)
		if err != nil {
			return c, fmt.Errorf("config: %w", err)
		}
		if u := md.Undecoded(); len(u) > 0 {
			return c, fmt.Errorf("config: unknown key %q in %s", u[0].String(), p)
		}
		if c.Relay.Mode != "" {
			c.Relay.modeFrom = p
			if n := relayModeLine(p); n > 0 {
				c.Relay.modeFrom = fmt.Sprintf("%s, line %d", p, n)
			}
		}
	}
	c.DataDir = dataDir
	return c, nil
}

func applyEnv(c Config) (Config, error) {
	env := func(k string) (string, bool) { return os.LookupEnv(app.EnvPrefix + k) }
	if v, ok := env("API_LISTEN"); ok {
		c.API.Listen = v
	}
	if v, ok := env("API_KEY"); ok {
		c.API.APIKey = v
	}
	if v, ok := env("P2P_LISTEN"); ok {
		c.P2P.Listen = splitList(v)
	}
	if v, ok := env("P2P_ANNOUNCE"); ok {
		c.P2P.Announce = splitList(v)
	}
	if v, ok := env("P2P_REACHABILITY"); ok {
		c.P2P.Reachability = v
	}
	if v, ok := env("RELAY_MODE"); ok {
		c.Relay.Mode, c.Relay.modeFrom = v, "the environment variable "+app.EnvPrefix+"RELAY_MODE"
	}
	if v, ok := env("RELAY_GROUPS"); ok {
		c.Relay.Groups = splitList(v)
	}
	if v, ok := env("P2P_RELAYS"); ok {
		c.P2P.Relays = splitList(v)
	}
	if v, ok := env("ENGINE_KIND"); ok {
		c.Engine.Kind = v
	}
	if v, ok := env("LOG_LEVEL"); ok {
		c.LogLevel = v
	}
	if v, ok := env("NODE_NAME"); ok {
		c.NodeName = v
	}
	if v, ok := env("MDNS"); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return c, fmt.Errorf("config: %sMDNS: %w", app.EnvPrefix, err)
		}
		c.P2P.MDNS = b
	}
	return c, c.Validate()
}

func splitList(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func (c *Config) Validate() error {
	if c.ProtocolPrefix == "" || strings.ContainsAny(c.ProtocolPrefix, "/ ") {
		return errors.New("config: protocol_prefix must be non-empty without '/' or spaces")
	}
	switch c.Engine.Kind {
	case "llama-server", "openai", "fake":
	default:
		return fmt.Errorf("config: unknown engine.kind %q", c.Engine.Kind)
	}
	switch c.Routing.Policy {
	case "local-only", "group-only", "public-allowed":
	default:
		return fmt.Errorf("config: unknown routing.policy %q", c.Routing.Policy)
	}
	switch c.P2P.Reachability {
	case "auto", "private", "public":
	default:
		return fmt.Errorf("config: unknown p2p.reachability %q", c.P2P.Reachability)
	}
	switch c.Relay.Mode {
	case "", "open", "groups": // what the relay command does with it: RelayMode
	default:
		return fmt.Errorf("config: unknown relay.mode %q", c.Relay.Mode)
	}
	r := c.Relay
	if r.MaxReservations < 1 || r.MaxReservationsPerIP < 1 || r.MaxCircuitsPerPeer < 1 || r.ConnectionMinutes < 1 || r.ConnectionMB < 1 || r.DailyGB < 0 {
		return errors.New("config: every [relay] limit must be at least 1")
	}
	if w := c.Weights; w.UploadSlots < 1 || w.UploadSlots > 256 || w.UploadKBps < 0 || w.MaxSources < 1 || w.MaxSources > 64 {
		return errors.New("config: weights.upload_slots must be 1 to 256, weights.max_sources 1 to 64, weights.upload_kbps 0 or more")
	}
	host, _, err := net.SplitHostPort(c.API.Listen)
	if err != nil {
		return fmt.Errorf("config: api.listen: %w", err)
	}
	if !IsLoopbackHost(host) && c.API.APIKey == "" {
		return errors.New("config: api.listen is not a loopback address, so api.api_key is required")
	}
	if c.Engine.Parallel < 1 {
		return errors.New("config: engine.parallel must be at least 1")
	}
	if c.Engine.MemoryLimitMB < -1 {
		return errors.New("config: engine.memory_limit_mb must be -1 (no limit), 0 (from the model's file) or a number of MiB")
	}
	if c.Limits.OwnerReservedSlots < 0 || c.Limits.PerPeerConcurrent < 1 {
		return errors.New("config: bad limits")
	}
	if l := c.Limits; l.QueueLength < 0 || l.QueueLength > 256 || l.QueueWaitSeconds < 0 || l.QueueWaitSeconds > 300 {
		return errors.New("config: limits.queue_length must be 0 to 256, limits.queue_wait_seconds 0 to 300")
	}
	return nil
}

// relayModeLine finds the line of config.toml that sets [relay] mode, for
// a message. 0 when it is not found (a form this does not know).
func relayModeLine(path string) int {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	section := ""
	for i, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "[") {
			section = strings.TrimSpace(strings.Trim(line, "[]"))
			continue
		}
		if k, _, ok := strings.Cut(line, "="); ok && section == "relay" && strings.Trim(strings.TrimSpace(k), `"'`) == "mode" {
			return i + 1
		}
	}
	return 0
}

// RelayMode is what the relay command does with a "mode" from an old
// config file. There is no mode any more: a relay serves only the groups
// and owners it lists. "open" is refused, because going on would turn a
// relay that served everybody into one that serves nobody, or only some,
// without its operator having been told. "groups" is what every relay
// does now: note says that the line can go.
func (r Relay) RelayMode() (note string, err error) {
	switch r.Mode {
	case "open":
		return "", fmt.Errorf(`config: %s: [relay] mode = "open". Open relays no longer exist: a relay serves only the groups and owners it lists, never everybody who knows its address. Take that setting out, then say who this relay is for: "%s relay allow ID" (ID is a group owner's peer ID, which the owner finds on the Group page of their node and in "%s status")`, r.modeFrom, app.Name, app.Name)
	case "groups":
		return fmt.Sprintf(`%s: [relay] mode = "groups" is no longer needed and is ignored: every relay serves only the groups and owners it lists`, r.modeFrom), nil
	}
	return "", nil
}

// IsLoopbackHost reports whether host is localhost or a loopback IP.
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Example is written by "init" so users have something to edit.
const Example = `# ` + app.Name + ` node configuration. Every key is optional.

# node_name = "my-node"
# log_level = "info"            # debug, info, warn, error

[api]
# listen = "127.0.0.1:8742"     # a non-loopback address requires api_key
# api_key = ""

[p2p]
# listen = ["/ip4/0.0.0.0/tcp/4801", "/ip4/0.0.0.0/udp/4801/quic-v1"]
# announce = []                # extra addresses to tell peers, e.g. your router's public
#                               # address after forwarding the port:
#                               # ["/ip4/203.0.113.7/tcp/4801", "/ip4/203.0.113.7/udp/4801/quic-v1"]
# relays = []                   # multiaddrs of relays run by someone you trust
# mdns = true                   # find group members on the local network
# relay_service = false         # relay inference streams for your group
# reachability = "auto"         # "auto": behind a NAT unless you set announce or have a public
#                               # IPv4 address. "private" or "public" to say it yourself.

[engine]
# kind = "llama-server"         # "llama-server", "openai" or "fake"
# parallel = 2                  # slots per model
# context_size = 0              # tokens for each slot; 0 = from the model, at most 32768
# sandbox = true                # macOS: sandbox-exec; see docs/THREAT_MODEL.md
# memory_limit_mb = 0           # most memory one model's engine may hold before it is stopped;
#                               # 0 = from the model's file (size x 1.5 + context + 320 MiB, at most
#                               # size x 4 + 1 GiB and 3/4 of this computer's memory), -1 = no limit
# base_url = ""                 # for kind = "openai"
# upstream_model = ""
# upstream_keeps_no_prompts = false
#                               # For kind = "openai" only. While this is false, group members cannot
#                               # use the model; your own requests are not affected. The risk: the
#                               # serving node's upstream may reveal to one member how far its prompt
#                               # agrees with another's (or with yours), by the time an answer takes,
#                               # when it keeps prompts between requests. Many servers do by default
#                               # (llama-server, for one). Set it to true only if yours keeps none;
#                               # this node cannot check that.

[routing]
# policy = "group-only"         # "local-only", "group-only", "public-allowed"

[limits]
# owner_reserved_slots = 1
# max_remote_concurrent = 0     # 0 = slots - reserved
# per_peer_concurrent = 1
# per_peer_requests_per_minute = 30
# per_peer_tokens_per_day = 200000
# max_output_tokens = 4096
# queue_length = 8              # requests of members that may wait for a free slot; 0 = none waits
# queue_wait_seconds = 20       # the longest one of them waits
# paused = false

[weights]
# seed = true
# max_disk_gb = 0
# allow_relay_fetch = true      # model files may go through a relay when two members
#                               # cannot connect directly (must be on at both ends)
# upload_slots = 8              # pieces sent to members at the same time
# upload_kbps = 0               # speed cap for all uploads together; 0 = none
# max_sources = 16              # members one download asks at the same time

# Only for the "relay" command (a relay server for other people's nodes).
[relay]
# A relay serves only the groups and owners it lists, never everybody who knows its
# address. The simple way to list one: "` + app.Name + ` relay allow ID" (kept in relay-allow.list
# in the data directory; a running relay takes the change within seconds).
# groups = []                   # the same list, here: owners' peer IDs (every group of that
#                               # owner) and group IDs. Both lists count together, at most 256.
# max_reservations = 2048       # nodes that may wait on this relay at once
# max_reservations_per_ip = 16
# max_circuits_per_peer = 128   # relayed connections one node may have at once: a node that
#                               # cannot be dialled needs one for every other such member of its groups
# connection_minutes = 120      # a relayed connection is cut after this long
# connection_mb = 1024          # ... or after this much data in each direction;
#                               # a model download that is cut connects again and goes on
# daily_gb = 0                  # data passed on per day (UTC), all connections together;
#                               # when used up, no new connection until the next day. 0 = no budget
`
