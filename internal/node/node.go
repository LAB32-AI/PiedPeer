// Package node wires the parts together: storage, engines, limits, the group,
// the P2P host and request routing.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/limits"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/router"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

const manifestSigDomain = app.Name + "/manifest-sig/v1\n"

// EngineFactory builds an engine for one model. Tests replace it.
type EngineFactory func(id manifest.ID, m *manifest.Manifest, modelPath string) engine.Engine

type running struct {
	eng   engine.Engine
	state string // "loading", "ready", "failed"
	err   string
	tps   float64 // measured tokens per second, moving average
}

type Node struct {
	Cfg     config.Config
	ID      *identity.Identity
	Store   *store.Store
	Groups  *group.Set // every group this node is in
	Weights *weights.Store
	Limits  *limits.Limiter
	Host    *p2p.Host
	Log     *slog.Logger

	NewEngine EngineFactory
	failures  router.Failures
	// outrun marks members that had not begun their answer when a member
	// asked after them gave a whole one (Route). It is no failure: a
	// marked member is only asked after the unmarked ones. One mark for
	// each member, for as long as a failure counts (5 minutes).
	outrun   router.Failures
	affinity router.Affinity // which member answered a conversation last
	prompts  promptSlots     // whose prompt each engine slot holds, see promptcache.go
	// inferWaits replaces the timing of "accepted" frames; only tests set it.
	inferWaits inferWaits
	unsent     atomic.Int64 // bytes of answers that wait to be sent after their slot was given back (route.go)
	lookMu     sync.Mutex
	looks      map[string]*lookup // see lookFor

	mu      sync.Mutex
	engines map[manifest.ID]*running
	// flights: the requests of members each model's engine works on, and
	// memHits: when each model's engine was stopped for its memory while
	// it was answering (engineOverLimit).
	flights map[manifest.ID]map[*flight]struct{}
	memHits map[manifest.ID][]time.Time
	// memBlame: how many members were refused for a stop that is about
	// to happen (engineBeforeStop).
	memBlame map[manifest.ID]int
	pulls    map[manifest.ID]map[string]bool // running downloads and the groups each draws from
	// loading: models whose file is being checked before an engine is
	// made, each with the number of its load (see startEngine).
	loading   map[manifest.ID]uint64
	loadGen   uint64
	closed    bool
	checkHook func() // runs before that check; only tests set it
	// pullOptions replaces the timing of downloads; only tests set it.
	pullOptions weights.Options
	// known is what was heard about members of large groups (known.go);
	// knownEvery replaces how often links are asked, in tests.
	known known
	// views is what LocalModels read from the database, see there.
	viewsMu    sync.Mutex
	views      []*ModelView
	loaded     map[manifest.ID]loadedModel // see loadManifest
	loadedRev  int64
	viewsRev   int64
	viewsOK    bool
	knownEvery time.Duration

	notes *notes // messages between members, see notes.go

	gsPatchMu sync.Mutex // one settings change at a time
	stopClose func()
	// life ends when the node is closed (stopClose). asks counts the
	// exchanges with silent members that go on after their lookup
	// (askSilent): Close waits for them before the database is closed.
	life    context.Context
	asks    sync.WaitGroup
	closeMu sync.Mutex // one step of closing a group at a time
	endedMu sync.Mutex
	gsMu    sync.Mutex
	gs      map[string]GroupSettings // what the user chose per group, see groups.go
}

// Options change how a node is built; the zero value is right for production.
type Options struct {
	NewEngine    EngineFactory
	ForcePrivate bool // tests: behave as if behind a NAT
	// For tests of large groups with few nodes: the largest group in which
	// every member connects to every other (0 = group.ConnectAll), how
	// often links are asked what they have heard (0 = a minute), and how
	// long a connection opened for one exchange stays (0 = two minutes).
	ConnectAll int
	KnownEvery time.Duration
	IdleClose  time.Duration
	// RosterAsk: see p2p.Options. Tests shorten it.
	RosterAsk time.Duration
	// StrangerClose: see p2p.Options. Tests shorten it.
	StrangerClose time.Duration
	// SocketBuffer: see p2p.Options. Simulations set it.
	SocketBuffer int
	// NoRosterDeltas: see p2p.Options. For tests and measurements.
	NoRosterDeltas bool
}

func New(cfg config.Config, log *slog.Logger, opt Options) (*Node, error) {
	if err := config.PrivateDir(cfg.DataDir); err != nil {
		return nil, err
	}
	id, err := identity.LoadOrCreate(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	st, err := store.Open(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	// An engine process that a node of this data directory left when it
	// was killed holds the model in memory: it is stopped before this
	// node starts its own.
	engine.StopLeftEngines(engineRunDir(cfg.DataDir), log)
	// A database written by a single-group build is moved to the new
	// layout by group.Load; keep a copy of it first.
	if err := backupBeforeGroups(st, cfg.DataDir); err != nil {
		st.Close()
		return nil, err
	}
	g, err := group.Load(id, st, groupCounters, legacyGroupSettings())
	if err != nil {
		st.Close()
		return nil, err
	}
	n := &Node{
		Cfg: cfg, ID: id, Store: st, Groups: g, Log: log, gs: map[string]GroupSettings{},
		Weights:  &weights.Store{Root: filepath.Join(cfg.DataDir, "models")},
		engines:  map[manifest.ID]*running{},
		flights:  map[manifest.ID]map[*flight]struct{}{},
		memHits:  map[manifest.ID][]time.Time{},
		memBlame: map[manifest.ID]int{},
		pulls:    map[manifest.ID]map[string]bool{},
		loading:  map[manifest.ID]uint64{},
	}
	n.Limits = limits.New(limits.Config{
		OwnerReservedSlots:  cfg.Limits.OwnerReservedSlots,
		MaxRemoteConcurrent: cfg.Limits.MaxRemoteConcurrent,
		PerPeerConcurrent:   cfg.Limits.PerPeerConcurrent,
		PerPeerRPM:          cfg.Limits.PerPeerRPM,
		PerPeerTokensPerDay: cfg.Limits.PerPeerTokensPerDay,
		QueueLen:            cfg.Limits.QueueLength,
		QueueWait:           time.Duration(cfg.Limits.QueueWaitSeconds) * time.Second,
	}, cfg.Limits.Paused)
	n.Limits.TokensToday = func(groupID, p string) int64 {
		v, _ := st.ServedTokensToday(groupID, p)
		return v
	}
	n.initNotes()
	n.knownEvery = opt.KnownEvery
	n.NewEngine = opt.NewEngine
	if n.NewEngine == nil {
		n.NewEngine = n.defaultEngine
	}
	n.Host, err = p2p.New(id, p2p.Options{
		Prefix: cfg.ProtocolPrefix, Listen: cfg.P2P.Listen, Announce: cfg.P2P.Announce, Reachability: cfg.P2P.Reachability, Relays: cfg.P2P.Relays,
		MDNS: cfg.P2P.MDNS, RelayService: cfg.P2P.RelayService, ForcePrivate: opt.ForcePrivate,
		AllowRelayWeights: cfg.Weights.AllowRelayFetch, MaxRequestBytes: cfg.Limits.MaxRequestBytes,
		UploadSlots: cfg.Weights.UploadSlots, UploadKBps: cfg.Weights.UploadKBps,
		NodeName: cfg.NodeName, OnMember: n.onMember, OnGroupChange: n.onGroupChange,
		OnPieceSent: func(groupID string, sent int) {
			n.countGroup(groupID, map[string]int64{StatSentBytes: int64(sent)})
		},
		ConnectAll: opt.ConnectAll, IdleClose: opt.IdleClose, RosterAsk: opt.RosterAsk, StrangerClose: opt.StrangerClose, SocketBuffer: opt.SocketBuffer, NoRosterDeltas: opt.NoRosterDeltas,
	}, g, st, (*services)(n), log)
	if err != nil {
		n.stopNotes()
		st.Close()
		return nil, err
	}
	g.OnEnded = n.groupEnded
	n.notesFollowGroups()
	for _, og := range g.All() {
		n.noteMembers(og.ID()) // the first look: who is in the groups this node owns
	}
	n.startNotes()
	ctx, cancel := context.WithCancel(context.Background())
	n.stopClose, n.life = cancel, ctx
	go n.closeLoop(ctx)
	go n.knownLoop(ctx)
	return n, nil
}

// onGroupChange runs after a group's roster changed, a group was added or
// a group ended, before the network layer reacts.
func (n *Node) onGroupChange(groupID string) {
	if n.Groups.Get(groupID) == nil {
		n.forgetGroup(groupID)
	}
	n.notesFollowGroups()
	n.noteMembers(groupID) // "added" and "removed" lines in the room
}

// SetPaused switches sharing with every group off or on, and says so in
// the room of each group that is affected.
func (n *Node) SetPaused(paused bool) {
	if n.Limits.Paused() == paused {
		return
	}
	n.Limits.SetPaused(paused)
	kind := pb.NoteKind_NOTE_SHARING_RESUMED
	if paused {
		kind = pb.NoteKind_NOTE_SHARING_PAUSED
	}
	for _, g := range n.Groups.All() {
		if !n.groupSettings(g.ID()).Paused { // a group paused on its own stays paused
			n.noteEvent(g.ID(), kind, "")
		}
	}
}

// modelLabel is the name a model is shown under: its first alias.
func (n *Node) modelLabel(id manifest.ID) string {
	if v, err := n.modelView(id); err == nil && len(v.Names) > 0 {
		return v.Names[0]
	}
	s := string(id)
	if len(s) > 12 {
		s = s[:12]
	}
	return s
}

func (n *Node) defaultEngine(id manifest.ID, m *manifest.Manifest, modelPath string) engine.Engine {
	e := n.Cfg.Engine
	switch e.Kind {
	case "fake":
		return &engine.Fake{Model: string(id), Slots: e.Parallel, TokenDelay: 30 * time.Millisecond}
	case "openai":
		return &engine.HTTP{BaseURL: e.BaseURL, APIKey: e.APIKey, UpstreamModel: e.UpstreamModel,
			Caps: engine.Caps{Name: "openai-compatible", Slots: e.Parallel, Context: int(m.ContextLength), Features: []string{"streaming"}}}
	default:
		limit := int64(e.MemoryLimitMB) << 20 // 0: from the file; negative: none
		return &engine.Llama{Binary: e.LlamaServerPath, ModelPath: modelPath, Alias: string(id),
			Parallel: e.Parallel, Context: e.ContextSize, GPULayers: e.GPULayers, ExtraArgs: e.ExtraArgs,
			Sandbox: e.Sandbox, Log: n.Log, MemoryLimit: limit, RunDir: engineRunDir(n.Cfg.DataDir),
			OnMemoryLimit:    func(err error, serving bool) { n.engineOverLimit(id, err, serving) },
			BeforeMemoryStop: func() { n.engineBeforeStop(id) }}
	}
}

// engineRunDir is where the engine processes of a node are written down
// while they run (engine.Llama.RunDir).
func engineRunDir(dataDir string) string { return filepath.Join(dataDir, "engines") }

func refusedKey(id manifest.ID) string { return "model_refused/" + string(id) }

// What follows when a model's engine was stopped for the memory it held
// WHILE IT WAS ANSWERING (engineOverLimit). The engine starts again by
// itself. The members held to the stop (blamed) are refused by this node
// for memHitRefusal, in every group; and the model is switched off only
// at the memHitsMax-th such stop within memHitWindow. See blamed for what
// that means for one member, for several, and for honest ones.
const (
	memHitRefusal = 15 * time.Minute
	memHitWindow  = 10 * time.Minute
	memHitsMax    = 3
)

// Who is held to a stop of a model's engine for its memory while it was
// answering (blamed): EVERY member with a request the engine is working
// on at that moment, whatever its age and whether the engine has begun
// to answer it, and every member whose request ended without its whole
// answer (cancelled, failed) at most flightGrace before: a member can
// send a request and cancel it at once while the engine still works on
// it. There are no exceptions. From outside the engine it cannot be told
// which request took the memory, and every rule that spared some
// requests was a way for the one that did it to be spared.
//
// What that costs: an honest member whose request ran beside the one
// that did it is refused BY THIS NODE for memHitRefusal (15 minutes), in
// every group it shares with this node. It can use other members' nodes
// meanwhile. Nothing is told to other nodes.
//
// What it gives: after each stop everybody who could have caused it is
// refused for longer than memHitWindow, so one member alone causes at
// most one stop in 15 minutes, and the third stop within 10 minutes,
// which switches the model off, takes three members that work together
// (one request each, at three stops). More slots do not lower that
// number: two members with requests at the same stop are both refused
// for that one stop. The owner's own requests are not refused and count.
//
// flightGrace is 30 s: longer than the engine goes on working for a
// request whose requester has gone (measured: the stop came 60 ms after
// the request with the hostile template on the real engine, and 1.5 s
// after the cancel with the stand-in).
const flightGrace = 30 * time.Second

// flight is one request of a member that an engine is working on, or
// worked on until ended (kept for flightGrace if it ended early).
type flight struct {
	peer, group string
	began       time.Time
	ended       time.Time
}

// flightBegin notes that the engine of a model works on a member's
// request. The returned function must be called when that has ended;
// whole says that the engine gave its whole answer. Its first call counts.
func (n *Node) flightBegin(id manifest.ID, peer, group string) (ended func(whole bool)) {
	now := time.Now()
	f := &flight{peer: peer, group: group, began: now}
	n.mu.Lock()
	if n.flights[id] == nil {
		n.flights[id] = map[*flight]struct{}{}
	}
	n.flightsTidy(id, now)
	n.flights[id][f] = struct{}{}
	n.mu.Unlock()
	var once sync.Once
	return func(whole bool) {
		once.Do(func() {
			n.mu.Lock()
			defer n.mu.Unlock()
			if whole {
				delete(n.flights[id], f)
				if len(n.flights[id]) == 0 {
					delete(n.flights, id)
				}
				return
			}
			f.ended = time.Now()
		})
	}
}

// flightsTidy drops the requests of a model that ended early more than
// flightGrace ago. Called with n.mu held.
func (n *Node) flightsTidy(id manifest.ID, now time.Time) {
	for f := range n.flights[id] {
		if !f.ended.IsZero() && now.Sub(f.ended) > flightGrace {
			delete(n.flights[id], f)
		}
	}
}

// blamed returns the requests that are held to a stop of a model's
// engine for its memory, one for each member: all that are kept (see
// above). Called with n.mu held.
func (n *Node) blamed(id manifest.ID, now time.Time) []flight {
	n.flightsTidy(id, now)
	var out []flight
	seen := map[string]bool{}
	for f := range n.flights[id] {
		if !seen[f.peer] {
			seen[f.peer] = true
			out = append(out, *f)
		}
	}
	return out
}

// engineBeforeStop is called by a model's engine just before it stops its
// process for the memory it holds while answering. Who is held to it is
// settled now: the stop itself fails every request that is running.
func (n *Node) engineBeforeStop(id manifest.ID) {
	held := n.refuseHeld(id)
	n.mu.Lock()
	n.memBlame[id] = held
	n.mu.Unlock()
}

// refuseHeld refuses the members that are held to a stop of a model's
// engine for its memory (blamed) and reports how many they are. It is
// done before the engine's process is stopped: the slots that the stop
// frees are then not given to a request that one of them has waiting.
func (n *Node) refuseHeld(id manifest.ID) int {
	n.mu.Lock()
	held := n.blamed(id, time.Now())
	n.mu.Unlock()
	for _, f := range held {
		n.Limits.Refuse(f.peer, memHitRefusal)
		n.Log.Warn("member refused for a time: its request was running, or had just ended early, when the engine was stopped for its memory",
			"peer", f.peer, "group", group.ShortID(f.group), "model", id.Short(), "minutes", int(memHitRefusal/time.Minute))
	}
	return len(held)
}

// engineOverLimit is called by a model's engine when its process was
// stopped for the memory it held (finding R2-FILES-4).
//
// While the model was being loaded (serving is false): the file itself
// takes the memory. The model is switched off the way the owner switches
// it off, so it is not loaded again when the node starts, and the reason
// is kept and shown with the model until the owner loads it again or
// removes it.
//
// While it was answering: what took the memory may have been one
// request, so the model stays (see memHitRefusal); the engine comes back
// by itself after a few seconds.
//
// Other models are not touched.
func (n *Node) engineOverLimit(id manifest.ID, why error, serving bool) {
	if serving {
		now := time.Now()
		n.mu.Lock()
		hits := n.memHits[id][:0:0]
		for _, at := range n.memHits[id] {
			if now.Sub(at) < memHitWindow {
				hits = append(hits, at)
			}
		}
		hits = append(hits, now)
		n.memHits[id] = hits
		held, told := n.memBlame[id]
		delete(n.memBlame, id)
		n.mu.Unlock()
		if !told { // an engine that does not say when it is about to stop
			held = n.refuseHeld(id)
		}
		if len(hits) < memHitsMax {
			n.Log.Warn("engine stopped for its memory while answering; it starts again", "model", id.Short(),
				"times", len(hits), "members_refused", held, "err", why)
			return
		}
		why = fmt.Errorf("%w (the %d. time in %d minutes while it was answering)", why, len(hits), int(memHitWindow/time.Minute))
	}
	n.mu.Lock()
	delete(n.memHits, id)
	n.mu.Unlock()
	n.Log.Warn("model switched off: its engine was stopped for its memory", "model", id.Short(), "err", why)
	_ = n.Store.PutKV(refusedKey(id), []byte(manifest.CleanText(why.Error(), 600)))
	_ = n.SetServe(context.Background(), string(id), false)
}

// StartEngines loads every model marked "serve" in the background.
func (n *Node) StartEngines() {
	models, err := n.Store.ListModels()
	if err != nil {
		n.Log.Error("cannot list models", "err", err)
		return
	}
	n.warnSharedUpstream(models)
	for _, m := range models {
		if m.Serve && m.Complete {
			id := manifest.ID(m.ID)
			go func() {
				if err := n.startEngine(context.Background(), id); err != nil {
					n.Log.Error("engine failed to start", "model", id.Short(), "err", err)
				}
			}()
		}
	}
}

func (n *Node) Close() {
	n.stopClose()
	n.stopNotes()
	n.mu.Lock()
	engs := n.engines
	n.engines = map[manifest.ID]*running{}
	n.closed, n.loading = true, map[manifest.ID]uint64{}
	n.mu.Unlock()
	for _, r := range engs {
		_ = r.eng.Stop()
	}
	_ = n.Host.Close()
	// An exchange that went on after its lookup ends with the node's
	// life and with the host's streams. None starts from here on: one
	// is started with the table's lock held and the node alive.
	n.known.mu.Lock()
	n.known.mu.Unlock()
	n.asks.Wait()
	_ = n.Store.Close()
}

// ---------- models ----------

// loadManifest reads a model's record and manifest. Every request for a
// piece asks for it, hundreds at once while a group copies a new model, so
// what was read is kept until a model changes in the database.
func (n *Node) loadManifest(id manifest.ID) (*manifest.Manifest, *store.Model, error) {
	rev := n.Store.ModelsRev()
	n.viewsMu.Lock()
	if n.loaded == nil || n.loadedRev != rev {
		n.loaded, n.loadedRev = map[manifest.ID]loadedModel{}, rev
	}
	l, ok := n.loaded[id]
	n.viewsMu.Unlock()
	if ok {
		rec := l.rec
		return l.m, &rec, nil
	}
	rec, err := n.Store.GetModel(string(id))
	if err != nil {
		return nil, nil, err
	}
	m, err := manifest.DecodeExpect(rec.Manifest, id)
	if err != nil {
		return nil, nil, err
	}
	n.viewsMu.Lock()
	if n.loaded != nil && n.loadedRev == rev && len(n.loaded) < 256 {
		n.loaded[id] = loadedModel{m, *rec}
	}
	n.viewsMu.Unlock()
	return m, rec, nil
}

type loadedModel struct {
	m   *manifest.Manifest
	rec store.Model
}

func (n *Node) startEngine(ctx context.Context, id manifest.ID) error {
	m, rec, err := n.loadManifest(id)
	if err != nil {
		return err
	}
	if !rec.Complete {
		return errors.New("model files are not complete")
	}
	n.mu.Lock()
	_, started := n.engines[id]
	_, checking := n.loading[id]
	_, removing := n.pulls[id] // a complete model is in pulls only while RemoveModel deletes it
	switch {
	case n.closed:
		n.mu.Unlock()
		return errors.New("the node is closed")
	case started || checking:
		n.mu.Unlock()
		return nil
	case removing:
		n.mu.Unlock()
		return errors.New("model is being removed")
	}
	// The file is read without the lock. This load's number says that
	// the model is being loaded; stopEngine and Close take it away, and
	// then the load ends here instead of starting an engine.
	n.loadGen++
	gen := n.loadGen
	n.loading[id] = gen
	n.mu.Unlock()
	if n.checkHook != nil {
		n.checkHook()
	}
	// Checked at every load too: the file may have come from a download
	// made before this check existed, or have changed on disk.
	err = n.checkModelFile(m, id)
	n.mu.Lock()
	if n.closed || n.loading[id] != gen {
		n.mu.Unlock()
		return errors.New("loading the model was stopped")
	}
	delete(n.loading, id)
	if err != nil {
		n.mu.Unlock()
		return err
	}
	eng := n.NewEngine(id, m, n.Weights.FilePath(id, m.Files[0].Path))
	r := &running{eng: eng, state: "loading"}
	n.engines[id] = r
	n.mu.Unlock()

	n.Log.Info("loading model", "model", id.Short(), "name", m.Name)
	err = eng.Start(ctx)
	n.mu.Lock()
	if n.engines[id] != r {
		// Stopped, or the node closed, while the engine started: it is
		// not left running where nothing would stop it.
		n.mu.Unlock()
		_ = eng.Stop()
		if errors.Is(err, engine.ErrMemoryLimit) {
			return err // engineOverLimit switched the model off; the owner is told why
		}
		return errors.New("loading the model was stopped")
	}
	defer n.mu.Unlock()
	if err != nil {
		r.state, r.err = "failed", err.Error()
		delete(n.engines, id)
		return err
	}
	r.state = "ready"
	n.Log.Info("model is ready", "model", id.Short(), "name", m.Name)
	return nil
}

func (n *Node) stopEngine(id manifest.ID) {
	n.mu.Lock()
	r := n.engines[id]
	delete(n.engines, id)
	delete(n.loading, id)
	n.mu.Unlock()
	if r != nil {
		_ = r.eng.Stop()
	}
}

// readyEngine returns the engine for a model if it can serve now.
func (n *Node) readyEngine(id manifest.ID) (engine.Engine, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := n.engines[id]
	if r == nil || r.state != "ready" {
		return nil, false
	}
	return r.eng, true
}

// speed returns the measured tokens per second of a loaded model, or 0.
func (n *Node) speed(id manifest.ID) float64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	if r := n.engines[id]; r != nil {
		return r.tps
	}
	return 0
}

func (n *Node) noteSpeed(id manifest.ID, tps float64) {
	if tps <= 0 {
		return
	}
	n.mu.Lock()
	if r := n.engines[id]; r != nil {
		if r.tps == 0 {
			r.tps = tps
		} else {
			r.tps = 0.8*r.tps + 0.2*tps
		}
	}
	n.mu.Unlock()
}

// ImportRequest describes a local file to import.
type ImportRequest struct {
	Path           string `json:"path"`
	Alias          string `json:"alias"`
	Name           string `json:"name"`
	License        string `json:"license"`
	Redistribution string `json:"redistribution"`
	OriginRepo     string `json:"origin_repo"`
	OriginRevision string `json:"origin_revision"`
	Serve          bool   `json:"serve"`
}

// Import builds a manifest for a local GGUF file, signs it with the node key
// and starts seeding it to the group.
func (n *Node) Import(ctx context.Context, req ImportRequest) (*ModelView, error) {
	m, canon, id, err := n.Weights.ImportGGUF(req.Path, weights.ImportMeta{
		Name: req.Name, LicenseID: req.License, Redistribution: req.Redistribution,
		OriginRepo: req.OriginRepo, OriginRevision: req.OriginRevision,
	})
	if err != nil {
		return nil, err
	}
	if err := n.Store.PutModel(store.Model{ID: string(id), Manifest: canon, Complete: true, Seed: n.Cfg.Weights.Seed}); err != nil {
		return nil, err
	}
	sig, err := n.ID.Sign(manifestSigDomain, []byte(id))
	if err != nil {
		return nil, err
	}
	if err := n.Store.PutSignature(string(id), n.ID.ID.String(), sig); err != nil {
		return nil, err
	}
	alias := req.Alias
	if alias == "" {
		alias = m.Name
	}
	if err := n.Store.SetAlias(alias, string(id), false); err != nil {
		return nil, err
	}
	if req.Serve {
		if err := n.SetServe(ctx, string(id), true); err != nil {
			return nil, err
		}
	}
	return n.modelView(id)
}

// SetServe loads or unloads a model. name is an alias or a ModelID.
func (n *Node) SetServe(ctx context.Context, name string, serve bool) error {
	id, err := n.resolveLocal(name)
	if err != nil {
		return err
	}
	was, _ := n.Store.GetModel(string(id))
	if serve {
		// The owner asks for a model whose engine was stopped for its
		// memory: it is tried again.
		_ = n.Store.DeleteKV(refusedKey(id))
	}
	if err := n.Store.SetModelFlag(string(id), "serve", serve); err != nil {
		return err
	}
	// A model that starts or stops answering: a line in the room of every
	// group that may use it.
	if was != nil && was.Serve != serve {
		kind := pb.NoteKind_NOTE_MODEL_UNSHARED
		if serve {
			kind = pb.NoteKind_NOTE_MODEL_SHARED
		}
		for _, g := range n.Groups.All() {
			if n.sharing(g.ID()).use(string(id)) && n.upstreamApart() {
				n.noteEvent(g.ID(), kind, n.modelLabel(id))
			}
		}
	}
	if !serve {
		n.stopEngine(id)
		return nil
	}
	return n.startEngine(ctx, id)
}

// resolveLocal maps an alias or ModelID to a model we have a manifest for.
func (n *Node) resolveLocal(name string) (manifest.ID, error) {
	if manifest.ValidID(name) {
		if _, err := n.Store.GetModel(name); err != nil {
			return "", fmt.Errorf("model %.12s is not on this node", name)
		}
		return manifest.ID(name), nil
	}
	id, err := n.Store.ResolveAlias(name)
	if err != nil {
		return "", fmt.Errorf("no local model is named %q", name)
	}
	return manifest.ID(id), nil
}

// ModelView is what the API and CLI show about a model.
type ModelView struct {
	ID    string   `json:"model_id"`
	Names []string `json:"names"`
	Where string   `json:"where"` // "local" or a peer ID
	// Heard: this node did not ask that member itself; other members of a
	// large group said so. Not confirmed until the member is asked.
	Heard        bool     `json:"heard,omitempty"`
	WhereName    string   `json:"where_name,omitempty"`
	Complete     bool     `json:"complete"`
	Serving      bool     `json:"serving"`
	Seeding      bool     `json:"seeding"`
	State        string   `json:"state,omitempty"`
	Architecture string   `json:"architecture,omitempty"`
	Quantization string   `json:"quantization,omitempty"`
	Parameters   int64    `json:"parameters,omitempty"`
	Context      int64    `json:"context,omitempty"`
	SizeBytes    int64    `json:"size_bytes"`
	License      string   `json:"license,omitempty"`
	Redistribute string   `json:"redistribution,omitempty"`
	SignedBy     []string `json:"signed_by,omitempty"`
	// Refused: why the model's engine was stopped and the model switched
	// off (it held more memory than its limit). Empty once the owner
	// loads it again.
	Refused       string  `json:"refused,omitempty"`
	FreeSlots     int     `json:"free_slots"`
	TokensPerSec  float64 `json:"tokens_per_second,omitempty"`
	EngineVersion string  `json:"engine,omitempty"`
	// For a member's model: the group it is offered in.
	Group     string `json:"group_id,omitempty"`
	GroupName string `json:"group_name,omitempty"`
}

func (n *Node) modelView(id manifest.ID) (*ModelView, error) {
	v, err := n.storedView(id)
	if err != nil {
		return nil, err
	}
	n.liveView(v)
	return v, nil
}

// storedView is the part of a model's view that comes from the database.
func (n *Node) storedView(id manifest.ID) (*ModelView, error) {
	m, rec, err := n.loadManifest(id)
	if err != nil {
		return nil, err
	}
	names, _ := n.Store.AliasesOf(string(id))
	v := &ModelView{ID: string(id), Names: names, Where: "local", Complete: rec.Complete,
		Seeding: rec.Seed && rec.Complete, Architecture: m.Architecture, Quantization: m.Quantization,
		Parameters: m.ParameterCount, Context: m.ContextLength, SizeBytes: m.TotalSize(),
		License: m.License.ID, Redistribute: m.License.Redistribution}
	if why, err := n.Store.GetKV(refusedKey(id)); err == nil {
		v.Refused = string(why)
	}
	sigs, _ := n.Store.Signatures(string(id))
	for _, s := range sigs {
		if len(v.SignedBy) >= maxModelSigs {
			break // a database from before the bound may hold more
		}
		if p, err := peer.Decode(s.Signer); err == nil && identity.Verify(p, manifestSigDomain, []byte(id), s.Sig) == nil {
			v.SignedBy = append(v.SignedBy, s.Signer)
		}
	}
	return v, nil
}

// liveView adds what changes from moment to moment: the engine's state.
func (n *Node) liveView(v *ModelView) {
	id := manifest.ID(v.ID)
	n.mu.Lock()
	r := n.engines[id]
	if r != nil {
		v.State, v.Serving, v.TokensPerSec = r.state, r.state == "ready", r.tps
		c := r.eng.Capabilities()
		v.EngineVersion = c.Name + " " + c.Version
		n.mu.Unlock()
		v.FreeSlots = n.Limits.FreeRemote(string(id), c.Slots)
	} else {
		n.mu.Unlock()
	}
}

// LocalModels lists models this node has a manifest for.
//
// Every member that asks what this node offers needs this list, and
// members ask often. What comes from the database (several queries for
// each model) is kept until a model, a name or a signature is written.
func (n *Node) LocalModels() ([]*ModelView, error) {
	rev := n.Store.ModelsRev()
	n.viewsMu.Lock()
	stored, ok := n.views, n.viewsOK && n.viewsRev == rev
	n.viewsMu.Unlock()
	if !ok {
		recs, err := n.Store.ListModels()
		if err != nil {
			return nil, err
		}
		stored = nil
		for _, r := range recs {
			if v, err := n.storedView(manifest.ID(r.ID)); err == nil {
				stored = append(stored, v)
			}
		}
		// Kept only if nothing was written while it was read.
		if n.Store.ModelsRev() == rev {
			n.viewsMu.Lock()
			n.views, n.viewsRev, n.viewsOK = stored, rev, true
			n.viewsMu.Unlock()
		}
	}
	out := make([]*ModelView, 0, len(stored))
	for _, s := range stored {
		v := *s
		v.Names = slices.Clone(s.Names)
		v.SignedBy = slices.Clone(s.SignedBy)
		n.liveView(&v)
		out = append(out, &v)
	}
	return out, nil
}

// AllModels lists local models and what connected group members offer.
func (n *Node) AllModels(ctx context.Context) ([]*ModelView, error) {
	out, err := n.LocalModels()
	if err != nil {
		return nil, err
	}
	peers := n.queryPeers(ctx, 2*time.Second, nil, nil)
	// In a large group most members are not connected: what was heard
	// about them is listed too. It is hearsay until the member is asked.
	asked, heard := map[string]bool{}, map[string]bool{}
	for _, pc := range peers {
		asked[pc.group.ID()+"/"+pc.peer.String()] = true
	}
	for _, h := range n.heard(n.requestGroups(nil)) {
		if k := h.group.ID() + "/" + h.peer.String(); !asked[k] {
			peers = append(peers, peerCaps{group: h.group, peer: h.peer, caps: &pb.CapsResponse{Models: h.models, FreeSlots: h.free}})
			heard[k] = !h.direct
		}
	}
	for _, pc := range peers {
		for _, mi := range pc.caps.Models {
			if !manifest.ValidID(mi.ModelId) || !mi.Seeding && !mi.Serving {
				continue // a member that is itself still downloading it offers nothing to show
			}
			// Everything in a capability answer is the peer's own claim and
			// may be hostile text; clean it before it is shown anywhere.
			out = append(out, &ModelView{ID: mi.ModelId, Names: cleanNames(mi.Names), Where: pc.peer.String(), Heard: heard[pc.group.ID()+"/"+pc.peer.String()],
				Group: pc.group.ID(), GroupName: manifest.CleanText(pc.group.Name(), 64),
				WhereName: manifest.CleanText(pc.group.MemberName(pc.peer), 64), Complete: mi.Seeding, Serving: mi.Serving, Seeding: mi.Seeding,
				Architecture: manifest.CleanText(mi.Architecture, 40), Quantization: manifest.CleanText(mi.Quantization, 20), Context: int64(mi.Context),
				SizeBytes: int64(mi.TotalSize), FreeSlots: int(pc.caps.FreeSlots), TokensPerSec: pc.caps.TokensPerSecond,
				EngineVersion: manifest.CleanText(pc.caps.Engine+" "+pc.caps.EngineVersion, 60)})
		}
	}
	return out, nil
}

// cleanNames sanitizes the names a peer attaches to a model.
func cleanNames(names []string) []string {
	var out []string
	for _, nm := range names {
		if nm = manifest.CleanText(nm, 200); nm != "" && len(out) < 16 {
			out = append(out, nm)
		}
	}
	return out
}

// ---------- status ----------

type PeerView struct {
	ID        string `json:"peer_id"`
	Name      string `json:"name"`
	Connected bool   `json:"connected"`
	Relayed   bool   `json:"relayed"`
	Owner     bool   `json:"owner"`
	Self      bool   `json:"self"`
}

type Status struct {
	App     string   `json:"app"` // the program's name, for commands the page shows
	Name    string   `json:"name"`
	Version string   `json:"version"`
	PeerID  string   `json:"peer_id"`
	Addrs   []string `json:"addrs"`
	API     string   `json:"api"`
	Paused  bool     `json:"paused"`
	Policy  string   `json:"routing_policy"`
	Engine  string   `json:"engine_kind"`
	// Every group this node is in, in the order they were added.
	Groups []GroupView `json:"groups"`
	// Groups this node closed and is still telling members or relays about.
	Closing []ClosingView `json:"closing,omitempty"`
	// Groups that ended for this node (closed by the owner, or this node
	// was removed), until the user dismisses the notice.
	Ended  []EndedGroup     `json:"ended,omitempty"`
	Relays []p2p.RelayState `json:"relays,omitempty"`
	// Per group and member; Group is a group ID.
	Usage []store.Usage `json:"usage,omitempty"`
	// Counters of groups this node is no longer in, all time.
	LeftTotals map[string]int64 `json:"left_totals,omitempty"`
	// Activity counters: per UTC day for the last StatDays days, and all time.
	// Names are the Stat* constants.
	Daily  map[string]map[string]int64 `json:"daily,omitempty"`
	Totals map[string]int64            `json:"totals,omitempty"`
	// Messages from members the user has not opened yet.
	UnreadNotes int `json:"unread_notes"`
}

// StatDays is how many days of daily counters Status reports.
const StatDays = 14

// Activity counter names. "in" is tokens read (the prompt), "out" is tokens
// written (the answer). Counters hold numbers only, never content.
const (
	StatServedRequests = "served_requests" // answered by this computer for members
	StatServedIn       = "served_in"
	StatServedOut      = "served_out"
	StatUsedRequests   = "used_requests" // answered by a member for this computer
	StatUsedIn         = "used_in"
	StatUsedOut        = "used_out"
	StatLocalRequests  = "local_requests" // answered by this computer for its own user
	StatLocalIn        = "local_in"
	StatLocalOut       = "local_out"
	StatSentBytes      = "sent_bytes" // model data read out for members
	StatRecvBytes      = "recv_bytes" // model data received from members
)

// count adds to today's activity counters. A failure only loses statistics.
func (n *Node) count(add map[string]int64) {
	if err := n.Store.Count(add); err != nil {
		n.Log.Debug("activity counters not saved", "err", err)
	}
}

// countGroup adds to the whole node's counters and to those of one group.
func (n *Node) countGroup(groupID string, add map[string]int64) {
	n.count(add)
	if err := n.Store.CountGroup(groupID, add); err != nil {
		n.Log.Debug("activity counters not saved", "err", err)
	}
}

func (n *Node) Status() *Status {
	s := &Status{App: app.Name, Name: n.Cfg.NodeName, Version: app.Version, PeerID: n.ID.ID.String(), Addrs: n.Host.Addrs(),
		API: n.Cfg.API.Listen, Paused: n.Limits.Paused(), Policy: n.Cfg.Routing.Policy, Engine: n.Cfg.Engine.Kind}
	s.Relays = n.Host.RelayStates()
	s.Groups = []GroupView{}
	locals, _ := n.LocalModels()
	totals, _ := n.Store.GroupCounterTotals()
	for _, g := range n.Groups.All() {
		gv := n.groupView(g, locals, totals)
		s.UnreadNotes += gv.Unread
		s.Groups = append(s.Groups, gv)
	}
	s.Closing = n.closingViews()
	s.Ended = n.EndedGroups()
	s.LeftTotals = totals[store.LeftGroup]
	s.Usage, _ = n.Store.UsageTotals()
	s.Daily, _ = n.Store.CountersSince(time.Now().AddDate(0, 0, -(StatDays - 1)))
	s.Totals, _ = n.Store.CounterTotals()
	return s
}
