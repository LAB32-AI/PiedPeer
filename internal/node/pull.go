package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	mrand "math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/limits"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

type limitsDenied = limits.Denied

func reasonCode(r limits.Reason) pb.ErrorCode {
	switch r {
	case limits.Paused:
		return pb.ErrorCode_PAUSED
	case limits.RateLimited:
		return pb.ErrorCode_RATE_LIMITED
	case limits.QuotaExceeded:
		return pb.ErrorCode_QUOTA_EXCEEDED
	}
	return pb.ErrorCode_BUSY
}

// PullProgress is reported while a model downloads.
type PullProgress struct {
	ModelID    string `json:"model_id"`
	Name       string `json:"name,omitempty"`
	Alias      string `json:"alias,omitempty"` // local name bound to the model, if any
	Sources    int    `json:"sources"`
	Relayed    int    `json:"relayed"` // how many of the sources are reached through a relay
	DoneBytes  int64  `json:"done_bytes"`
	TotalBytes int64  `json:"total_bytes"`
	BadPieces  int64  `json:"bad_pieces"`
	Done       bool   `json:"done"`
	Error      string `json:"error,omitempty"`
}

// Pull downloads a model from group members only. Nothing is fetched from
// Hugging Face or any other server. name is an alias or a ModelID.
//
// The model is fetched from members of every group that offers it for
// download (or of the one group named). A member that is in two of our
// groups is used once.
func (n *Node) Pull(ctx context.Context, name, groupRef string, report func(PullProgress)) error {
	var only *group.Group
	if groupRef != "" {
		g, err := n.Groups.Resolve(groupRef)
		if err != nil {
			return err
		}
		only = g
	}
	f := &find{names: []string{name}, enough: n.Cfg.Weights.MaxSources}
	peers := n.queryPeers(ctx, 3*time.Second, only, f)
	id, rerr := n.resolveAmong(name, peers, f.also)
	if rerr != nil && rerr.Status == 404 && f.missed > 0 && ctx.Err() == nil {
		// Members that did not answer in time may be the ones that have
		// the model: "not found" would be a guess. They are asked once
		// more with more time, as a request to a model does (Route). In
		// a simulation of 1,000 nodes 114 downloads ended with "no model
		// named" and were started again; how many of them for this
		// reason was not measured.
		f = &find{names: []string{name}, enough: n.Cfg.Weights.MaxSources, again: true}
		peers = n.queryPeers(ctx, 8*time.Second, only, f)
		if id, rerr = n.resolveAmong(name, peers, f.also); rerr != nil && rerr.Status == 404 && f.missed > 0 {
			return routeErr(503, "lookup_timeout", "no model named %q was found, but %d connected group member(s) did not answer in time; try again", name, f.missed)
		}
	}
	if rerr != nil {
		return rerr
	}
	if rec, err := n.Store.GetModel(string(id)); err == nil && rec.Complete {
		return fmt.Errorf("model %s is already complete on this node", id.Short())
	}
	n.mu.Lock()
	if n.pulls[id] != nil {
		n.mu.Unlock()
		return errors.New("this model is already being downloaded")
	}
	// The groups whose members sent pieces that matched their hash: they
	// hold the model, so they get our pieces too. A member's word that it
	// has the model is not enough for that.
	from := map[string]bool{}
	n.pulls[id] = from
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		delete(n.pulls, id)
		n.mu.Unlock()
	}()

	// Who has the model, or pieces of it, changes while a download runs:
	// members come online, finish their own download, or start one. So
	// the list is made again every few seconds.
	var srcMu sync.Mutex
	sources := map[peer.ID]*pullSource{}
	received := map[string]*atomic.Int64{} // per group
	var nSources, nRelayed atomic.Int64
	defer func() {
		srcMu.Lock()
		defer srcMu.Unlock()
		for _, src := range sources {
			src.PeerSource.Close()
		}
		for g, c := range received {
			n.countGroup(g, map[string]int64{StatRecvBytes: c.Load()})
		}
	}()
	// Asking who has the model costs a question to every link and a dial
	// to members heard to have it. While the last answer still gives
	// sources, it is asked for less and less often (up to feedSlowest);
	// without a source it is asked at the download's own pace.
	var working atomic.Int64 // sources the download takes pieces from right now
	var lastPeers []peerCaps
	var lastAsked time.Time
	var feedWait time.Duration
	opt := n.pullOptions
	if opt.Refresh == 0 {
		opt = weights.Options{Refresh: 10 * time.Second, StallWait: 30 * time.Minute, Backoff: time.Second, BusyWait: 3 * time.Second, Rest: 30 * time.Second}
	}
	var lend relayLending            // guarded by srcMu, like every pullSource.since
	turn := relayTurns * opt.Refresh // how long a member behind a relay keeps a place without a piece that matches
	waiting := false                 // guarded by srcMu: see feedReuse
	var gaveUp atomic.Bool           // such a member gave its place up since the feed was last asked
	feed := func(ctx context.Context, peers []peerCaps) []weights.Source {
		asked := peers != nil // the answer is new, not the last one used again
		if peers == nil {
			srcMu.Lock()
			// Not while no source is in use: then new ones are needed now.
			// Unless a member behind a relay has just given its place
			// up: the next one of the same answer takes it.
			busy := working.Load() > 0
			reuse := feedReuse(lastPeers != nil, time.Since(lastAsked), feedWait, busy, !busy && gaveUp.Swap(false), waiting)
			if reuse {
				peers = lastPeers
			}
			srcMu.Unlock()
			if !reuse {
				asked = true
				peers = n.queryPeers(ctx, 3*time.Second, only, &find{names: []string{string(id)}, enough: n.Cfg.Weights.MaxSources})
				srcMu.Lock()
				lastPeers, lastAsked = peers, time.Now()
				srcMu.Unlock()
			}
		}
		var direct, relayed []*pullSource
		seen := map[peer.ID]bool{}
		srcMu.Lock()
		defer srcMu.Unlock()
		for _, pc := range peers {
			for _, mi := range pc.caps.Models {
				if mi.ModelId != string(id) || !mi.Seeding && !mi.Partial || seen[pc.peer] {
					continue
				}
				seen[pc.peer] = true
				src := sources[pc.peer]
				if src == nil {
					gid := pc.group.ID()
					if received[gid] == nil {
						received[gid] = new(atomic.Int64)
					}
					src = &pullSource{PeerSource: n.Host.Source(gid, pc.peer), n: received[gid], draw: mrand.Uint64()}
					sources[pc.peer] = src
				}
				src.whole = mi.Seeding
				if src.Relayed() {
					relayed = append(relayed, src)
				} else {
					direct = append(direct, src)
				}
			}
		}
		// Members with the whole model first. A relay costs its operator
		// bandwidth, so members behind one are asked only while fewer than
		// relayBelow members can be reached directly.
		byWhole := func(a, b *pullSource) int {
			if a.whole != b.whole {
				if a.whole {
					return -1
				}
				return 1
			}
			return 0
		}
		slices.SortStableFunc(direct, byWhole)
		// Of the members behind a relay only relayMost are used, so which
		// ones must not be for a member to decide (giveRelayPlaces).
		for _, src := range direct {
			src.since = 0
			src.out.Store(false)
		}
		places := 0
		if len(direct) < relayBelow && n.Cfg.Weights.AllowRelayFetch {
			places = relayMost
		}
		giveRelayPlaces(relayed, places, turn, time.Now(), &lend)
		use := feedSources(direct, relayed, n.Cfg.Weights.MaxSources)
		// No source, and only because the members behind a relay wait
		// for their next place (feedReuse).
		waiting = len(use) == 0 && places > 0 && len(relayed) > 0
		out := make([]weights.Source, 0, len(use))
		var viaRelay int64
		for _, src := range use {
			if src.Relayed() {
				viaRelay++
			}
			out = append(out, src)
		}
		nSources.Store(int64(len(out)))
		nRelayed.Store(viaRelay)
		feedWait = feedPace(feedWait, asked, len(out))
		return out
	}
	first := feed(ctx, peers)
	if len(first) == 0 {
		if !n.Cfg.Weights.AllowRelayFetch && len(sources) > 0 {
			return fmt.Errorf("model %s is only available from %d member(s) reached through a relay, and this node is set not to move model files through relays "+
				"(weights.allow_relay_fetch = false)", id.Short(), len(sources))
		}
		return fmt.Errorf("no connected group member has model %s for download", id.Short())
	}

	// The manifest is verified against the ModelID before anything is allocated.
	var m *manifest.Manifest
	var canon []byte
	var sigs []*pb.Signature
	var lastErr error
	var sigGroup *group.Group // the group the manifest and its signatures came in
	var sigPeer peer.ID       // and the member they came from
	for _, src := range first {
		ps := src.(*pullSource)
		if m, canon, sigs, lastErr = n.Host.FetchManifest(ctx, ps.Group(), ps.Peer(), id); lastErr == nil {
			sigGroup, sigPeer = n.Groups.Get(ps.Group()), ps.Peer()
			break
		}
	}
	if lastErr != nil {
		return fmt.Errorf("could not get a valid manifest: %w", lastErr)
	}
	// Refused before a byte is fetched: only GGUF models are used here.
	if err := ggufNamed(m, id); err != nil {
		return err
	}
	if max := int64(n.Cfg.Weights.MaxDiskGB) << 30; max > 0 && m.TotalSize() > max {
		return fmt.Errorf("model is %d MB, above weights.max_disk_gb", m.TotalSize()>>20)
	}
	if err := n.Store.PutModel(store.Model{ID: string(id), Manifest: canon, Complete: false, Seed: n.Cfg.Weights.Seed}); err != nil {
		return err
	}
	n.Log.Info("downloading model from group members", "model", id.Short(), "sources", len(first), "through_relay", nRelayed.Load(), "bytes", m.TotalSize())
	last := time.Now()
	var progMu sync.Mutex
	opt.Idle = func(src weights.Source) {
		// It gives its place up now, if it has one, and its worker ends.
		if ps := src.(*pullSource); ps.Relayed() {
			now := time.Now().UnixNano()
			ps.passed.Store(now)
			ps.idle.Store(now)
			ps.out.Store(true)
			gaveUp.Store(true)
		}
	}
	opt.Dropped = func(src weights.Source) bool { return src.(*pullSource).out.Load() }
	opt.Verified = func(src weights.Source) {
		src.(*pullSource).good.Add(1)
		src.(*pullSource).noteGood(time.Now().UnixNano())
		n.mu.Lock()
		from[src.(*pullSource).Group()] = true
		n.mu.Unlock()
	}
	started := false
	err := n.Weights.DownloadFrom(ctx, m, id, func(ctx context.Context) []weights.Source {
		if !started {
			started = true
			return first
		}
		return feed(ctx, nil)
	}, opt, func(p weights.Progress) {
		working.Store(int64(p.Sources))
		progMu.Lock()
		defer progMu.Unlock()
		if report != nil && (time.Since(last) > 200*time.Millisecond || p.DoneBytes == p.TotalBytes) {
			last = time.Now()
			report(PullProgress{ModelID: string(id), Name: m.Name, Sources: p.Sources, Relayed: int(nRelayed.Load()),
				DoneBytes: p.DoneBytes, TotalBytes: p.TotalBytes, BadPieces: p.BadPieces})
		}
	})
	// The hashes say that the file is the one the manifest names, not that
	// it is a model, nor that the manifest describes it.
	if err == nil {
		// Not read is not refused: the files stay, and the next try
		// checks them again without fetching anything.
		if err = n.checkModelFile(m, id); errors.Is(err, errModelFileNotRead) {
			return err
		}
	} else if !errors.Is(err, weights.ErrManifestWrong) {
		// Stopped or failed: what arrived stays for the next try.
		return err
	}
	if err != nil {
		// A manifest that contradicts itself or its file can never be
		// completed, and a member can write any number of them: nothing
		// of the model is kept, no file and no record.
		_ = n.Store.SetModelFlag(string(id), "seed", false)
		_ = n.Weights.Remove(id)
		_ = n.Store.DeleteModel(string(id))
		n.Log.Warn("downloaded model refused", "model", id.Short(), "err", err)
		return err
	}
	if err := n.Store.SetModelFlag(string(id), "complete", true); err != nil {
		return err
	}
	// Signatures are kept only now, for a model that is here and checked:
	// before (finding R2-FILES-1) they were stored before the first byte
	// and stayed when the download stopped, so 16 signatures of keys nobody
	// knows, sent first by a member without the file, kept every later one
	// out. Those that came with the manifest, and those of the members
	// that sent pieces that matched: they hold the model.
	n.keepSignatures(id, sigs, sigGroup)
	srcMu.Lock()
	var holders []*pullSource
	for p, src := range sources {
		if p != sigPeer && src.good.Load() > 0 && len(holders) < n.Cfg.Weights.MaxSources {
			holders = append(holders, src)
		}
	}
	srcMu.Unlock()
	for _, src := range holders {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, _, more, err := n.Host.FetchManifest(sctx, src.Group(), src.Peer(), id)
		cancel()
		if err == nil {
			n.keepSignatures(id, more, n.Groups.Get(src.Group()))
		}
	}
	// The groups the model came from may copy it from here as well: they
	// hold it already, and a model spreads through a large group only if
	// those who have it pass it on. It gives nobody the use of this
	// computer, and the user can switch it off on the Group page.
	if n.Cfg.Weights.Seed {
		n.mu.Lock()
		groups := make([]string, 0, len(from))
		for g := range from {
			groups = append(groups, g)
		}
		n.mu.Unlock()
		for _, g := range groups {
			// Written down per model, so it also holds when the group
			// stops being one that gets everything. A choice the user
			// already made for this model and group is left alone.
			if gm, err := n.Store.GroupModels(g); err == nil {
				if _, chosen := gm[string(id)]; !chosen {
					_ = n.Store.SetGroupModel(g, string(id), false, true)
				}
			}
		}
	}
	// Bind only the name the user typed, and only if it is free here. Names
	// that peers attach to a model are their claims; adopting them would let
	// a peer decide what a name means on this node.
	alias := ""
	if !manifest.ValidID(name) {
		if _, err := n.Store.ResolveAlias(name); err != nil && n.Store.SetAlias(name, string(id), false) == nil {
			alias = name
		}
	}
	n.Log.Info("model downloaded and verified", "model", id.Short())
	if report != nil {
		report(PullProgress{ModelID: string(id), Name: m.Name, Alias: alias, Sources: int(nSources.Load()), Relayed: int(nRelayed.Load()),
			DoneBytes: m.TotalSize(), TotalBytes: m.TotalSize(), Done: true})
	}
	return nil
}

// RemoveModel deletes a model from this node: its files, its record, its
// names, its signatures and what each group may do with it. name is an
// alias or a ModelID. A model that is loaded or being downloaded is not
// removed: stop it first.
func (n *Node) RemoveModel(name string) (manifest.ID, error) {
	id, err := n.resolveLocal(name)
	if err != nil {
		return "", err
	}
	n.mu.Lock()
	_, loaded := n.engines[id]
	if _, ok := n.loading[id]; ok {
		loaded = true
	}
	_, pulling := n.pulls[id]
	if !loaded && !pulling {
		// Held like a download while the files go, so that neither a
		// download (Pull) nor a load (startEngine) of it starts.
		n.pulls[id] = map[string]bool{}
	}
	n.mu.Unlock()
	switch {
	case loaded:
		return "", fmt.Errorf("model %s is loaded; stop it first", id.Short())
	case pulling:
		return "", fmt.Errorf("model %s is being downloaded; wait for the download or stop it first", id.Short())
	}
	defer func() {
		n.mu.Lock()
		delete(n.pulls, id)
		n.mu.Unlock()
	}()
	// First it stops being offered: with the download switch off no member
	// is given its manifest, piece list or pieces any more (seedable).
	// Then the files, then the record: if the files cannot be removed the
	// record stays, and the removal can be asked for again.
	if err := n.Store.SetModelFlag(string(id), "seed", false); err != nil {
		return "", err
	}
	if err := n.Weights.Remove(id); err != nil {
		return "", err
	}
	if err := n.Store.DeleteModel(string(id)); err != nil {
		return "", err
	}
	_ = n.Store.DeleteKV(refusedKey(id))
	n.Log.Info("model removed", "model", id.Short())
	return id, nil
}

// PieceLen is the length of a piece that may be given to the group, from
// the manifest alone (p2p.Services).
func (s *services) PieceLen(groupID, modelID string, file, piece int) (int, pb.ErrorCode) {
	m, _, code := s.seedable(groupID, modelID)
	if code != 0 {
		return 0, code
	}
	l, ok := weights.PieceLen(m, file, piece)
	if !ok {
		return 0, pb.ErrorCode_NOT_FOUND
	}
	return l, 0
}

// maxModelSigs is how many signatures are kept for a model and sent with
// its manifest.
const maxModelSigs = 16

// keepSignatures stores the signatures of a model that verify, at most
// maxModelSigs for a model. A signature says "this signer vouches for this
// ModelID", nothing more, and anyone can make keys and sign with them: so
// those of members of the group g they came in go first, only so many are
// looked at (sigsToUse), and when the places are full the signature of a
// member of g takes the place of one whose signer is in none of this
// node's groups.
func (n *Node) keepSignatures(id manifest.ID, sigs []*pb.Signature, g *group.Group) {
	have := map[string]bool{}
	var strangers []string
	if old, err := n.Store.Signatures(string(id)); err == nil {
		for _, sg := range old {
			have[sg.Signer] = true
			if p, err := peer.Decode(sg.Signer); err != nil || !n.Groups.IsMember(p) {
				strangers = append(strangers, sg.Signer)
			}
		}
	}
	for _, sg := range sigsToUse(sigs, g) {
		p, err := peer.Decode(sg.Signer)
		if err != nil || have[sg.Signer] {
			continue
		}
		member := g != nil && g.IsMember(p)
		if len(have) >= maxModelSigs && (!member || len(strangers) == 0) {
			if !member {
				break // members come first: nothing that follows gets a place
			}
			continue
		}
		if identity.Verify(p, manifestSigDomain, []byte(id), sg.Signature) != nil {
			continue
		}
		if len(have) >= maxModelSigs {
			out := strangers[0]
			if n.Store.DeleteSignature(string(id), out) != nil {
				continue
			}
			strangers = strangers[1:]
			delete(have, out)
		}
		if n.Store.PutSignature(string(id), sg.Signer, sg.Signature) == nil {
			have[sg.Signer] = true
			if !n.Groups.IsMember(p) {
				strangers = append(strangers, sg.Signer)
			}
		}
	}
}

// sigsToUse puts a model's signatures in the order in which they are kept
// or sent: those of members of the group first (they are people the user
// knows of), then the others; at most maxModelSigs of each, one for each
// signer. What it returns is not verified.
func sigsToUse(sigs []*pb.Signature, g *group.Group) []*pb.Signature {
	var members, others []*pb.Signature
	seen := map[string]bool{}
	for _, sg := range sigs {
		if sg == nil || seen[sg.Signer] || len(sg.Signer) > 128 {
			continue
		}
		p, err := peer.Decode(sg.Signer)
		if err != nil {
			continue
		}
		seen[sg.Signer] = true
		switch {
		case g != nil && g.IsMember(p):
			if len(members) < maxModelSigs {
				members = append(members, sg)
			}
		case len(others) < maxModelSigs:
			others = append(others, sg)
		}
	}
	return append(members, others...)
}

// ggufNamed: the manifest says GGUF, and it has one file, the one an
// engine is given, with a GGUF name. Manifests with more files are valid;
// this node does not load them, as nothing would check the other files
// (an import makes manifests with one file only).
func ggufNamed(m *manifest.Manifest, id manifest.ID) error {
	if len(m.Files) != 1 {
		return fmt.Errorf("model %s is refused: only a model in one file is used, and its manifest names %d files", id.Short(), len(m.Files))
	}
	if m.Format != "gguf" || !strings.HasSuffix(strings.ToLower(m.Files[0].Path), ".gguf") {
		return fmt.Errorf("model %s is refused: only GGUF models are used, and its manifest names the format %q and the file %q",
			id.Short(), manifest.CleanText(m.Format, 40), manifest.CleanText(m.Files[0].Path, 120))
	}
	return nil
}

// errModelFileNotRead: the model's file could not be read for the check.
// The model is not refused and nothing of it is deleted.
var errModelFileNotRead = errors.New("the model's file could not be read to check it; try again")

// checkModelFile reads the model's first file as GGUF and compares what
// the manifest says about it with what the file says: the same fields an
// import takes from the file (weights.ImportGGUF). It runs after a download
// and before every load, so a file that is not a model, or a manifest that
// names another architecture, number of parameters, context length,
// quantization or chat template than the file has, never reaches an engine.
func (n *Node) checkModelFile(m *manifest.Manifest, id manifest.ID) error {
	if err := ggufNamed(m, id); err != nil {
		return err
	}
	info, err := manifest.ReadGGUF(n.Weights.FilePath(id, m.Files[0].Path))
	// The file could not be opened or read (an error of the file system,
	// not one of the reader): that says nothing about the model.
	if pe := (*fs.PathError)(nil); errors.As(err, &pe) {
		return fmt.Errorf("model %s: %w: %s", id.Short(), errModelFileNotRead, manifest.CleanText(pe.Err.Error(), 200))
	}
	if err != nil {
		return fmt.Errorf("model %s is refused: its file cannot be read as GGUF: %s", id.Short(), manifest.CleanText(err.Error(), 200))
	}
	differ := func(what, file, man string) error {
		return fmt.Errorf("model %s is refused: the manifest does not describe the file: %s is %q in the file and %q in the manifest",
			id.Short(), what, manifest.CleanText(file, 80), manifest.CleanText(man, 80))
	}
	switch {
	case info.SplitCount > 1:
		return fmt.Errorf("model %s is refused: its file is one of %d parts of a split model; only a model in one file is used", id.Short(), info.SplitCount)
	case info.Architecture != m.Architecture:
		return differ("the architecture", info.Architecture, m.Architecture)
	case info.ParameterCount != m.ParameterCount:
		// Counted from the file's tensor list, by an import as well: the
		// size a model is shown with is not the writer's word.
		return differ("the number of parameters", strconv.FormatInt(info.ParameterCount, 10), strconv.FormatInt(m.ParameterCount, 10))
	case info.ContextLength != m.ContextLength:
		return differ("the context length", strconv.FormatInt(info.ContextLength, 10), strconv.FormatInt(m.ContextLength, 10))
	case info.Quantization != m.Quantization:
		return differ("the quantization", info.Quantization, m.Quantization)
	case info.ChatTemplateSHA256 != m.ChatTemplateSHA256:
		return differ("the hash of the chat template", info.ChatTemplateSHA256, m.ChatTemplateSHA256)
	}
	return nil
}

// relayBelow: members reached through a relay are asked for pieces only
// while fewer than this many members can be reached directly.
const relayBelow = 4

// relayMost: and then at most this many of them at the same time.
const relayMost = 2

// feedSources is what a download takes pieces from: the members reached
// directly and the members behind a relay that have a place
// (giveRelayPlaces), `most` in all. Until 2026-12-29 it took the first
// relayMost members behind a relay whether they had a place or not, so a
// member that waited for its next place was asked all the same.
func feedSources(direct, relayed []*pullSource, most int) []*pullSource {
	use := direct
	for _, src := range relayed {
		if !src.out.Load() {
			use = append(use, src)
		}
	}
	return use[:min(len(use), most)]
}

// feedReuse says whether the last answer to "who has the model" is used
// again, and nobody is asked: have = there is one, since = how old it is,
// wait = feedPace, working = the download takes pieces from a source,
// gaveUp = a member behind a relay gave its place up since the last look
// (the next one of the same answer takes it), waiting = there is no
// source only because such members wait for their next place. Without
// `waiting`, a download whose only member waits would ask every link four
// times in every Refresh, as a download without a source does.
func feedReuse(have bool, since, wait time.Duration, working, gaveUp, waiting bool) bool {
	if !have {
		return false
	}
	return since < wait && (working || gaveUp) || waiting && since < feedFastest
}

// feedPace is how long the answer to "who has the model" is used before
// the question is asked again: `wait` was the time before, `asked` says
// that this answer is a new one, `sources` is how many members the
// download uses of it. See feedFastest.
func feedPace(wait time.Duration, asked bool, sources int) time.Duration {
	switch {
	case sources == 0:
		return 0
	case sources < relayBelow:
		return feedFastest
	case !asked:
		return max(wait, feedFastest)
	}
	return min(max(2*wait, feedFastest), feedSlowest)
}

// relayLend: every so many turns one of the places for members behind a
// relay is lent for a turn to the members that wait (giveRelayPlaces).
const relayLend = 4

// relayLending is a download's state for that: when the place is lent
// next, or since when it is (Unix nanoseconds).
type relayLending struct{ from int64 }

// relayTurns: a member behind a relay that has one of these places and
// sends no piece that matches its hash for this many times the download's
// Refresh (a minute) gives the place to the next one. A member that says
// it holds no piece this node lacks gives it up at once.
const relayTurns = 6

// How long the answer to "who has this model" is used again while it
// still gives sources: feedFastest while it gives fewer than relayBelow,
// and with more from feedFastest, doubling with every question, to
// feedSlowest (feedPace). A question goes to every link, so a download
// with few sources asks 6 times a minute at most.
//
// Until 2026-12-29 the wait doubled every time the download looked at its
// sources (every Refresh), also when it only used the last answer again:
// the question was asked at the start, 10 s later and then every 80 s,
// however few sources the answer gave. A download that began when one
// member had the model kept that one source for 80 s.
const (
	feedFastest = 10 * time.Second
	feedSlowest = 80 * time.Second
)

// giveRelayPlaces orders the members behind a relay that a download could
// ask, and gives the first `places` of them a place: only those are asked.
//
// The order is not for a member to decide: not by its place in the order
// of peer IDs, and not by saying that it has the whole model. First come
// those that proved to hold the model (a piece of theirs matched its
// hash) and have not given a place up since; last those that failed or
// sent pieces that did not match; between them, those that never had a
// place in an order drawn for this download, then those that gave one up,
// the longest ago first.
//
// And a place is not kept by holding it. A member gives its place up when
// it had it for `turn` and no piece of it matched in that time, or, at
// once, when it says that it holds no piece this node lacks (Pull's
// Options.Idle). Then the next one is asked, and the member's turn comes
// again after the others. Before, the two that the draw named kept their
// places for the whole download whatever they did: when neither held a
// piece, as with other members that had just begun the same download, the
// download waited for them and never asked the member that had the model.
// In the simulation with every node behind a relay, 3 of 10 runs with 10
// nodes had every download wait like that for the whole StallWait. A
// member that only says "busy", or sends a piece slower than can be
// waited for, kept its place the same way; now it has it for one turn in
// as many as there are members to ask.
//
// Two things keep members that proved themselves from holding the places
// against everybody else (a review of this rule, F3: two members that
// work together sent one piece each every 50 s and kept both places for
// the whole download). Among them, those whose pieces come quickly go
// first (pace). And every relayLend turns one place is lent for a turn to
// the members that wait, the one that waits longest first; one that holds
// nothing gives it back at once and the next is tried, each once (lend is
// the download's state for it; nil lends nothing). A member that sends
// pieces in its trial has proved itself and is ordered by its pace.
//
// A member whose request failed loses its place as if it gave it up when
// its minute as "failed" is over: it comes back behind the members that
// wait by then, not as one that never had a place (F4).
func giveRelayPlaces(relayed []*pullSource, places int, turn time.Duration, at time.Time, lend *relayLending) {
	now := at.UnixNano()
	for _, src := range relayed {
		if src.since == 0 || src.out.Load() {
			continue
		}
		if now-max(src.since, src.lastGood.Load()) > int64(turn) {
			src.passed.Store(now)
		}
		if failed := src.failed.Load(); src.standing() == 2 && failed != 0 {
			src.passed.Store(max(src.passed.Load(), failed+int64(time.Minute)))
		}
	}
	// A member that gave its place up because it holds nothing new gets
	// none before a Refresh has passed since: with nobody else to ask it
	// got the place back at once, and was asked what it has four times in
	// every Refresh. The place itself goes on to the next member now.
	refresh := int64(turn) / relayTurns
	resting := func(c *pullSource) bool {
		idle := c.idle.Load()
		return idle != 0 && now-idle < refresh
	}
	slices.SortStableFunc(relayed, func(a, b *pullSource) int {
		if ra, rb := resting(a), resting(b); ra != rb {
			if ra {
				return 1
			}
			return -1
		}
		ca, cb := a.class(), b.class()
		if c := cmp.Compare(ca, cb); c != 0 {
			return c
		}
		switch ca {
		case 0:
			if c := cmp.Compare(a.pace(now, turn), b.pace(now, turn)); c != 0 {
				return c
			}
		case 1:
			if c := cmp.Compare(a.passed.Load(), b.passed.Load()); c != 0 {
				return c
			}
		}
		return cmp.Compare(a.draw, b.draw)
	})
	if lend != nil && places > 0 && len(relayed) > places {
		if lend.from == 0 || now >= lend.from+int64(turn) {
			lend.from = now + relayLend*int64(turn)
		}
		// While a place is lent: the first member that waits and was
		// not tried since the lending began takes the last place, if
		// every place is held by a member that proved itself.
		if now >= lend.from && relayed[places-1].class() == 0 {
			for i := places; i < len(relayed); i++ {
				if c := relayed[i]; c.class() == 1 && c.passed.Load() < lend.from && !resting(c) {
					copy(relayed[places:i+1], relayed[places-1:i])
					relayed[places-1] = c
					break
				}
			}
		}
	}
	for i, src := range relayed {
		if i >= places || resting(src) {
			src.since = 0
			src.out.Store(true)
			continue
		}
		// Also when it gave the place up itself and got it again: its
		// turn starts now.
		if src.since == 0 || src.out.Load() {
			src.since = now
		}
		src.out.Store(false)
	}
}

// pullSource is one member a download takes pieces from. It counts the
// piece bytes the member delivered, valid or not.
type pullSource struct {
	*p2p.PeerSource
	n     *atomic.Int64
	whole bool // the member says it has the whole model

	draw   uint64       // this download's random place among equals
	sent   atomic.Int64 // pieces it delivered
	good   atomic.Int64 // of them: matched their hash
	failed atomic.Int64 // when a request for a piece last failed (not "busy"), Unix nanoseconds

	// For a member behind a relay (times in Unix nanoseconds, 0 = never):
	// since when it has one of the download's places for such members
	// (set by the feed only); when a piece of it last matched its hash;
	// when it last gave a place up without one; and whether it has no
	// place now, so that its worker ends.
	since    int64
	lastGood atomic.Int64
	idle     atomic.Int64 // when it last gave a place up because it held nothing new
	gap      atomic.Int64 // the time between its last two pieces that matched, 0 = not two yet
	passed   atomic.Int64
	out      atomic.Bool
}

// noteGood notes a piece of the member that matched its hash.
func (c *pullSource) noteGood(now int64) {
	if last := c.lastGood.Swap(now); last != 0 {
		c.gap.Store(now - last)
	}
}

// pace orders members that proved to hold the model by how quickly their
// pieces come: 0 when the time between the last two, and the time since
// the last one, are under an eighth of a turn; 1 under half a turn; 2
// above. In steps, so that members of about the same speed keep the order
// of the draw and do not change places all the time.
func (c *pullSource) pace(now int64, turn time.Duration) int {
	d := max(c.gap.Load(), now-c.lastGood.Load())
	switch {
	case d < int64(turn)/8:
		return 0
	case d < int64(turn)/2:
		return 1
	}
	return 2
}

// class is standing for the places: a member that proved to hold the
// model counts as proved only until it gives a place up without sending
// a piece; then it waits its turn like one that is not known.
func (c *pullSource) class() int {
	st := c.standing()
	if st == 0 && c.passed.Load() > c.lastGood.Load() {
		return 1
	}
	return st
}

// standing orders sources for the few places a download gives to members
// behind a relay: 0 proved to hold the model, 1 unknown, 2 failed within
// the last minute or delivered pieces that were not accepted. A download
// asks one source for one piece at a time, so more than two delivered
// pieces without a match are wrong ones.
func (c *pullSource) standing() int {
	switch {
	case c.sent.Load()-c.good.Load() > 2, time.Since(time.Unix(0, c.failed.Load())) < time.Minute:
		return 2
	case c.good.Load() > 0:
		return 0
	}
	return 1
}

func (c *pullSource) Piece(ctx context.Context, id manifest.ID, file, piece, wantLen int) ([]byte, error) {
	b, err := c.PeerSource.Piece(ctx, id, file, piece, wantLen)
	c.n.Add(int64(len(b)))
	switch {
	case err == nil:
		c.sent.Add(1)
	case !errors.Is(err, weights.ErrBusy) && ctx.Err() == nil:
		c.failed.Store(time.Now().UnixNano())
	}
	return b, err
}
