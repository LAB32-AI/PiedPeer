package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	mrand "math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/limits"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/router"
)

// Routing policies, from most to least private.
const (
	PolicyLocal  = "local-only"
	PolicyGroup  = "group-only"
	PolicyPublic = "public-allowed"
)

func policyRank(p string) int {
	switch p {
	case PolicyLocal:
		return 0
	case PolicyGroup:
		return 1
	case PolicyPublic:
		return 2
	}
	return -1
}

// RouteError is an error with an HTTP status for the API layer.
type RouteError struct {
	Status  int
	Code    string
	Message string
}

func (e *RouteError) Error() string { return e.Message }

func routeErr(status int, code, format string, a ...any) *RouteError {
	return &RouteError{Status: status, Code: code, Message: fmt.Sprintf(format, a...)}
}

type RouteRequest struct {
	Model    string // alias or ModelID
	Endpoint engine.Endpoint
	Body     []byte
	// Policy narrows the configured policy for this request; "" keeps it.
	Policy string
	// Group keeps the request inside one group (ID, end of an ID, or a
	// unique name). "" allows every group the user has not excluded.
	Group string
	// Unknown says that the caller showed no credential (the local API
	// sets it for a request without the admin token or an API key). Such
	// a request is refused when this node's engine already has as many
	// requests of the local API as it has slots plus limits.queue_length.
	Unknown bool
}

type RouteResult struct {
	ModelID     manifest.ID
	ServedBy    string // "local" or a peer ID
	Group       string // ID of the group the serving member was asked in; "" for local
	GroupName   string // that group's name, cleaned for display
	Status      int
	ContentType string
	Body        io.ReadCloser
}

type peerCaps struct {
	group *group.Group // the group the member was asked in
	peer  peer.ID
	caps  *pb.CapsResponse
	rtt   time.Duration
}

// requestGroups returns the groups this computer's own requests may go to:
// every group the user has not excluded, or just the one a request names.
func (n *Node) requestGroups(only *group.Group) []*group.Group {
	if only != nil {
		return []*group.Group{only}
	}
	var out []*group.Group
	for _, g := range n.Groups.All() {
		if !n.groupSettings(g.ID()).NoRequests {
			out = append(out, g)
		}
	}
	return out
}

// queryPeers asks every connected member of the allowed groups, in
// parallel, what it offers to that group. A member that is in two of our
// groups is asked once per group: its answer can differ.
//
// In a large group the connected members are a few of many. If f says what
// is looked for and too few of them have it, members this node has heard
// to have it are dialled and asked as well.
//
// THE RULE FOR A NAME. A name is resolved from what the members say, and
// two members that offer different models under one name must be noticed
// (resolve). So in a lookup by name every connected member adds its own
// word to that check: its answer in this lookup, or else its last answer
// from an earlier exchange, kept for knownTTL (keepSaid). A member that is
// marked as slow (slowLinkAfter) is given the shorter wait only if such an
// answer is kept; without one it has the lookup's whole limit, as every
// member had before there were marks. If it gives nothing then either, it
// is missed as it was then: f.missed counts it, and "not found" becomes
// "did not answer in time". On top of that, what links have passed on
// about a member that was missed counts for the name (f.also).
//
// That whole limit is paid once in slowLinkFor for a member, not in every
// lookup (second security review, R2-MSG-2 by name: a connected member
// that never answers held every lookup by name of its links for the whole
// limit, for as long as it stayed connected). A member that had the whole
// limit in a lookup by name and gave nothing is recorded (silentFor). In
// the lookups by name of the next slowLinkFor it is asked and waited for
// slowLinkAfter. If it has given nothing by then, the lookup is in the
// state the whole wait would have ended in: the member is missed,
// f.missed counts it, and what was heard about it is in f.also. Its
// silence is never read as agreement.
//
// The record must not take the word of a member that is only slow: one
// that answers after three seconds, with another model under the name,
// would be cut in every lookup and the name would resolve without it. So
// the exchange that the lookup stops waiting for goes on, up to the whole
// limit (askSilent). An answer that comes then is kept as the member's
// word, the record is gone, and the next lookup counts it. Only a member
// that gives nothing within the whole limit, each time, stays cut.
//
// The record is made by an exchange that had the whole limit, failed, and
// took slowLinkAfter or longer, however it ended: a member that breaks
// the stream a moment before the limit held the lookup too. One that
// fails at once (a refused stream) makes none, nor does a lookup that its
// caller gave up. A member that is only slow is not harmed by a record,
// because of the exchange that goes on. And a lookup that is a second try with more time (f.again:
// after "not found" with members missed, in Route and Pull) does not look
// at the record: every member has the whole limit there, as before.
// A lookup by ModelID needs none of this: the ID is the model.
func (n *Node) queryPeers(ctx context.Context, timeout time.Duration, only *group.Group, f *find) []peerCaps {
	parent := ctx
	groups := n.requestGroups(only)
	found := 0
	large, done := false, false
	enough := make(chan struct{})
	counted := map[peer.ID]bool{}
	for _, g := range groups {
		large = large || !n.Host.AllLinked(g)
	}
	if large && f != nil {
		// The wait ends early when enough members are found (below), so
		// a longer limit costs nothing when all is well, and a busy link
		// gets the time to answer when nobody else has the model.
		timeout = max(timeout, 5*time.Second)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	byName := f != nil && !slices.ContainsFunc(f.names, manifest.ValidID)
	var mu sync.Mutex
	var out []peerCaps
	var wg sync.WaitGroup
	var asked []peerCaps // whom, not what they said
	for _, g := range groups {
		for _, p := range n.Host.ConnectedIn(g) {
			asked = append(asked, peerCaps{group: g, peer: p})
			wg.Add(1)
			go func(g *group.Group, p peer.ID) {
				defer wg.Done()
				var want []string
				if f != nil && !n.Host.AllLinked(g) {
					// In a large group the answer also names members
					// that are heard to have what is looked for.
					for _, nm := range f.names {
						if nm != "" && len(nm) <= 128 && len(want) < 4 {
							want = append(want, nm)
						}
					}
				}
				pc, live, ok := n.askMember(ctx, parent, g, p, byName, byName, f != nil && f.again, slowLinkAfter, func(ctx context.Context) (*pb.CapsResponse, time.Duration, error) {
					return n.Host.QueryCapsFor(ctx, g.ID(), p, want)
				})
				if !ok {
					return
				}
				mu.Lock()
				out = append(out, pc)
				// Only a model that is looked for by its ID ends the wait
				// early. A name still has to be resolved, and for that
				// every link is heard, up to the time limit: ending early
				// on the word of the quickest links was tried and taken
				// out again, because what the slower ones would have said
				// cannot be known.
				if live && f != nil && large && f.enough > 0 && !done && !counted[p] &&
					f.byID(pc.caps.Models) && n.usable(f, p, pc.caps) {
					counted[p] = true
					if found++; found >= f.enough {
						done = true
						close(enough)
					}
				}
				mu.Unlock()
			}(g, p)
		}
	}
	all := make(chan struct{})
	go func() { wg.Wait(); close(all) }()
	select {
	case <-all:
	case <-enough:
		// In a large group one slow link out of twenty is the rule, not
		// the exception. With enough members found, the others get a
		// moment and are then left out.
		select {
		case <-all:
		case <-time.After(slowLinkWait):
		}
	}
	mu.Lock()
	out = slices.Clone(out)
	mu.Unlock()
	if f != nil {
		f.missed = len(asked) - len(out)
		have := 0
		// Not asked a second time as "heard to offer it": those whose
		// word this lookup has.
		heardFrom := map[peer.ID]bool{}
		for _, pc := range out {
			heardFrom[pc.peer] = true
			if n.usable(f, pc.peer, pc.caps) {
				have++
			}
		}
		for _, pc := range asked {
			if !slices.ContainsFunc(out, func(o peerCaps) bool { return o.peer == pc.peer && o.group == pc.group }) {
				if ms := n.heardAbout(pc.group, pc.peer); len(ms) > 0 {
					f.also = append(f.also, peerCaps{group: pc.group, peer: pc.peer, caps: &pb.CapsResponse{Models: ms}})
				}
				// A member on record as silent was asked a moment ago and
				// is missed; asking it once more as "heard to offer it"
				// would be the same wait again.
				if byName && !f.again && n.silentFor(pc.group.ID(), pc.peer) {
					heardFrom[pc.peer] = true
				}
			}
		}
		if have < f.enough {
			hctx, hcancel := context.WithTimeout(parent, timeout+3*time.Second)
			got, missed := n.askHeard(hctx, groups, f, heardFrom, have)
			hcancel()
			out, f.also = append(out, got...), append(f.also, missed...)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].peer != out[j].peer {
			return out[i].peer < out[j].peer
		}
		return out[i].group.ID() < out[j].group.ID()
	})
	return out
}

// askMember asks one member in a lookup and returns its word: the answer
// it gave now (live), or else the last one kept from it. A member marked
// as slow is waited for a shorter time (linkWait), unless whole is set and
// no answer is kept from it: then it has the lookup's whole limit (see
// queryPeers, the rule for a name), once in slowLinkFor. name says that
// the lookup is by name: a member that had the whole limit in such a
// lookup and gave nothing is recorded as silent (silentFor), and is then
// waited for slowLinkAfter (askSilent), unless again is set.
//
// ctx carries the lookup's limit; caller is the context of whoever asked
// for the lookup.
func (n *Node) askMember(ctx, caller context.Context, g *group.Group, p peer.ID, whole, name, again bool, after time.Duration,
	query func(context.Context) (*pb.CapsResponse, time.Duration, error)) (pc peerCaps, live, ok bool) {
	kept, has := n.lastSaid(g.ID(), p)
	wait := n.linkWait(p, after)
	if whole && !has {
		if !again && n.silentFor(g.ID(), p) {
			return n.askSilent(ctx, g, p, query)
		}
		wait = 0
	}
	qctx := ctx
	if wait > 0 {
		var qcancel context.CancelFunc
		qctx, qcancel = context.WithTimeout(ctx, wait)
		defer qcancel()
	}
	start := time.Now()
	caps, rtt, err := query(qctx)
	// How long the exchange took counts, not how it ended: a member that
	// resets the stream or answers just before the limit held the lookup
	// as well. A shortened wait that ran out is late whatever was
	// measured: it can be as long as the threshold, and the measuring
	// starts a moment after it. Not counted: a lookup that ended early
	// or was given up by its caller.
	if took := time.Since(start); ctx.Err() != context.Canceled && caller.Err() == nil {
		cut := wait > 0 && err != nil && qctx.Err() == context.DeadlineExceeded && ctx.Err() == nil
		n.setSlowLink(p, cut || took >= after, err == nil && took < after)
		// It had the lookup's whole limit, held the lookup for the
		// threshold or longer and gave nothing, however that ended:
		// one that breaks the stream just before the limit held the
		// lookup as well. Nothing is kept from it. (A caller's own
		// time limit is looked at by the clock: the stream has the
		// same deadline and may report it a moment before caller.Err
		// does.)
		if cd, limited := caller.Deadline(); name && !has && wait == 0 && err != nil && took >= after &&
			(!limited || time.Now().Before(cd)) {
			n.setSilent(g, p)
		}
	}
	if err != nil {
		n.Log.Debug("capability query failed", "peer", p.String(), "err", err)
		return kept, false, has
	}
	n.learnAsked(g, p, caps, rtt)
	// What it has heard is learned; what it offers itself is kept.
	caps.Known = nil
	pc = peerCaps{g, p, caps, rtt}
	n.keepSaid(pc)
	return pc, true, true
}

// askSilent asks a member that is on record as silent in lookups by name
// (queryPeers, the rule for a name). The lookup waits slowLinkAfter for
// its word. The exchange has the lookup's whole limit all the same, on
// its own: what the member answers after the lookup stopped waiting is
// kept (keepSaid, which drops the record) and counts in the next lookup.
// One such exchange runs for a member and group at a time; a lookup that
// finds one running waits for that one.
func (n *Node) askSilent(ctx context.Context, g *group.Group, p peer.ID,
	query func(context.Context) (*pb.CapsResponse, time.Duration, error)) (pc peerCaps, live, ok bool) {
	key := saidKey{g.ID(), p}
	k := &n.known
	k.mu.Lock()
	done := k.asking[key]
	if done == nil && n.life.Err() != nil {
		k.mu.Unlock()
		return peerCaps{}, false, false // the node is closing
	}
	if done == nil {
		done = make(chan struct{})
		if k.asking == nil {
			k.asking = map[saidKey]chan struct{}{}
		}
		k.asking[key] = done
		limit := 5 * time.Second
		if d, has := ctx.Deadline(); has {
			limit = time.Until(d)
		}
		n.asks.Add(1)
		go func() {
			defer n.asks.Done()
			// It lasts as long as the node at most: Close waits for it.
			bctx, cancel := context.WithTimeout(n.life, limit)
			defer cancel()
			caps, rtt, err := query(bctx)
			if err != nil {
				n.Log.Debug("capability query failed", "peer", p.String(), "err", err)
			} else if n.life.Err() == nil && g.IsMember(p) {
				n.learnAsked(g, p, caps, rtt)
				caps.Known = nil
				n.keepSaid(peerCaps{g, p, caps, rtt})
			}
			k.mu.Lock()
			delete(k.asking, key)
			k.mu.Unlock()
			close(done)
		}()
	}
	k.mu.Unlock()
	t := time.NewTimer(slowLinkAfter)
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		n.setSlowLink(p, true, false)
	case <-ctx.Done():
	}
	pc, ok = n.lastSaid(g.ID(), p)
	return pc, false, ok
}

// resolveAmong is resolve with the rule for a name (queryPeers): what
// links passed on about members that gave no answer (also) cannot name a
// model, but it can show that members disagree about the name.
func (n *Node) resolveAmong(name string, peers, also []peerCaps) (manifest.ID, *RouteError) {
	id, rerr := n.resolve(name, peers)
	if rerr == nil && len(also) > 0 {
		if _, e := n.resolve(name, slices.Concat(peers, also)); e != nil && e.Status == 409 {
			return "", e
		}
	}
	return id, rerr
}

// usable reports whether a member's answer counts as "has what is looked
// for": it offers it, and for a request it is not paused, has a free
// slot, and did not fail a request of this node lately. What a member
// says is its claim; one that said so and then failed is still asked, but
// is no reason to stop looking for others.
func (n *Node) usable(f *find, p peer.ID, caps *pb.CapsResponse) bool {
	if !f.in(caps.Models) {
		return false
	}
	return !f.serving || !caps.Paused && caps.FreeSlots > 0 && n.failures.Count(p.String()) == 0
}

// lookup is one answer to "who serves this model", shared by the requests
// of this node that ask the same within lookupAge.
type lookup struct {
	done   chan struct{}
	at     time.Time
	peers  []peerCaps
	also   []peerCaps // find.also
	missed int
	found  bool // a member serves the model

	mu   sync.Mutex
	used map[string]int // requests sent to each member on this answer
}

func (l *lookup) heardAlso() []peerCaps {
	if l == nil {
		return nil
	}
	return l.also
}

// taken is how many requests went to a member on this answer.
func (l *lookup) taken(p string) int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used[p]
}

func (l *lookup) take(p string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.used[p]++
	l.mu.Unlock()
}

// How long an answer is shared, and how many are kept at most.
const (
	lookupAge  = time.Second
	lookupKeep = 256
)

// lookFor asks the members who serves a model, once for all requests of
// this node that ask the same at the same time. Before, every request
// asked every link itself: three requests at once were three times twenty
// streams (docs/RESEARCH.md, section 3). Every request still resolves the
// name and chooses its member itself, from the same answers.
func (n *Node) lookFor(ctx context.Context, only *group.Group, model, localID string) *lookup {
	// The groups that are asked are part of the question: a group the
	// user just excluded is not answered from before.
	key := model + "\x00" + localID
	for _, g := range n.requestGroups(only) {
		key += "\x00" + g.ID()
	}
	n.lookMu.Lock()
	if n.looks == nil {
		n.looks = map[string]*lookup{}
	}
	l := n.looks[key]
	if l != nil {
		select {
		case <-l.done:
			// A finished answer is used again only if it names a member
			// that serves the model: that member checks the request
			// itself. "Nobody has it" is asked again every time, so a
			// model that was just shared is found at once.
			if !l.found || time.Since(l.at) > lookupAge {
				l = nil
			}
		default:
		}
	}
	if l != nil {
		n.lookMu.Unlock()
		select {
		case <-l.done:
			return l
		case <-ctx.Done():
			return &lookup{used: map[string]int{}}
		}
	}
	l = &lookup{done: make(chan struct{}), used: map[string]int{}}
	if len(n.looks) >= lookupKeep {
		for k, o := range n.looks {
			select {
			case <-o.done:
				if time.Since(o.at) > lookupAge {
					delete(n.looks, k)
				}
			default:
			}
		}
	}
	shared := len(n.looks) < lookupKeep
	if shared {
		n.looks[key] = l
	}
	n.lookMu.Unlock()
	f := &find{names: []string{model, localID}, serving: true, enough: 2}
	// Not bound to the first request alone: the others wait for it too.
	qctx := ctx
	if shared {
		var cancel context.CancelFunc
		qctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
	}
	l.peers = n.queryPeers(qctx, 2*time.Second, only, f)
	l.missed, l.also, l.at = f.missed, f.also, time.Now()
	l.found = slices.ContainsFunc(l.peers, func(pc peerCaps) bool { return f.in(pc.caps.Models) })
	close(l.done)
	return l
}

// effectivePolicy applies a per-request policy. A request may only narrow
// the configured policy; it can never widen it.
func (n *Node) effectivePolicy(requested string) (string, *RouteError) {
	cfg := n.Cfg.Routing.Policy
	if requested == "" {
		return cfg, nil
	}
	if policyRank(requested) < 0 {
		return "", routeErr(400, "bad_policy", "unknown routing policy %q; use local-only or group-only", requested)
	}
	if policyRank(requested) > policyRank(cfg) {
		return "", routeErr(403, "policy_denied", "this request asks for routing policy %q but the node is configured as %q; a request cannot widen the policy", requested, cfg)
	}
	return requested, nil
}

// resolve turns a name into a ModelID. A local alias is the user's own
// choice and wins. Otherwise group members are asked; if they disagree about
// which model the name means, that is an error — we never guess.
func (n *Node) resolve(name string, peers []peerCaps) (manifest.ID, *RouteError) {
	if manifest.ValidID(name) {
		return manifest.ID(name), nil
	}
	if id, err := n.Store.ResolveAlias(name); err == nil {
		return manifest.ID(id), nil
	}
	found := map[string][]string{}
	for _, pc := range peers {
		for _, mi := range pc.caps.Models {
			if !manifest.ValidID(mi.ModelId) {
				continue
			}
			for _, nm := range cleanNames(mi.Names) {
				if nm == name {
					found[mi.ModelId] = append(found[mi.ModelId], pc.peer.String())
				}
			}
		}
	}
	switch len(found) {
	case 0:
		return "", routeErr(404, "model_not_found", "no model named %q on this node or on connected group members", name)
	case 1:
		for id := range found {
			return manifest.ID(id), nil
		}
	}
	var ids []string
	for id := range found {
		ids = append(ids, id[:12])
	}
	sort.Strings(ids)
	return "", routeErr(409, "ambiguous_model", "group members disagree about which model %q is (ModelIDs %s); ask for a ModelID, or set a local alias", name, strings.Join(ids, ", "))
}

// Route runs one request on the local engine or on a group member.
func (n *Node) Route(ctx context.Context, req RouteRequest) (*RouteResult, error) {
	policy, perr := n.effectivePolicy(req.Policy)
	if perr != nil {
		return nil, perr
	}
	if policy == PolicyPublic {
		// Public discovery is not built yet; fall back to the stricter level, never a looser one.
		policy = PolicyGroup
	}
	// A request can be kept inside one group. A group the user excluded
	// from their own requests is never used, also when it is named.
	var only *group.Group
	if req.Group != "" {
		g, err := n.Groups.Resolve(req.Group)
		if err != nil {
			return nil, routeErr(404, "group_not_found", "group %q: %v", manifest.CleanText(req.Group, 80), err)
		}
		if n.groupSettings(g.ID()).NoRequests {
			return nil, routeErr(403, "group_excluded", "this node is set not to send its own requests to group %q", manifest.CleanText(g.Name(), 64))
		}
		only = g
	}
	var peers []peerCaps
	localID, localErr := n.Store.ResolveAlias(req.Model)
	if manifest.ValidID(req.Model) {
		localID, localErr = req.Model, nil
	}
	_, localReady := n.readyEngine(manifest.ID(localID))
	needPeers := policy != PolicyLocal && !(localErr == nil && localReady)
	var look *lookup
	if needPeers {
		look = n.lookFor(ctx, only, req.Model, localID)
		peers = look.peers
	}
	id, rerr := n.resolveAmong(req.Model, peers, look.heardAlso())
	if rerr != nil && rerr.Status == 404 && look != nil && look.missed > 0 && ctx.Err() == nil {
		// Members that did not answer in time may be the ones that have
		// the model. They are asked once more, and if some are silent
		// again the answer says so: "not found" would be a guess. Of
		// 3,000 simulated requests at once, 2 to 50 ended as "not found"
		// this way (docs/PERF-REVIEW.md, symptom 4).
		f := &find{names: []string{req.Model, localID}, serving: true, enough: 2, again: true}
		peers = n.queryPeers(ctx, 2*time.Second, only, f)
		look = &lookup{peers: peers, also: f.also, missed: f.missed, used: map[string]int{}}
		if id, rerr = n.resolveAmong(req.Model, peers, f.also); rerr != nil && rerr.Status == 404 && f.missed > 0 {
			return nil, routeErr(503, "lookup_timeout", "no model named %q was found, but %d connected group member(s) did not answer in time; try again", req.Model, f.missed)
		}
	}
	if rerr != nil {
		if policy == PolicyLocal && rerr.Status == 404 {
			rerr.Message += " (routing policy is local-only, so group members were not asked)"
		}
		return nil, rerr
	}

	// Collect and rank candidates.
	var cands []router.Candidate
	if eng, ok := n.readyEngine(id); ok {
		c := eng.Capabilities()
		cands = append(cands, router.Candidate{Peer: "", Name: "local", FreeSlots: c.Slots})
	}
	why := map[string]string{}
	// A member is a candidate once, whatever it says: only the first
	// entry for the model in its answer counts, and a member that offers
	// the model in several groups is asked in the first of them. A
	// member that was a candidate several times was asked several times,
	// and was its own "next member" when it did not answer.
	isCand := map[string]bool{}
	for _, pc := range peers {
		for _, mi := range pc.caps.Models {
			if mi.ModelId != string(id) {
				continue
			}
			if isCand[pc.peer.String()] {
				break
			}
			p := hostLabel(pc.peer.String())
			if n.Groups.Len() > 1 {
				p += " in group " + manifest.CleanText(pc.group.Name(), 64)
			}
			switch {
			case !mi.Serving:
				why[p] = "has the files but the model is not loaded"
			case pc.caps.Paused:
				why[p] = "sharing is paused"
			default:
				// The answer may be a moment old and shared with other
				// requests of this node: what they already took of the
				// member's free slots is taken off.
				cands = append(cands, router.Candidate{Peer: pc.peer.String(), Group: pc.group.ID(), Name: pc.group.MemberName(pc.peer),
					FreeSlots: max(int(pc.caps.FreeSlots)-look.taken(pc.peer.String()), 0), TPS: pc.caps.TokensPerSecond, RTT: pc.rtt,
					Failures: n.failures.Count(pc.peer.String())})
				isCand[pc.peer.String()] = true
			}
			break
		}
	}
	cands = router.Spread(router.Rank(cands), mrand.IntN)
	// Members that were outrun lately are asked after the others (see
	// the rules of asking below). Nothing else follows from the mark.
	slices.SortStableFunc(cands, func(a, b router.Candidate) int {
		late := func(c router.Candidate) int {
			if c.Peer != "" && n.outrun.Count(c.Peer) > 0 {
				return 1
			}
			return 0
		}
		return late(a) - late(b)
	})
	// The next turn of a conversation goes first to the member that
	// answered the turn before, if it has a free slot: its engine still
	// holds what it computed for the earlier turns.
	var talk [32]byte
	remotes := 0
	for _, c := range cands {
		if c.Peer != "" {
			remotes++
		}
	}
	keyed := false
	if remotes > 1 && (len(cands) == remotes) {
		if talk, keyed = conversationKey(id, req.Endpoint, req.Body); keyed {
			cands = router.Prefer(cands, n.affinity.Get(talk))
		}
	}
	for _, c := range cands {
		n.Log.Debug("route candidate", "model", id.Short(), "host", hostLabel(c.Peer), "score", c.Score,
			"free_slots", c.FreeSlots, "tps", c.TPS, "rtt_ms", c.RTT.Milliseconds(), "failures", c.Failures)
	}
	if len(cands) == 0 {
		return nil, n.noHostError(id, policy, peers, why)
	}

	body, err := engine.SetModelField(req.Body, string(id))
	if err != nil {
		return nil, routeErr(400, "invalid_request", "request body is not a JSON object")
	}
	// A member is sent only what it would keep: the request goes through
	// the allowlist a serving node applies (clampRequest) before it leaves
	// this node, so a "user" name, "metadata" or a picture of the client
	// never reaches a member that would drop or refuse it anyway (finding
	// R2-ROUTE-4). What a member would refuse is refused here, in the
	// member's words. No output limit is set: that is the member's to
	// set. The request for this node's own engine is not changed.
	peerBody, _, peerErr := clampRequest(body, string(id), 0, req.Endpoint)
	var errs []string
	// This node's own engine first, alone: nobody else is asked while it
	// works. (It is a candidate only when it is ready, and then members
	// were not looked for, except when it became ready this moment.)
	var remote []*remoteTry
	for _, c := range cands {
		if c.Peer != "" {
			remote = append(remote, &remoteTry{c: c})
			continue
		}
		res, err := n.runLocal(ctx, id, req.Endpoint, body, req.Unknown)
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// What this node says itself about a request of the local API
		// (runLocal) is the answer: no member is asked instead.
		var re *RouteError
		if errors.As(err, &re) {
			return nil, re
		}
		n.Log.Info("host failed before the first token; trying the next one", "model", id.Short(), "host", hostLabel(c.Peer), "err", err)
		errs = append(errs, hostLabel(c.Peer)+": "+err.Error())
	}
	// How members are asked (ADR 0012, third round; finding R2-ROUTE-1).
	//
	// Order. In the order of cands, each member once. A member that only
	// had no free slot is asked once more after all the others, this
	// time to keep the request until a slot is free (slotWait): the best
	// one first, a second one if the first gives up (slotHosts).
	//
	// A try is silent until the member's first "accepted" frame has come,
	// and at work from then on. ("accepted" is the member's word; how
	// often and for how long it is taken is bounded in p2p.InferStream.)
	//
	// When the next member is asked.
	//   - At once, when a try ends without an answer: it failed, or the
	//     member's engine refused the request (see "refusal").
	//   - When the member asked last has not begun its answer after
	//     secondHostAfter, plus the wait for a slot asked of it, silent
	//     or at work. The tries before it go on. While no refusal is
	//     held, each further member is waited for twice as long as the
	//     one before (10, 20, 40 s), so that a request that is slow
	//     everywhere is not spread over the whole group at once.
	//
	// Who wins. The first try whose answer begins (the head and the first
	// bytes of the answer, see runRemote) with status 200. Every other
	// try is told to stop.
	//
	// Refusal. An answer with another status (400, 413, 422, 429: the
	// member's engine refused the request) is one member's word and ends
	// nobody else's try. The first one is kept and given to the client
	// when no member brings an answer: when nobody is left to ask and no
	// try runs. With nobody left to ask, tries that are still silent
	// secondHostAfter (plus the wait for a slot) after the last member
	// was asked are ended; a try at work is waited for as long as the
	// network layer allows (p2p.headWait, 10 minutes), with or without a
	// refusal beside it: its answer may be a long one that is not
	// streamed.
	//
	// When it ends otherwise. With the client's context; or, with no
	// answer, no refusal and nobody left, with a 503 that lists what
	// each member said.
	//
	// What counts against a member (router failures: 30 points of the
	// order for 5 minutes each).
	//   - Its try failed before the first token (runRemote), unless this
	//     node ended the try itself.
	//   - This node ended its try (another member answered, a refusal's
	//     time ran out, the client went away) while it was still silent,
	//     more than secondHostAfter (plus the wait for a slot) after it
	//     was asked. A try at work that this node ends never counts.
	//   - It refused a request that another member then answered.
	//   - Its answer broke off after it had begun (remoteBody).
	//
	// Outrun. A member, silent or at work, that had not begun its answer
	// when a member asked after it began its own is marked as outrun, but
	// only when that answer has come to its end and is a whole one (the
	// end frame, a body the checks of peeranswer.go pass, token counts in
	// it): first bytes are a member's word, a whole answer is the work
	// done in less time. The mark is no failure. A member has one or
	// none, for 5 minutes, and all it does is that the member is asked
	// after the unmarked ones (the member that answered a conversation's
	// earlier turn still goes first). So a member that says "accepted"
	// for ever is not the first choice for ever, and a member that begins
	// an answer and breaks it off marks nobody and counts as failed.
	second := secondHostAfter
	if w := n.inferWaits; w.second > 0 {
		second = w.second
	}
	// Room for every result, so that no try waits for this loop.
	done := make(chan *remoteTry, len(remote)+slotHosts)
	var running []*remoteTry
	var refusal *remoteTry
	var refused []string // the members that refused
	var last *remoteTry  // the try started last
	waited, unread := 0, 0
	patience := time.NewTimer(time.Hour)
	defer patience.Stop()
	launch := func() bool {
		// A member is never asked while a try with it still runs.
		for len(remote) > 0 && slices.ContainsFunc(running, func(o *remoteTry) bool { return o.c.Peer == remote[0].c.Peer }) {
			remote = remote[1:]
		}
		if len(remote) == 0 {
			return false
		}
		t := remote[0]
		remote = remote[1:]
		if t.wait == 0 && peerErr == nil {
			look.take(t.c.Peer)
		}
		t.started = time.Now()
		tctx, cancel := context.WithCancel(ctx)
		t.cancel = cancel
		running = append(running, t)
		last = t
		unread++
		go func() {
			if peerErr != nil {
				cancel()
				t.err = errors.New(describe(&pb.InferError{Code: pb.ErrorCode_BAD_REQUEST, Message: peerErr.Error()}) + " (not sent)")
			} else {
				t.res, t.err = n.runRemote(tctx, cancel, &t.atWork, t.c.Group, t.c.Peer, id, req.Endpoint, peerBody, t.wait)
			}
			done <- t
		}()
		wait := second + t.wait
		if refusal == nil {
			wait = second<<min(len(running)-1, 6) + t.wait
		}
		patience.Reset(wait)
		return true
	}
	// stop ends the running tries that which names: each is told to
	// stop, and one that was still silent long after it was asked counts
	// against its member. Their results are read later and dropped.
	stop := func(which func(*remoteTry) bool) {
		running = slices.DeleteFunc(running, func(t *remoteTry) bool {
			if !which(t) {
				return false
			}
			if age := time.Since(t.started); !t.atWork.Load() && age >= second+t.wait {
				n.failures.Add(t.c.Peer)
				n.Log.Info("a host said nothing and was left", "model", id.Short(), "host", hostLabel(t.c.Peer), "waited_ms", age.Milliseconds())
			}
			t.cancel()
			return true
		})
	}
	// However the loop is left: every try that still runs is ended, and
	// an answer that begins all the same is closed.
	defer func() {
		stop(func(*remoteTry) bool { return true })
		go func(unread int) {
			for ; unread > 0; unread-- {
				if t := <-done; t.res != nil {
					t.res.Body.Close()
				}
			}
		}(unread)
	}()
	dropRefusal := func() {
		if refusal != nil {
			refusal.res.Body.Close()
		}
	}
	launch()
	for len(running) > 0 {
		select {
		case <-ctx.Done():
			dropRefusal()
			return nil, ctx.Err()
		case <-patience.C:
			if !launch() && refusal != nil {
				stop(func(t *remoteTry) bool { return !t.atWork.Load() })
			}
		case t := <-done:
			unread--
			if !slices.Contains(running, t) {
				// A try that was ended above.
				if t.res != nil {
					t.res.Body.Close()
				}
				continue
			}
			running = slices.DeleteFunc(running, func(o *remoteTry) bool { return o == t })
			switch {
			case t.err == nil && t.res.Status == 200:
				dropRefusal()
				for _, p := range refused {
					n.failures.Add(p)
				}
				var earlier []string
				for _, o := range running {
					if o.started.Before(t.started) {
						earlier = append(earlier, o.c.Peer)
					}
				}
				if rb, ok := t.res.Body.(*remoteBody); ok && len(earlier) > 0 {
					rb.whole = newPeerAnswer(t.res.ContentType)
					rb.outran = func() { n.markOutrun(id, earlier) }
				}
				if keyed {
					n.affinity.Put(talk, t.c.Peer)
				}
				return t.res, nil
			case t.err == nil:
				refused = append(refused, t.c.Peer)
				if refusal == nil {
					refusal = t
				} else {
					t.res.Body.Close()
				}
			case ctx.Err() != nil:
				dropRefusal()
				return nil, ctx.Err()
			default:
				label := hostLabel(t.c.Peer)
				if t.wait > 0 {
					label += " (waited)"
				} else if errors.Is(t.err, errHostBusy) && waited < slotHosts {
					waited++
					remote = append(remote, &remoteTry{c: t.c, wait: slotWait})
				}
				// Nothing was sent to the client yet, so trying the next host is safe.
				n.Log.Info("host failed before the first token; trying the next one", "model", id.Short(), "host", label, "err", t.err)
				errs = append(errs, label+": "+t.err.Error())
			}
			if !launch() && refusal != nil && len(running) > 0 {
				// Nobody is left to ask: the tries that are silent have
				// what is left of the time since the last one was started.
				patience.Reset(time.Until(last.started.Add(second + last.wait)))
			}
		}
	}
	if refusal != nil {
		return refusal.res, nil
	}
	return nil, routeErr(503, "no_host_available", "every host for model %s refused or failed: %s", id.Short(), strings.Join(errs, "; "))
}

func hostLabel(p string) string {
	if p == "" {
		return "local"
	}
	if len(p) > 12 {
		return "peer " + p[len(p)-8:]
	}
	return "peer " + p
}

func (n *Node) noHostError(id manifest.ID, policy string, peers []peerCaps, why map[string]string) *RouteError {
	msg := fmt.Sprintf("no allowed host can serve model %s now.", id.Short())
	if _, err := n.Store.GetModel(string(id)); err == nil {
		msg += " This node has its manifest but the model is not loaded (run: model serve)."
	}
	switch {
	case policy == PolicyLocal:
		msg += " Routing policy is local-only, so group members were not asked."
	case n.Groups.Len() == 0:
		msg += " This node is not in a group."
	case len(peers) == 0:
		msg += " No group member is connected."
	default:
		for p, w := range why {
			msg += fmt.Sprintf(" %s: %s.", p, w)
		}
		msg += fmt.Sprintf(" Asked %d connected group member(s).", len(peers))
	}
	return routeErr(503, "no_host_available", "%s", msg)
}

// localCounts are the fields of a request that an engine may read as
// "this many answers for each prompt". llama-server build 12359 reads "n"
// and "n_cmpl" (and refuses a value above its number of slots); it does
// not read "best_of" and "n_choices", other engines behind engine kind
// "openai" may.
var localCounts = []string{"n", "n_cmpl", "best_of", "n_choices"}

// localWeight is how many tasks a request of a caller without a
// credential gives the engine: the number of its prompts (completions)
// or inputs (embeddings), times the number of answers asked for each.
//
// The body goes to the engine as the caller wrote it (the owner's own
// programs are such callers when no API key is set, and a rebuilt body
// would drop what they send beyond the fields this node knows). So the
// count has to read what the engine reads. Checked with llama-server
// build 12359, -np 2:
//   - "n" and "n_cmpl" give that many answers; it takes 2.5 as 2 and true
//     as 1. Here a count field (localCounts) must be absent, null or a
//     whole number from 1: anything else is an error, so that no value
//     is counted as one that an engine might read as more.
//   - "prompt" as an array gives one task for each element; an array of
//     numbers only is one prompt given as tokens. (Text and numbers
//     mixed is one prompt for the engine; it counts by elements here.)
//     For chat the engine does not read "prompt".
//   - Embeddings: "input", or "content" when there is no "input", with
//     the same rule for arrays. The larger of the two counts.
//
// A later build, or another engine, may read a field that is not counted
// here. Whatever is not a JSON object counts as one: the engine answers
// it with its own error. The body's size is bounded by the caller.
func localWeight(ep engine.Endpoint, body []byte) (int, error) {
	const most = 1 << 20 // more than any bound; keeps the product small
	var m map[string]json.RawMessage
	if json.Unmarshal(body, &m) != nil {
		return 1, nil
	}
	several := func(raw json.RawMessage) int {
		var items []json.RawMessage
		if json.Unmarshal(raw, &items) != nil || len(items) == 0 {
			return 1
		}
		for _, it := range items {
			var num float64
			if json.Unmarshal(it, &num) != nil {
				return min(len(items), most)
			}
		}
		return 1
	}
	each := 1
	for _, k := range localCounts {
		raw, ok := m[k]
		if !ok || string(bytes.TrimSpace(raw)) == "null" {
			continue
		}
		var v float64
		if json.Unmarshal(raw, &v) != nil || v < 1 || v != math.Trunc(v) {
			return 0, fmt.Errorf("%q must be a whole number from 1 for a request without a credential", k)
		}
		each = max(each, int(min(v, most)))
	}
	w := 1
	switch ep {
	case engine.Completions:
		w = several(m["prompt"])
	case engine.Embeddings:
		w = max(several(m["input"]), several(m["content"]))
	}
	return w * each, nil
}

// localBound is how much of the local API may run or wait on a model's
// engine before a request without a credential is refused: the engine's
// slots, and as many waiting as the node keeps for members
// (limits.queue_length, 8 unless set). A request counts as many as the
// tasks it gives the engine (localWeight); a request of a caller with a
// credential counts as one and is never refused.
func (n *Node) localBound(id manifest.ID) int {
	slots := 1
	if eng, ok := n.readyEngine(id); ok {
		slots = max(eng.Capabilities().Slots, 1)
	}
	return slots + n.Cfg.Limits.QueueLength
}

// runLocal runs a request on this node's own engine. The engine queues
// what its slots cannot take. unknown: the caller showed no credential;
// its request is refused when localBound requests are there already. A
// caller with a credential (and the node itself) is never refused here.
func (n *Node) runLocal(ctx context.Context, id manifest.ID, ep engine.Endpoint, body []byte, unknown bool) (*RouteResult, error) {
	eng, ok := n.readyEngine(id)
	if !ok {
		return nil, engine.ErrNotReady
	}
	var release func()
	if unknown {
		bound := n.localBound(id)
		weight, err := localWeight(ep, body)
		switch {
		case err != nil:
			return nil, routeErr(400, "invalid_request", "%v", err)
		case weight > bound:
			return nil, routeErr(400, "local_request_too_wide", "this request asks the engine for %d answers at once (prompts or inputs, times the answers for each), and a caller without a credential may have %d running or waiting (the engine's slots plus limits.queue_length); send fewer in one request, or send the admin token or an API key", weight, bound)
		}
		if release, ok = n.Limits.AcquireLocalWithin(string(id), bound, weight); !ok {
			return nil, routeErr(429, "local_queue_full", "this node's engine has %d answers for the local API running or waiting, the most it keeps for callers without a credential (its slots plus limits.queue_length); try again in a moment, or send the admin token or an API key", bound)
		}
	} else {
		release = n.Limits.AcquireLocal(string(id))
	}
	// The owner's requests take part in the rule of promptcache.go.
	body, cached := n.prompts.forRequest(id, eng, ep, promptOwner, body)
	resp, err := eng.Do(ctx, ep, body)
	if err != nil {
		cached(false)
		release()
		return nil, err
	}
	if resp.Status >= 500 {
		resp.Body.Close()
		cached(false)
		release()
		return nil, fmt.Errorf("engine returned HTTP %d", resp.Status)
	}
	sc := engine.NewUsageScanner(resp.ContentType)
	wb := &watchedBody{rc: resp.Body, scan: sc}
	wb.onClose = func() {
		prompt, completion := sc.Tokens()
		cached(resp.Status == 200 && wb.whole && sc.Reported() && prompt > 0)
		release()
		n.noteSpeed(id, sc.Speed())
		n.count(map[string]int64{StatLocalRequests: 1, StatLocalIn: prompt, StatLocalOut: completion})
	}
	return &RouteResult{ModelID: id, ServedBy: "local", Status: resp.Status, ContentType: resp.ContentType, Body: wb}, nil
}

// watchedBody feeds a usage scanner and runs a hook when closed.
type watchedBody struct {
	rc      io.ReadCloser
	scan    *engine.UsageScanner
	whole   bool // read to its end
	onClose func()
	once    sync.Once
}

func (w *watchedBody) Read(p []byte) (int, error) {
	n, err := w.rc.Read(p)
	if n > 0 {
		w.scan.Write(p[:n])
	}
	if err == io.EOF {
		w.whole = true
	}
	return n, err
}

func (w *watchedBody) Close() error {
	err := w.rc.Close()
	w.once.Do(w.onClose)
	return err
}

// retryable error codes: the host did not start generating.
func describe(e *pb.InferError) string {
	return strings.ToLower(e.Code.String()) + ": " + manifest.CleanText(e.Message, 300)
}

// conversationKey names the conversation a chat request belongs to: a
// hash of the model and of the messages up to the first one of the user.
// Later turns of the same conversation begin with the same messages, so
// they get the same key. The key stays in this node's memory and is never
// logged or sent.
func conversationKey(id manifest.ID, ep engine.Endpoint, body []byte) (key [32]byte, ok bool) {
	if ep != engine.ChatCompletions {
		return key, false
	}
	var req struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if json.Unmarshal(body, &req) != nil || len(req.Messages) == 0 {
		return key, false
	}
	h := sha256.New()
	h.Write([]byte(id))
	for i, m := range req.Messages {
		if i == 4 {
			break
		}
		h.Write([]byte{0})
		h.Write(m)
		var role struct {
			Role string `json:"role"`
		}
		if json.Unmarshal(m, &role) == nil && role.Role == "user" {
			break
		}
	}
	h.Sum(key[:0])
	return key, true
}

// slotWait is how long a request asks a busy member to keep it until a
// slot is free (the member bounds it), and slotHosts how many busy
// members are asked that way, one after the other.
const (
	slotWait  = 20 * time.Second
	slotHosts = 2
)

// errHostBusy: the member answered that it has no free slot.
var errHostBusy = errors.New("no free slot")

type hostBusy struct{ msg string }

func (e *hostBusy) Error() string        { return e.msg }
func (e *hostBusy) Is(target error) bool { return target == errHostBusy }

// markOutrun marks members as outrun (see the rules of asking in Route):
// one mark for a member, however often it is outrun while it has one.
func (n *Node) markOutrun(id manifest.ID, peers []string) {
	for _, p := range peers {
		if n.outrun.Count(p) == 0 {
			n.outrun.Add(p)
		}
		n.Log.Info("a host asked earlier had not begun its answer when another one gave a whole one", "model", id.Short(), "host", hostLabel(p))
	}
}

// secondHostAfter is how long a member that took a request is waited for
// alone. When its answer has not begun by then, the next member is asked
// as well (Route). It is a choice, not a measurement: an answer that is
// not streamed begins only when it is whole, so honest members often
// need longer, and they are not given up, only no longer waited for
// alone. What it costs: such a request runs on more than one member for
// a time, and the requester is charged by each of them.
const secondHostAfter = 10 * time.Second

// remoteTry is one request to one member on behalf of one Route.
type remoteTry struct {
	c       router.Candidate
	wait    time.Duration // asked to be kept for a slot this long
	started time.Time
	atWork  atomic.Bool // the member's first "accepted" frame has come
	cancel  context.CancelFunc
	res     *RouteResult
	err     error
}

// runRemote asks one member. sctx is this try's own context and cancel
// ends it: runRemote calls it when the try fails, and the answer's body
// when it is closed. A try that the caller ended does not count against
// the member. atWork is set when the member's first "accepted" frame has
// come.
func (n *Node) runRemote(sctx context.Context, cancel context.CancelFunc, atWork *atomic.Bool, groupID, peerID string, id manifest.ID, ep engine.Endpoint, body []byte, wait time.Duration) (*RouteResult, error) {
	p, err := peer.Decode(peerID)
	if err != nil {
		cancel()
		return nil, err
	}
	g := n.Groups.Member(groupID, p)
	if g == nil {
		cancel()
		return nil, errors.New("that peer is no longer in the group")
	}
	var pep pb.Endpoint
	switch ep {
	case engine.ChatCompletions:
		pep = pb.Endpoint_CHAT_COMPLETIONS
	case engine.Completions:
		pep = pb.Endpoint_COMPLETIONS
	case engine.Embeddings:
		pep = pb.Endpoint_EMBEDDINGS
	}
	st, err := n.Host.Infer(sctx, p, &pb.InferRequest{ModelId: string(id), Endpoint: pep, Body: body, GroupId: groupID,
		WaitMs: uint32(wait / time.Millisecond)})
	if err != nil {
		if sctx.Err() == nil {
			n.failures.Add(peerID)
		}
		cancel()
		return nil, err
	}
	if w := n.inferWaits; w.accept > 0 {
		st.Waits(w.accept+wait, w.alive)
	}
	st.OnAccepted(func() { atWork.Store(true) })
	fail := func(err error, count bool) (*RouteResult, error) {
		st.Cancel()
		if count && sctx.Err() == nil {
			n.failures.Add(peerID)
		}
		cancel()
		return nil, err
	}
	// Wait for the head and for the first piece of output before committing
	// to this host. Until then, switching to another host is invisible.
	// Before the head the member must say that it took the request and
	// that it is still at work (ADR 0012); Recv gives up when it does not.
	f, err := st.Recv()
	if err != nil {
		return fail(fmt.Errorf("connection lost: %w", err), true)
	}
	if e := f.GetError(); e != nil {
		if e.Code == pb.ErrorCode_BUSY {
			return fail(&hostBusy{describe(e)}, false)
		}
		return fail(errors.New(describe(e)), e.Code == pb.ErrorCode_ENGINE_FAILED || e.Code == pb.ErrorCode_INTERNAL)
	}
	head := f.GetHead()
	if head == nil {
		return fail(errors.New("protocol error: expected a head frame"), true)
	}
	// The status is the serving member's word, and the local API hands it
	// to its client. Only what an engine answers to a request it took or
	// refused is accepted; with anything else (a status net/http cannot
	// send, a 401 that the control page would take for its own) the member
	// has failed before the first token.
	if !remoteStatus[head.Status] {
		return fail(fmt.Errorf("remote engine returned HTTP %d", head.Status), true)
	}
	f, err = st.Recv()
	if err != nil {
		return fail(fmt.Errorf("connection lost before the first token: %w", err), true)
	}
	if e := f.GetError(); e != nil {
		return fail(errors.New(describe(e)), true)
	}
	// The answer begins with its first bytes (Recv gives no data frame
	// without any). A serving node of this project never ends an answer
	// before that: a status with an empty body is not something an engine
	// sends for these endpoints, and services.Infer turns an answer it
	// cannot read into an error frame. So an end, a second head or an
	// unknown frame here is a failure of the member before the first
	// token, and the next member is asked.
	if _, ok := f.Kind.(*pb.InferFrame_Data); !ok {
		return fail(errors.New("protocol error: the answer ended before it began"), true)
	}
	sc := engine.NewUsageScanner(head.ContentType)
	rb := &remoteBody{st: st, first: f, scan: sc, cancel: cancel}
	// An answer that breaks off after it began counts against the member,
	// unless this node's client ended it.
	rb.broke = func() {
		if sctx.Err() == nil {
			n.failures.Add(peerID)
		}
	}
	rb.onClose = func() {
		// The token numbers come from the serving member, so they are bounded
		// by what was actually exchanged: a prompt cannot hold more tokens
		// than the request has bytes (plus room for the chat template), and
		// an answer cannot hold more tokens than bytes were received.
		prompt, completion := sc.Tokens()
		prompt = clampCount(prompt, int64(len(body))+4096)
		completion = clampCount(completion, rb.got)
		_ = n.Store.AddUsed(groupID, peerID, 1, completion)
		n.countGroup(groupID, map[string]int64{StatUsedRequests: 1, StatUsedIn: prompt, StatUsedOut: completion})
	}
	return &RouteResult{ModelID: id, ServedBy: peerID, Group: groupID, GroupName: manifest.CleanText(g.Name(), 64), Status: int(head.Status), ContentType: head.ContentType, Body: rb}, nil
}

// remoteStatus holds the HTTP statuses accepted from a serving member.
var remoteStatus = map[uint32]bool{200: true, 400: true, 413: true, 422: true, 429: true}

// remoteBody turns inference frames back into a byte stream.
// clampCount keeps a reported number between zero and a bound.
func clampCount(n, max int64) int64 {
	if n < 0 {
		return 0
	}
	if n > max {
		return max
	}
	return n
}

type remoteBody struct {
	got     int64 // bytes of answer data received
	st      *p2p.InferStream
	first   *pb.InferFrame
	buf     []byte
	done    bool
	err     error
	scan    *engine.UsageScanner
	cancel  context.CancelFunc
	onClose func()
	once    sync.Once
	broke   func() // called once when the answer breaks off
	// Set by Route when members asked earlier are still without an
	// answer: whole takes the answer as it is read, and outran is
	// called at the end if it was a whole one.
	whole  *peerAnswer
	outran func()
}

// fail notes that the answer broke off.
func (b *remoteBody) fail(err error) error {
	b.err = err
	b.outran = nil
	if b.broke != nil {
		b.broke()
	}
	return err
}

// ErrMidStream marks a failure after output had started. It is never retried
// on another host, because the text would silently change.
var ErrMidStream = errors.New("the remote host failed after it had started answering")

func (b *remoteBody) Read(p []byte) (int, error) {
	for len(b.buf) == 0 {
		if b.err != nil {
			return 0, b.err
		}
		if b.done {
			return 0, io.EOF
		}
		f := b.first
		b.first = nil
		if f == nil {
			var err error
			if f, err = b.st.Recv(); err != nil {
				return 0, b.fail(fmt.Errorf("%w: %v", ErrMidStream, err))
			}
		}
		switch k := f.Kind.(type) {
		case *pb.InferFrame_Data:
			b.buf = k.Data
			b.got += int64(len(k.Data))
			if b.outran != nil {
				if _, err := b.whole.Write(k.Data); err != nil {
					b.outran = nil // not an answer the checks pass
				}
			}
		case *pb.InferFrame_Done:
			b.done = true
		case *pb.InferFrame_Error:
			return 0, b.fail(fmt.Errorf("%w: %s", ErrMidStream, describe(k.Error)))
		default:
			return 0, b.fail(fmt.Errorf("%w: unexpected frame", ErrMidStream))
		}
	}
	n := copy(p, b.buf)
	b.scan.Write(b.buf[:n])
	b.buf = b.buf[n:]
	return n, nil
}

func (b *remoteBody) Close() error {
	b.once.Do(func() {
		if b.done {
			b.st.Close()
		} else {
			b.st.Cancel() // tells the serving node to stop generating
		}
		b.cancel()
		if b.done && len(b.buf) == 0 && b.outran != nil && b.scan.Reported() {
			if _, err := b.whole.End(); err == nil {
				b.outran()
			}
		}
		b.onClose()
	})
	return nil
}

// ---------- what we offer to peers ----------

type services Node

func (s *services) node() *Node { return (*Node)(s) }

// Caps tells a member what this node offers to the group it asks in:
// only the models shared with that group, and that group's free slots.
func (s *services) Caps(groupID string, remote peer.ID, known, again bool, want []string) *pb.CapsResponse {
	n := s.node()
	gl := n.groupLimits(groupID)
	resp := &pb.CapsResponse{Paused: n.Limits.Paused() || gl.Paused, NodeVersion: "0.1", Engine: n.Cfg.Engine.Kind,
		QueueLen: uint32(n.Limits.WaitingIn(groupID))}
	views, _ := n.LocalModels()
	sh := n.sharing(groupID)
	feat := map[string]bool{}
	apart := n.upstreamApart() // false: no model is offered for use, only its files
	for _, v := range views {
		use, download := sh.use(v.ID) && apart, sh.download(v.ID) && v.Seeding
		if !v.Complete {
			// Still being downloaded: the pieces that are here are offered.
			if _, _, code := s.seedable(groupID, v.ID); code == 0 {
				resp.Models = append(resp.Models, &pb.ModelInfo{ModelId: v.ID, Names: v.Names, Partial: true, TotalSize: uint64(v.SizeBytes)})
			}
			continue
		}
		if !use && !download {
			continue
		}
		serving := v.Serving && use
		resp.Models = append(resp.Models, &pb.ModelInfo{ModelId: v.ID, Names: v.Names, Serving: serving,
			Seeding: download, Context: uint32(v.Context), Architecture: v.Architecture,
			Quantization: v.Quantization, TotalSize: uint64(v.SizeBytes)})
		if serving {
			if v.TokensPerSec > resp.TokensPerSecond {
				resp.TokensPerSecond = v.TokensPerSec
			}
			if eng, ok := n.readyEngine(manifest.ID(v.ID)); ok {
				c := eng.Capabilities()
				resp.FreeSlots += uint32(n.Limits.FreeGroup(gl, v.ID, c.Slots))
				resp.Engine, resp.EngineVersion = c.Name, c.Version
				for _, f := range c.Features {
					feat[f] = true
				}
			}
		}
	}
	for f := range feat {
		resp.Features = append(resp.Features, f)
	}
	sort.Strings(resp.Features)
	if known || len(want) > 0 {
		resp.Known = n.knownFor(groupID, remote, want, again)
	}
	return resp
}

func inferErr(code pb.ErrorCode, format string, a ...any) *pb.InferFrame {
	return &pb.InferFrame{Kind: &pb.InferFrame_Error{Error: &pb.InferError{Code: code, Message: fmt.Sprintf(format, a...)}}}
}

// Infer serves a group member's request on the local engine. The request
// never moves on to another peer from here.
func (s *services) Infer(ctx context.Context, remote peer.ID, req *pb.InferRequest, send func(*pb.InferFrame) error) {
	n := s.node()
	var ep engine.Endpoint
	switch req.Endpoint {
	case pb.Endpoint_CHAT_COMPLETIONS:
		ep = engine.ChatCompletions
	case pb.Endpoint_COMPLETIONS:
		ep = engine.Completions
	case pb.Endpoint_EMBEDDINGS:
		ep = engine.Embeddings
	default:
		_ = send(inferErr(pb.ErrorCode_BAD_REQUEST, "unknown endpoint"))
		return
	}
	if len(req.Body) > n.Cfg.Limits.MaxRequestBytes {
		_ = send(inferErr(pb.ErrorCode_BAD_REQUEST, "request larger than %d bytes", n.Cfg.Limits.MaxRequestBytes))
		return
	}
	// The network layer has checked that remote is in this group now.
	groupID := req.GroupId
	id := manifest.ID(req.ModelId)
	eng, ok := n.readyEngine(id)
	// A model that is not shared with this group gets the same answer as a
	// model that is not here, so a member cannot find out what other
	// groups are offered.
	if !manifest.ValidID(req.ModelId) || !ok || !n.sharing(groupID).use(req.ModelId) {
		_ = send(inferErr(pb.ErrorCode_MODEL_NOT_SERVED, "model is not loaded on this node"))
		return
	}
	// The member's group may use the model, but the engine is another
	// server that may keep prompts (promptcache.go, upstreamApart). The
	// member is told why; it knows the engine's kind from Caps already.
	if !n.upstreamApart() {
		_ = send(inferErr(pb.ErrorCode_MODEL_NOT_SERVED, notApartMessage))
		return
	}
	body, outLimit, err := clampRequest(req.Body, string(id), n.Cfg.Limits.MaxOutputTokens, ep)
	if err != nil {
		_ = send(inferErr(pb.ErrorCode_BAD_REQUEST, "%v", err))
		return
	}
	// A requester that said it would wait for a slot gets one when it
	// becomes free, within this node's bounds (limits.AcquireGroupWait).
	release, err := n.Limits.AcquireGroupWait(ctx, func() limits.Group { return n.groupLimits(groupID) }, remote.String(), string(id), eng.Capabilities().Slots,
		time.Duration(req.WaitMs)*time.Millisecond)
	if err == nil {
		// The request may have waited. What was checked before the wait
		// is checked again: the model is still loaded and still shared
		// with this group. (A requester that left the group in the
		// meantime was cancelled: ctx.)
		if now, ok := n.readyEngine(id); !ok || now != eng || !n.sharing(groupID).use(req.ModelId) {
			release()
			_ = send(inferErr(pb.ErrorCode_MODEL_NOT_SERVED, "model is not loaded on this node"))
			return
		}
	}
	if err != nil {
		code := pb.ErrorCode_BUSY
		var d *limitsDenied
		if errors.As(err, &d) {
			code = reasonCode(d.Reason)
		}
		_ = send(inferErr(code, "%v", err))
		return
	}
	defer release()
	// The request has its slot. The requester is told so, and again every
	// acceptedEvery until the engine's answer begins: it waits only a
	// short time for a member that says nothing (ADR 0012).
	accepted := &pb.InferFrame{Kind: &pb.InferFrame_Accepted{Accepted: &pb.InferAccepted{}}}
	if send(accepted) != nil {
		return
	}
	every := acceptedEvery
	if w := n.inferWaits; w.every > 0 {
		every = w.every
	}
	engineAnswered, signsEnded := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(signsEnded)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-engineAnswered:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				if send(accepted) != nil {
					return
				}
			}
		}
	}()
	// send is used by one goroutine at a time: nothing else is sent until
	// the signs of life have ended.
	var endSigns sync.Once
	stopSigns := func() { endSigns.Do(func() { close(engineAnswered); <-signsEnded }) }
	defer stopSigns()
	start := time.Now()
	// Accounting is registered before the engine is called, so every
	// admitted request is charged: also one that is cancelled during prompt
	// processing, or whose first frame cannot be sent. It is done when the
	// engine's answer has ended, which may be before the member has all of
	// it (see below): the time counted is the engine's.
	sc := engine.NewUsageScanner("")
	var settleOnce sync.Once
	settle := func() {
		settleOnce.Do(func() {
			prompt, completion := sc.Tokens()
			if prompt == 0 {
				// No usage from the engine. Charge an estimate from the request
				// size rather than nothing, so cancelling early is not a way
				// around the quota.
				prompt = int64(len(body)/4) + 1
			}
			if !sc.Reported() && ep != engine.Embeddings {
				// The engine did not say how much it generated: typically a
				// non-streaming request cancelled before the answer came back,
				// after the GPU had already worked on it. Charge for the time
				// the slot was held, at the model's measured speed (or a modest
				// default), up to the output limit.
				// The measured speed comes from earlier requests, including
				// other peers', so it is clamped on both sides here as well.
				tps := n.speed(id)
				if tps < defaultChargeTPS {
					tps = defaultChargeTPS
				}
				if tps > engine.MaxPlausibleTPS {
					tps = engine.MaxPlausibleTPS
				}
				est := int64(time.Since(start).Seconds() * tps)
				if outLimit > 0 && est > int64(outLimit) {
					est = int64(outLimit)
				}
				if est > completion {
					completion = est
				}
			}
			if outLimit > 0 && completion > int64(outLimit) && !sc.Reported() {
				completion = int64(outLimit) // an estimate never exceeds what could have been generated
			}
			_ = n.Store.AddServed(groupID, remote.String(), 1, prompt+completion)
			n.countGroup(groupID, map[string]int64{StatServedRequests: 1, StatServedIn: prompt, StatServedOut: completion})
			n.noteSpeed(id, sc.Speed())
			// Lengths and timing only; never content.
			n.Log.Info("served a group member", "peer", remote.String(), "group", group.ShortID(groupID), "model", id.Short(),
				"prompt_tokens", prompt, "completion_tokens", completion, "ms", time.Since(start).Milliseconds(),
				"cancelled", ctx.Err() != nil)
		})
	}
	defer settle()
	// Whether the engine may use what it kept of the prompt before: only
	// when that was a prompt of this member in this group (promptcache.go).
	body, cached := n.prompts.forRequest(id, eng, ep, promptMember(groupID, remote.String()), body)
	defer cached(false)
	// Whose requests the engine works on: if it is stopped for the memory
	// it takes, all of them are held to it (Node.blamed).
	landed := n.flightBegin(id, remote.String(), groupID)
	defer landed(false) // ended early: still held to what the engine does next
	resp, err := eng.Do(ctx, ep, body)
	stopSigns()
	if err != nil {
		_ = send(inferErr(pb.ErrorCode_ENGINE_FAILED, "engine is not available"))
		return
	}
	var closeOnce sync.Once
	closeBody := func() { closeOnce.Do(func() { resp.Body.Close() }) }
	defer closeBody()
	sc.SetContentType(resp.ContentType)

	// From here the engine's answer is read by this goroutine and sent by
	// another, so that a member that takes its answer slowly does not keep
	// the engine, and with it the slot, waiting (finding R2-ROUTE-2). What
	// waits to be sent is bounded (unsentAnswer).
	q := newUnsentAnswer()
	stopQ := context.AfterFunc(ctx, q.fail) // the requester went away, or left the group
	defer stopQ()
	sending := make(chan struct{})
	go func() {
		defer close(sending)
		for {
			f := q.next()
			if f == nil {
				return
			}
			if send(f) != nil { // send has cancelled the request
				q.fail()
				return
			}
		}
	}()
	defer func() { <-sending }()
	defer q.end() // runs first: whatever is put is sent, then the sending ends
	if !q.put(&pb.InferFrame{Kind: &pb.InferFrame_Head{Head: &pb.InferHead{Status: uint32(resp.Status), ContentType: resp.ContentType}}}) {
		return
	}
	// The member is sent the answer without the engine's own figures
	// (peeranswer.go); the accounting above reads it as the engine gave it.
	ans := newPeerAnswer(resp.ContentType)
	putData := func(b []byte) bool {
		for len(b) > 0 {
			k := min(len(b), 32<<10)
			if !q.put(&pb.InferFrame{Kind: &pb.InferFrame_Data{Data: append([]byte(nil), b[:k]...)}}) {
				return false
			}
			b = b[k:]
		}
		return true
	}
	// readAnswer reads the engine's answer to its end and puts every
	// frame for the member, the last one included.
	whole := false
	readAnswer := func() {
		buf := make([]byte, 32<<10)
		for {
			k, rerr := resp.Body.Read(buf)
			if k > 0 {
				sc.Write(buf[:k])
				out, err := ans.Write(buf[:k])
				if err != nil {
					q.put(inferErr(pb.ErrorCode_ENGINE_FAILED, "%v", err))
					return
				}
				if !putData(out) {
					return
				}
			}
			if rerr == io.EOF {
				// Before the last frame, so the member's next request finds it.
				prompt, _ := sc.Tokens()
				cached(resp.Status == 200 && sc.Reported() && prompt > 0)
				out, err := ans.End()
				if err != nil {
					q.put(inferErr(pb.ErrorCode_ENGINE_FAILED, "%v", err))
					return
				}
				whole = true // the engine has no more work for this request
				if putData(out) {
					q.put(&pb.InferFrame{Kind: &pb.InferFrame_Done{Done: &pb.InferDone{}}})
				}
				return
			}
			if rerr != nil {
				if ctx.Err() == nil {
					q.put(inferErr(pb.ErrorCode_ENGINE_FAILED, "engine stopped during generation"))
				}
				return
			}
		}
	}
	readAnswer()
	// The engine has nothing more to do for this request. It is charged
	// now, and its slot is given back now: what is left is sending, and
	// that takes as long as the member likes to read (bounded by the
	// network layer: p2p.inferSendFloor). Two things keep that from being
	// a way to fill this node's memory with answers that wait:
	//   - the member keeps its own place among its requests at once
	//     (limits.per_peer_concurrent) until it has its answer, so one
	//     member has no more answers waiting than requests it may run;
	//   - all answers that wait after their slot was given back are at
	//     most maxUnsentAnswers together. An answer that does not fit
	//     keeps its slot until it is sent, as every answer did before.
	closeBody()
	landed(whole)
	cached(false) // unless it was told above
	settle()
	q.end()
	left := q.left()
	if n.unsent.Add(left) <= maxUnsentAnswers {
		sent := n.Limits.HoldPeer(groupID, remote.String())
		release()
		<-sending
		sent()
	}
	n.unsent.Add(-left)
}

// maxUnsentAnswers bounds the bytes of all answers together that wait to
// be sent to members after their request gave its slot back.
const maxUnsentAnswers = 2 * maxPeerAnswerHold

// unsentAnswer holds the frames of one answer between the goroutine that
// reads the engine and the one that sends to the member. It takes frames
// while it holds less than maxPeerAnswerHold bytes of answer; then the
// reader waits, as it did when it sent every frame itself. (The whole of
// an answer that is not streamed is put at once and is at most that
// size: peerAnswer.)
type unsentAnswer struct {
	mu     sync.Mutex
	wake   *sync.Cond
	frames []*pb.InferFrame
	bytes  int64
	ended  bool // nothing more is put
	failed bool // nothing more can be sent
}

func newUnsentAnswer() *unsentAnswer {
	q := &unsentAnswer{}
	q.wake = sync.NewCond(&q.mu)
	return q
}

// put adds a frame. It reports false when sending has failed.
func (q *unsentAnswer) put(f *pb.InferFrame) bool {
	size := int64(len(f.GetData()))
	q.mu.Lock()
	defer q.mu.Unlock()
	for !q.failed && q.bytes > 0 && q.bytes+size > maxPeerAnswerHold {
		q.wake.Wait()
	}
	if q.failed || q.ended {
		return false
	}
	q.frames = append(q.frames, f)
	q.bytes += size
	q.wake.Broadcast()
	return true
}

// next takes the next frame to send; nil when there is none any more.
func (q *unsentAnswer) next() *pb.InferFrame {
	q.mu.Lock()
	defer q.mu.Unlock()
	for !q.failed && !q.ended && len(q.frames) == 0 {
		q.wake.Wait()
	}
	if q.failed || len(q.frames) == 0 {
		return nil
	}
	f := q.frames[0]
	q.frames[0] = nil
	q.frames = q.frames[1:]
	q.bytes -= int64(len(f.GetData()))
	q.wake.Broadcast()
	return f
}

func (q *unsentAnswer) end() {
	q.mu.Lock()
	q.ended = true
	q.wake.Broadcast()
	q.mu.Unlock()
}

func (q *unsentAnswer) fail() {
	q.mu.Lock()
	q.failed, q.frames, q.bytes = true, nil, 0
	q.wake.Broadcast()
	q.mu.Unlock()
}

// left reports the bytes that wait now.
func (q *unsentAnswer) left() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// acceptedEvery is how often a serving node repeats "accepted" while its
// engine has not begun to answer. The requester gives up after 45 seconds
// without it (p2p.aliveWait), and takes the frame no more often than
// this (p2p.AcceptedEvery).
const acceptedEvery = p2p.AcceptedEvery

// inferWaits replaces the timing of "accepted" frames; only tests set it.
type inferWaits struct {
	accept, alive time.Duration // as a requester: for the first frame (plus wait_ms), between frames
	second        time.Duration // as a requester: in place of secondHostAfter
	every         time.Duration // as a serving node: how often the frame is repeated
}

// defaultChargeTPS is the generation speed assumed for accounting when a
// model's real speed has not been measured yet.
const defaultChargeTPS = 10

// peerFields is the complete list of request fields a peer may send. Any
// other field is dropped before the body reaches the engine. Engines accept
// native fields beyond the OpenAI ones (llama-server: n_predict, id_slot,
// lora, ignore_eos, ...), and those could override the owner's limits, so
// the body is rebuilt from this allowlist instead of filtered by a denylist.
var peerFields = map[string]bool{
	"model": true, "messages": true, "prompt": true, "input": true,
	"stream": true, "stream_options": true,
	"max_tokens": true, "max_completion_tokens": true,
	"temperature": true, "top_p": true, "seed": true, "stop": true,
	"presence_penalty": true, "frequency_penalty": true,
	"logprobs": true, "top_logprobs": true,
	"response_format": true, "tools": true, "tool_choice": true,
	"encoding_format": true,
}

const (
	maxPeerEmbeddingInputs = 16
	maxPeerTopLogprobs     = 20
	maxPeerLogprobs        = 5 // completions: the OpenAI API's own maximum
	// "response_format", "tools" and "tool_choice" of a peer are passed
	// to the engine as they are, and the engine builds a grammar from
	// the schemas in them. Each is bounded in bytes and in nesting, and
	// "tools" in number. That does not bound what the engine makes of a
	// schema (a small schema can ask for a large grammar): the engine's
	// memory limit does (engineOverLimit). The fields "grammar" and
	// "json_schema" are not in peerFields and never reach the engine.
	maxPeerSchemaBytes = 32 << 10
	maxPeerSchemaDepth = 12
	maxPeerTools       = 32
)

// jsonDepth is how deep the arrays and objects of a JSON value are nested.
func jsonDepth(raw json.RawMessage) int {
	depth, deepest, inString := 0, 0, false
	for i := 0; i < len(raw); i++ {
		switch c := raw[i]; {
		case inString && c == '\\':
			i++
		case c == '"':
			inString = !inString
		case inString:
		case c == '{' || c == '[':
			depth++
			deepest = max(deepest, depth)
		case c == '}' || c == ']':
			depth--
		}
	}
	return deepest
}

// boundSchemas refuses a peer's request whose "response_format", "tools"
// or "tool_choice" is larger or deeper than a peer may send.
func boundSchemas(m map[string]json.RawMessage) error {
	for _, k := range []string{"response_format", "tools", "tool_choice"} {
		raw, ok := m[k]
		if !ok {
			continue
		}
		if len(raw) > maxPeerSchemaBytes {
			return fmt.Errorf("%s is larger than %d bytes, the most for requests served to peers", k, maxPeerSchemaBytes)
		}
		if jsonDepth(raw) > maxPeerSchemaDepth {
			return fmt.Errorf("%s is nested deeper than %d levels, the most for requests served to peers", k, maxPeerSchemaDepth)
		}
	}
	if raw, ok := m["tools"]; ok {
		var tools []json.RawMessage
		if json.Unmarshal(raw, &tools) != nil || len(tools) > maxPeerTools {
			return fmt.Errorf("tools must be a list of at most %d tools for requests served to peers", maxPeerTools)
		}
	}
	return nil
}

// clampRequest rebuilds a peer's request so that it cannot exceed the
// owner's limits: unknown fields are dropped, the output length is capped,
// and anything that multiplies the work of one request is refused.
//
// It returns the new body and the output-token limit that now applies
// (0 = none, for embeddings).
func clampRequest(body []byte, model string, maxOut int, ep engine.Endpoint) ([]byte, int, error) {
	var in map[string]json.RawMessage
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, 0, errors.New("request body is not a JSON object")
	}
	if raw, ok := in["n"]; ok {
		var v int
		if json.Unmarshal(raw, &v) != nil || v != 1 {
			return nil, 0, errors.New("n must be 1 for requests served to peers")
		}
	}
	m := map[string]json.RawMessage{}
	for k, v := range in {
		if peerFields[k] {
			m[k] = v
		}
	}
	m["model"], _ = json.Marshal(model)
	if err := boundSchemas(m); err != nil {
		return nil, 0, err
	}

	switch ep {
	case engine.Completions:
		// One prompt per request: an array of prompts is a batch.
		var prompt string
		if json.Unmarshal(m["prompt"], &prompt) != nil {
			return nil, 0, errors.New("prompt must be a single string for requests served to peers")
		}
		// An engine answers an empty prompt without reading anything
		// (llama-server: 200 with no tokens).
		if prompt == "" {
			return nil, 0, errors.New("prompt must not be empty")
		}
		delete(m, "messages")
		delete(m, "input")
	case engine.ChatCompletions:
		msgs, err := cleanMessages(m["messages"])
		if err != nil {
			return nil, 0, err
		}
		m["messages"] = msgs
		delete(m, "prompt")
		delete(m, "input")
	case engine.Embeddings:
		var one string
		var many []string
		switch {
		case json.Unmarshal(m["input"], &one) == nil:
		case json.Unmarshal(m["input"], &many) == nil && len(many) >= 1 && len(many) <= maxPeerEmbeddingInputs:
		default:
			return nil, 0, fmt.Errorf("input must be a string or an array of 1 to %d strings for requests served to peers", maxPeerEmbeddingInputs)
		}
		out, err := marshalPlain(map[string]json.RawMessage{"model": m["model"], "input": m["input"], "encoding_format": orRaw(m["encoding_format"], `"float"`)})
		return out, 0, err
	}
	if raw, ok := m["top_logprobs"]; ok {
		var v int
		if json.Unmarshal(raw, &v) != nil || v < 0 || v > maxPeerTopLogprobs {
			return nil, 0, fmt.Errorf("top_logprobs must be 0..%d", maxPeerTopLogprobs)
		}
	}
	// "logprobs" asks for the candidates of every token. An engine may read
	// a number there as "this many candidates" (llama-server does, on both
	// endpoints), and the whole vocabulary for every token is gigabytes. For
	// chat it must be a real JSON boolean; for completions, where the number
	// is part of the OpenAI API, also a whole number up to
	// maxPeerLogprobs. The engine is sent exactly the value we interpreted.
	if raw, ok := m["logprobs"]; ok {
		delete(m, "logprobs")
		bad := errors.New("logprobs must be true or false")
		if ep == engine.Completions {
			bad = fmt.Errorf("logprobs must be true, false or a whole number 0..%d", maxPeerLogprobs)
		}
		var v any
		if json.Unmarshal(raw, &v) != nil {
			return nil, 0, bad
		}
		switch x := v.(type) {
		case nil:
		case bool:
			m["logprobs"], _ = json.Marshal(x)
		case float64:
			if ep != engine.Completions || x < 0 || x > maxPeerLogprobs || x != math.Trunc(x) {
				return nil, 0, bad
			}
			m["logprobs"], _ = json.Marshal(int(x))
		default:
			return nil, 0, bad
		}
	}
	// A streamed answer must end with real token counts, so accounting does
	// not depend on an estimate. The peer cannot switch this off.
	//
	// "stream" must be a real JSON boolean. A value such as "true" or 1 is
	// refused, because an engine might read it as true where we read false,
	// and the stream would then run without usage reporting. The engine is
	// sent exactly the value we interpreted.
	streaming := false
	if raw, ok := m["stream"]; ok && string(raw) != "null" {
		var v any
		if json.Unmarshal(raw, &v) != nil {
			return nil, 0, errors.New("stream must be true or false")
		}
		b, isBool := v.(bool)
		if !isBool {
			return nil, 0, errors.New("stream must be true or false")
		}
		streaming = b
	}
	delete(m, "stream")
	delete(m, "stream_options")
	if streaming {
		m["stream"] = json.RawMessage(`true`)
		m["stream_options"] = json.RawMessage(`{"include_usage":true}`)
	}
	limit := 0
	if maxOut > 0 {
		// The smaller of what the peer asked for and the owner's limit, set
		// under both names so the engine cannot pick an unclamped one.
		limit = maxOut
		for _, key := range []string{"max_tokens", "max_completion_tokens"} {
			var v int
			if raw, ok := m[key]; ok && json.Unmarshal(raw, &v) == nil && v > 0 && v < limit {
				limit = v
			}
		}
		m["max_tokens"], _ = json.Marshal(limit)
		m["max_completion_tokens"], _ = json.Marshal(limit)
	}
	out, err := marshalPlain(m)
	return out, limit, err
}

// messageFields are the keys a peer's chat message may have.
var messageFields = map[string]bool{"role": true, "content": true, "name": true, "tool_calls": true, "tool_call_id": true}

// cleanMessages rebuilds a peer's messages and allows text content only.
//
// Engines fetch what a message points to: an image_url, audio or file part
// makes the serving node download a URL chosen by the peer, from inside the
// owner's network. So peers may send a string, or parts of type "text", and
// nothing else. (Local requests by the owner are not restricted.)
func cleanMessages(raw json.RawMessage) (json.RawMessage, error) {
	var msgs []map[string]json.RawMessage
	if json.Unmarshal(raw, &msgs) != nil {
		return nil, errors.New("messages must be an array of objects")
	}
	out := make([]map[string]json.RawMessage, 0, len(msgs))
	for i, msg := range msgs {
		clean := map[string]json.RawMessage{}
		for k, v := range msg {
			if messageFields[k] {
				clean[k] = v
			}
		}
		if c, ok := clean["content"]; ok && string(c) != "null" {
			var text string
			var parts []map[string]json.RawMessage
			switch {
			case json.Unmarshal(c, &text) == nil:
			case json.Unmarshal(c, &parts) == nil:
				kept := make([]map[string]json.RawMessage, 0, len(parts))
				for _, part := range parts {
					var typ, ptext string
					if json.Unmarshal(part["type"], &typ) != nil || typ != "text" || json.Unmarshal(part["text"], &ptext) != nil {
						return nil, fmt.Errorf("message %d: only text content is accepted for requests served to peers (no images, audio, files or URLs)", i)
					}
					kept = append(kept, map[string]json.RawMessage{"type": part["type"], "text": part["text"]})
				}
				clean["content"], _ = marshalPlain(kept)
			default:
				return nil, fmt.Errorf("message %d: content must be a string or an array of text parts", i)
			}
		}
		out = append(out, clean)
	}
	return marshalPlain(out)
}

// marshalPlain is json.Marshal without the escaping of <, > and & that
// is meant for HTML. A request is rebuilt on the node that asks and again
// on the node that serves; with that escaping a prompt that holds markup
// or code grew by up to six times on the way and could pass the serving
// node's limit of request bytes.
func marshalPlain(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

func orRaw(v json.RawMessage, def string) json.RawMessage {
	if len(v) == 0 {
		return json.RawMessage(def)
	}
	return v
}

// seedable reports whether a model's files may be given to a group: the
// node and the group are not paused, the model's download switch is on,
// and it is shared for download with that group. A model that is not
// shared with the group looks like a model that is not here.
//
// A model that is still being downloaded counts too: the pieces that have
// arrived are given to the groups it is being downloaded from (they hold
// it already) and to the groups it is shared with.
func (s *services) seedable(groupID, modelID string) (*manifest.Manifest, manifest.ID, pb.ErrorCode) {
	n := s.node()
	// The pause switches stop all sharing, weights included. They are
	// checked on every request, so they also take effect on streams that
	// are already open.
	if n.Limits.Paused() || n.groupSettings(groupID).Paused {
		return nil, "", pb.ErrorCode_PAUSED
	}
	id := manifest.ID(modelID)
	m, rec, err := n.loadManifest(id)
	if err != nil || !rec.Seed {
		return nil, "", pb.ErrorCode_NOT_FOUND
	}
	sh := n.sharing(groupID)
	shared := sh.download(modelID)
	if !rec.Complete {
		// What the user chose for this model and group stands; without
		// a choice, a group that sent us verified pieces gets ours.
		if _, chosen := sh.models[modelID]; !chosen && !sh.unknown {
			n.mu.Lock()
			shared = shared || n.pulls[id][groupID]
			n.mu.Unlock()
		}
		shared = shared && n.Weights.Active(id)
	}
	if !shared {
		return nil, "", pb.ErrorCode_NOT_FOUND
	}
	return m, id, pb.ErrorCode_ERROR_UNSPECIFIED
}

func (s *services) Manifest(groupID, modelID string) *pb.ManifestResponse {
	n := s.node()
	_, id, code := s.seedable(groupID, modelID)
	if code != 0 {
		return &pb.ManifestResponse{Error: code}
	}
	// The record may have gone since seedable read it (RemoveModel, a
	// refused download).
	rec, err := n.Store.GetModel(string(id))
	if err != nil {
		return &pb.ManifestResponse{Error: pb.ErrorCode_NOT_FOUND}
	}
	resp := &pb.ManifestResponse{Manifest: rec.Manifest}
	sigs, _ := n.Store.Signatures(string(id))
	all := make([]*pb.Signature, 0, len(sigs))
	for _, sg := range sigs {
		all = append(all, &pb.Signature{Signer: sg.Signer, Signature: sg.Sig})
	}
	// At most maxModelSigs, those of members of the asking group first.
	resp.Signatures = sigsToUse(all, n.Groups.Get(groupID))
	if len(resp.Signatures) > maxModelSigs {
		resp.Signatures = resp.Signatures[:maxModelSigs]
	}
	return resp
}

func (s *services) PieceTable(groupID, modelID string, file int) ([]byte, pb.ErrorCode) {
	m, id, code := s.seedable(groupID, modelID)
	if code != 0 {
		return nil, code
	}
	t, err := s.node().Weights.PieceTable(m, id, file)
	if err != nil {
		return nil, pb.ErrorCode_NOT_FOUND
	}
	return t, 0
}

func (s *services) Have(groupID, modelID string, file int) ([]byte, bool, pb.ErrorCode) {
	m, id, code := s.seedable(groupID, modelID)
	if code != 0 {
		return nil, false, code
	}
	bm, complete, err := s.node().Weights.Have(m, id, file)
	if err != nil {
		return nil, false, pb.ErrorCode_NOT_FOUND
	}
	return bm, complete, 0
}

func (s *services) Piece(groupID, modelID string, file, piece, offset int) ([]byte, pb.ErrorCode) {
	m, id, code := s.seedable(groupID, modelID)
	if code != 0 {
		return nil, code
	}
	data, err := s.node().Weights.ReadPieceFrom(m, id, file, piece, offset)
	if err != nil {
		return nil, pb.ErrorCode_NOT_FOUND
	}
	return data, 0
}
