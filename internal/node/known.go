package node

import (
	"context"
	"hash/fnv"
	mrand "math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// In a small group a node is connected to every member and asks each what
// it offers. In a large group it is connected to its links only (see
// group.Links), so what members offer is passed on: every answer to "what
// do you offer" also says what the answering node has heard about other
// members, and nodes ask their links from time to time. After a few rounds
// every node has heard of every member that offers something.
//
// What is heard is hearsay. It is used only to decide whom to ask: before a
// request or a download goes to a member, that member is asked itself.
const (
	// knownTTL is how long something heard about a member is believed
	// without being heard again.
	knownTTL = 15 * time.Minute
	// knownEvery is how often a node asks its links.
	knownEvery = time.Minute
	knownSend  = 128 // members named in one answer
	// knownEntries bounds one answer by what the node that asked counts
	// before it decodes the answer: the entries of repeated fields, here
	// one for each member named, each model and each name (capsEntries in
	// internal/p2p, 8,192 for the whole answer, with the answering
	// member's own models). It is what knownSend members with knownModels
	// models of knownNames names come to, 6,272. Members with more
	// claims, or with claims of different ages, take the room of several:
	// an answer then names fewer members, and the others are told next
	// time. The rest of the count, 1,920, is for what the member offers
	// itself.
	knownEntries = knownSend * (1 + knownModels*(1+knownNames))
	knownWanted  = 16  // ... to a node that looks for one model
	knownTake    = 256 // members taken from one answer
	knownHops    = 16
	// knownModels and the sizes below bound what one member can be said
	// to offer.
	knownModels = 16
	// knownClaims bounds what links together can say about one member: a
	// link may say knownModels things about it, all links knownClaims.
	knownClaims = 2 * knownModels
	knownNames  = 2
	knownName   = 80
	// knownEpoch: a link that keeps what it was told (CapsRequest.again)
	// is told about a member again when what the member offers changed,
	// or when the member was heard of in a later span of this length than
	// the one the link was told of. The spans begin at the same moments on
	// every node (each member has its own, so that not all fall due at
	// once): what a link is told then, it passes on in its next answer,
	// and the age of an entry does not add up from node to node.
	knownEpoch = 3 * time.Minute
	// knownAsk is how many members a node dials for one request because
	// it has heard that they offer the model.
	knownAsk = 6
)

// knownPeer is what is known about one member of a group.
//
// What the member says itself (hops 0) replaces everything. What links say
// about it is hearsay, and one link must not be able to overrule the
// others (security review, S11). So hearsay only adds: every model a link
// names, with what the member is said to do with it and under which names,
// is one claim, kept with the time the member is said to have said so
// (seen) and the link that brought it first (by). A claim is never removed
// because a link says something else; it expires knownTTL after its time,
// as the whole entry always did, unless it is heard again. So a link that
// leaves a model out, or says another thing about it, changes nothing; a
// link that adds a wrong claim costs a question to the member, which
// replaces the entry, and the claim is gone knownTTL after the link last
// made it. For that a claim must never get younger on its way from node
// to node, or two honest nodes that ask each other often would keep it
// alive between them (second security review, R2-MSG-4): an age is sent
// in whole seconds, rounded up (byAge), and the node that hears it counts
// from the moment it asked, not from the moment the answer was read
// (learnAsked). So every hop makes a claim older, by up to a second and
// the time the exchange took.
//
// Bounds: knownClaims claims for a member, knownModels of them from one
// link. A link at its bound loses its own oldest claim; when the entry is
// full, room is made by the link that holds most, if that is more than
// the link that brings the new claim holds.
type knownPeer struct {
	models []*pb.ModelInfo // the claims
	free   uint32
	at     time.Time // when the member said so itself, as far as told; the newest claim
	hops   uint32    // 0: it told us itself
	sid    string    // the member's ID as text
	sig    uint64    // of what it offers, see offerSig
	// seen and by run along models. Both are nil while all claims are of
	// one moment (at) and from the member itself or one statement.
	seen []time.Time
	by   []peer.ID // "" for what the member said itself
	// own is when the member last said itself what it offers. What links
	// say it said before that is not added.
	own time.Time
}

// spread gives every claim its own time and source, for an entry that had
// one of each.
func (e *knownPeer) spread(by peer.ID) {
	if e.seen != nil {
		return
	}
	e.seen, e.by = make([]time.Time, len(e.models)), make([]peer.ID, len(e.models))
	for i := range e.models {
		e.seen[i], e.by[i] = e.at, by
	}
}

// drop removes claim i.
func (e *knownPeer) drop(i int) {
	e.models = slices.Delete(e.models, i, i+1)
	e.seen = slices.Delete(e.seen, i, i+1)
	e.by = slices.Delete(e.by, i, i+1)
}

// expire drops the claims that are older than knownTTL and reports whether
// any is left.
func (e *knownPeer) expire(now time.Time) bool {
	if e.seen == nil {
		return now.Sub(e.at) <= knownTTL
	}
	changed := false
	for i := len(e.models) - 1; i >= 0; i-- {
		if now.Sub(e.seen[i]) > knownTTL {
			e.drop(i)
			changed = true
		}
	}
	if changed {
		e.sig = offerSig(e.models, e.free)
	}
	return len(e.models) > 0
}

// sameClaim reports whether two models say the same about a member: the
// model, what the member does with it, and its names.
func sameClaim(a, b *pb.ModelInfo) bool {
	return a.ModelId == b.ModelId && a.Serving == b.Serving && a.Seeding == b.Seeding && a.Partial == b.Partial && slices.Equal(a.Names, b.Names)
}

// oldestOf returns the oldest claim that link by brought, and how many it
// brought.
func (e *knownPeer) oldestOf(by peer.ID) (at, count int) {
	at = -1
	for i := range e.models {
		if e.by[i] != by {
			continue
		}
		count++
		if at < 0 || e.seen[i].Before(e.seen[at]) {
			at = i
		}
	}
	return at, count
}

// add merges what link from says the member said at time at. It reports
// whether the claims changed.
func (e *knownPeer) add(from peer.ID, ms []*pb.ModelInfo, at time.Time) (changed bool) {
	e.spread("")
	for _, m := range ms {
		if i := slices.IndexFunc(e.models, func(x *pb.ModelInfo) bool { return sameClaim(x, m) }); i >= 0 {
			if at.After(e.seen[i]) {
				e.seen[i] = at
			}
			continue
		}
		// The member itself said later what it offers, and this was not in it.
		if !e.own.IsZero() && !at.After(e.own) {
			continue
		}
		oldest, mine := e.oldestOf(from)
		switch {
		case mine >= knownModels:
			e.drop(oldest)
		case len(e.models) >= knownClaims:
			// Room is made by the link that holds most.
			counts := map[peer.ID]int{}
			var most peer.ID
			for _, b := range e.by {
				if counts[b]++; counts[b] > counts[most] {
					most = b
				}
			}
			if counts[most] <= mine {
				continue
			}
			oldest, _ = e.oldestOf(most)
			e.drop(oldest)
		}
		e.models, e.seen, e.by = append(e.models, m), append(e.seen, at), append(e.by, from)
		changed = true
	}
	return changed
}

type known struct {
	mu     sync.Mutex
	groups map[string]map[peer.ID]*knownPeer
	// told is what each link that keeps earlier answers was last told
	// about each member, per group. Only links have an entry, and each
	// entry names members of the table above: links x members at most.
	told map[string]map[peer.ID]map[peer.ID]toldPeer
	// asked holds the links that answered "what have you heard" before.
	asked map[string]map[peer.ID]bool
	// slow holds the members that took too long over "what do you offer"
	// in a lookup, and when; eased those of them that answered quickly
	// since (linkWait).
	slow  map[peer.ID]time.Time
	eased map[peer.ID]bool
	// said is the last answer of each member that was asked in a lookup,
	// per group (keepSaid).
	said map[saidKey]keptCaps
	// silent holds the members that had the whole limit of a lookup by
	// name and gave nothing, per group, and when (setSilent).
	silent map[saidKey]time.Time
	// asking holds the exchanges with such members that go on after
	// their lookup stopped waiting (askSilent): one for a member and
	// group, closed when it has ended.
	asking map[saidKey]chan struct{}
	// Counted for the simulation's report: answers to links, the members
	// named in them, and the members a full answer would have named.
	answers, named, full atomic.Int64
}

type toldPeer struct {
	sig   uint64
	epoch int64
}

// offerSig is a number that changes when what a member offers changes:
// its models, what it does with each, and whether it has a free slot.
func offerSig(models []*pb.ModelInfo, free uint32) uint64 {
	h := fnv.New64a()
	for _, mi := range models {
		h.Write([]byte(mi.ModelId))
		var f byte
		if mi.Serving {
			f |= 1
		}
		if mi.Seeding {
			f |= 2
		}
		if mi.Partial {
			f |= 4
		}
		h.Write([]byte{f, 0})
		for _, nm := range mi.Names {
			h.Write([]byte(nm))
			h.Write([]byte{0})
		}
	}
	if free > 0 {
		h.Write([]byte{1})
	}
	return h.Sum64()
}

// knownEpochOf is the number of the span in which a member was heard of.
func knownEpochOf(sid string, at time.Time) int64 {
	h := fnv.New32a()
	h.Write([]byte(sid))
	return (at.Unix() + int64(h.Sum32()%uint32(knownEpoch/time.Second))) / int64(knownEpoch/time.Second)
}

// offered reduces a list of models a peer sent to what is kept and passed
// on: bounded, and only models the member offers. The names stay a peer's
// claim and are cleaned again wherever they are shown.
func offered(in []*pb.ModelInfo) []*pb.ModelInfo {
	var out []*pb.ModelInfo
	for _, mi := range in {
		if len(out) == knownModels {
			break
		}
		if mi == nil || !manifest.ValidID(mi.ModelId) || !mi.Serving && !mi.Seeding && !mi.Partial {
			continue
		}
		m := &pb.ModelInfo{ModelId: mi.ModelId, Serving: mi.Serving, Seeding: mi.Seeding, Partial: mi.Partial,
			Context: mi.Context, TotalSize: mi.TotalSize,
			Architecture: manifest.CleanText(mi.Architecture, 40), Quantization: manifest.CleanText(mi.Quantization, 20)}
		for _, nm := range mi.Names {
			if nm = manifest.CleanText(nm, knownName); nm != "" && len(m.Names) < knownNames {
				m.Names = append(m.Names, nm)
			}
		}
		out = append(out, m)
	}
	return out
}

// learn records what a member of a large group answered: what it offers
// itself, and what it has heard about others.
func (n *Node) learn(g *group.Group, from peer.ID, caps *pb.CapsResponse) {
	n.learnAsked(g, from, caps, 0)
}

// learnAsked is learn for an answer that took the given time, from the
// question to the answer read. The ages in the answer are counted from
// the question: the member wrote them after that, so nothing it heard is
// taken as newer than it is.
func (n *Node) learnAsked(g *group.Group, from peer.ID, caps *pb.CapsResponse, took time.Duration) {
	if caps == nil || n.Host.AllLinked(g) {
		return
	}
	now := time.Now()
	asked := now.Add(-max(took, 0))
	fresh := 2 * knownEvery
	if n.knownEvery > 0 {
		fresh = 2 * n.knownEvery
	}
	// A link that was asked a moment ago can say "a moment ago" about any
	// member. For the question which of two statements is the newer one,
	// an age below the asking interval counts as the interval.
	least := min(fresh/2, knownEvery)
	// Read and checked before the table's lock is taken: every answer of
	// every link passes through here, and with the lock held while up to
	// knownTake IDs were decoded from text, goroutines waited 55 s for it
	// in a simulated group of 200 (docs/PERF-REVIEW.md F6).
	type said struct {
		id peer.ID
		kp *pb.KnownPeer
		at time.Time
	}
	var heard []said
	for i, kp := range caps.Known {
		if i == knownTake {
			break
		}
		// A member is named as the roster writes it; that needs no
		// decoding. Any other spelling is decoded as before.
		id, member := g.MemberID(kp.GetPeerId())
		if !member {
			var err error
			if id, err = peer.Decode(kp.GetPeerId()); err != nil || !g.IsMember(id) {
				continue
			}
		}
		age := time.Duration(kp.GetAgeSeconds()) * time.Second
		if id == n.ID.ID || id == from || kp.Hops >= knownHops || age > knownTTL {
			continue
		}
		heard = append(heard, said{id, kp, asked.Add(-age)})
	}
	own := offered(caps.Models)
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.groups == nil {
		k.groups = map[string]map[peer.ID]*knownPeer{}
	}
	tbl := k.groups[g.ID()]
	if tbl == nil {
		tbl = map[peer.ID]*knownPeer{}
		k.groups[g.ID()] = tbl
	}
	// What a member says itself replaces all that was known about it.
	if len(own) > 0 && !caps.Paused {
		tbl[from] = &knownPeer{models: own, free: caps.FreeSlots, at: now, own: now, sid: from.String(), sig: offerSig(own, caps.FreeSlots)}
	} else {
		delete(tbl, from)
	}
	for _, h := range heard {
		id, kp, at := h.id, h.kp, h.at
		ms := offered(kp.Models)
		if len(ms) == 0 {
			continue
		}
		have := tbl[id]
		// What a member said itself is not added to by what others say
		// about it while it is fresh (two rounds of asking). Keeping the
		// member's own word for as long as it is believed was tried first:
		// a node that had once asked a member then did not hear for a
		// quarter of an hour that the member had a new model (simulation
		// of 500 nodes).
		if have != nil && have.hops == 0 && now.Sub(have.at) <= fresh {
			continue
		}
		if have != nil && !have.expire(now) {
			delete(tbl, id)
			have = nil
		}
		if have == nil {
			tbl[id] = &knownPeer{models: ms, free: kp.FreeSlots, at: at, hops: kp.Hops + 1, sid: id.String(), sig: offerSig(ms, kp.FreeSlots)}
			tbl[id].spread(from)
			continue
		}
		// What links say is added to what is known (see knownPeer): it
		// never takes a model away.
		changed := have.add(from, ms, at)
		if at.After(have.at) {
			// The newer statement also says how far away the member is
			// and whether it has a free slot.
			if now.Sub(at) >= least || now.Add(-least).After(have.at) {
				changed = changed || have.free != kp.FreeSlots
				have.hops, have.free = kp.Hops+1, kp.FreeSlots
			}
			have.at = at
		}
		if changed {
			have.sig = offerSig(have.models, have.free)
		}
	}
}

// knownFor returns what this node passes on about a group to one member:
// what members told it themselves first, then a random part of the rest.
//
// A link that asks again (it keeps what it was told) is named only the
// members about whom there is something new for it: first those whose
// offer changed or that it was never told of, then those heard of in a
// later span than it was told (see knownEpoch). Before, every answer named
// up to knownSend members whether or not anything had changed: about 20 kB
// to each of 21 links every minute in a group of 1,000 (an estimate), and
// a member with a new model was one of many drawn by chance.
func (n *Node) knownFor(groupID string, to peer.ID, want []string, again bool) []*pb.KnownPeer {
	g := n.Groups.Get(groupID)
	if g == nil {
		return nil
	}
	now := time.Now()
	// What was told is remembered for links only: any member may ask, and
	// a table for each of them would have no bound worth the name.
	track := len(want) == 0 && n.Host.LinkedIn(g, to)
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	var told map[peer.ID]toldPeer
	if track {
		if k.told == nil {
			k.told = map[string]map[peer.ID]map[peer.ID]toldPeer{}
		}
		if k.told[groupID] == nil {
			k.told[groupID] = map[peer.ID]map[peer.ID]toldPeer{}
		}
		told = k.told[groupID][to]
		if told == nil || !again {
			// A link that does not ask "again" holds nothing of ours (it
			// started anew, or does not know the field): all is new to it.
			told = map[peer.ID]toldPeer{}
			k.told[groupID][to] = told
		}
	}
	// Chosen first, built after: writing a peer ID as text is not cheap,
	// and a table of a large group has a thousand entries.
	type entry struct {
		id    peer.ID
		e     *knownPeer
		epoch int64
	}
	var changed, own, heard []entry
	for id, e := range k.groups[groupID] {
		if now.Sub(e.at) > knownTTL || !g.IsMember(id) || !e.expire(now) {
			delete(k.groups[groupID], id)
			delete(told, id)
			continue
		}
		if id == to {
			continue
		}
		if len(want) > 0 && !slices.ContainsFunc(e.models, func(mi *pb.ModelInfo) bool {
			return slices.Contains(want, mi.ModelId) || slices.ContainsFunc(mi.Names, func(nm string) bool { return slices.Contains(want, nm) })
		}) {
			continue
		}
		x := entry{id: id, e: e}
		if track {
			x.epoch = knownEpochOf(e.sid, e.at)
			if was, ok := told[id]; !ok || was.sig != e.sig {
				changed = append(changed, x)
				continue
			} else if was.epoch >= x.epoch {
				continue // the link has it, and new enough
			}
		}
		if e.hops == 0 {
			own = append(own, x)
		} else {
			heard = append(heard, x)
		}
	}
	mrand.Shuffle(len(changed), func(i, j int) { changed[i], changed[j] = changed[j], changed[i] })
	mrand.Shuffle(len(own), func(i, j int) { own[i], own[j] = own[j], own[i] })
	mrand.Shuffle(len(heard), func(i, j int) { heard[i], heard[j] = heard[j], heard[i] })
	all := append(append(changed, own...), heard...)
	if track {
		k.answers.Add(1)
		k.named.Add(int64(min(len(all), knownSend)))
		k.full.Add(int64(min(len(k.groups[groupID]), knownSend)))
	}
	most := knownSend
	if len(want) > 0 {
		most = knownWanted
	}
	if len(all) > most {
		all = all[:most]
	}
	out := make([]*pb.KnownPeer, 0, len(all))
	entries := 0
	for _, x := range all {
		// Claims of one moment travel together, with their age. A member
		// that links said different things about at different times is
		// named once for each of those times, so that no claim is passed
		// on as newer than it is: otherwise an old claim would be kept
		// alive by the newer ones it travels with. An answer names at
		// most as many as it named members before, and holds at most
		// knownEntries entries; a member that does not fit is told next
		// time (it is not noted as told).
		parts := x.e.byAge(now)
		count := knownCount(parts)
		if len(out) > 0 && (len(out)+len(parts) > most || entries+count > knownEntries) {
			break
		}
		out, entries = append(out, parts...), entries+count
		if track {
			told[x.id] = toldPeer{sig: x.e.sig, epoch: x.epoch}
		}
	}
	return out
}

// knownCount is how many entries of repeated fields what is passed on
// about members holds, as the node that asked counts them.
func knownCount(parts []*pb.KnownPeer) int {
	count := len(parts)
	for _, p := range parts {
		count += len(p.Models)
		for _, m := range p.Models {
			count += len(m.Names)
		}
	}
	return count
}

// byAge returns what is passed on about a member: its claims, those of
// one moment together, at most knownModels in one entry (the node that
// hears it takes no more from one, and counts on no more).
func (e *knownPeer) byAge(now time.Time) []*pb.KnownPeer {
	// Rounded up: a claim is never passed on as younger than it is.
	age := func(at time.Time) uint32 { return uint32((max(now.Sub(at), 0) + time.Second - 1) / time.Second) }
	if e.seen == nil {
		// (A copy: the answer is written after the table's lock is given up.)
		return []*pb.KnownPeer{{PeerId: e.sid, Models: slices.Clone(e.models), FreeSlots: e.free, AgeSeconds: age(e.at), Hops: e.hops}}
	}
	var out []*pb.KnownPeer
	var times []time.Time
	for i, m := range e.models {
		at := -1
		for j, t := range times {
			if t.Equal(e.seen[i]) && len(out[j].Models) < knownModels {
				at = j
				break
			}
		}
		if at < 0 {
			at = len(times)
			times = append(times, e.seen[i])
			out = append(out, &pb.KnownPeer{PeerId: e.sid, FreeSlots: e.free, AgeSeconds: age(e.seen[i]), Hops: e.hops})
		}
		out[at].Models = append(out[at].Models, m)
	}
	return out
}

// forgetTold drops what was remembered for members that are no longer
// links of this node, and for links that are not connected: such a link
// asks without "again" when it is back.
func (n *Node) forgetTold(g *group.Group) {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	for p := range k.told[g.ID()] {
		if !n.Host.LinkedIn(g, p) || !n.Host.Connected(p) {
			delete(k.told[g.ID()], p)
		}
	}
	for p := range k.asked[g.ID()] {
		if !n.Host.LinkedIn(g, p) || !n.Host.Connected(p) {
			delete(k.asked[g.ID()], p)
		}
	}
}

// askedBefore reports whether a link answered "what have you heard" before
// and still is connected since; set records that it answered now.
func (n *Node) askedBefore(groupID string, p peer.ID) bool {
	n.known.mu.Lock()
	defer n.known.mu.Unlock()
	return n.known.asked[groupID][p]
}

func (n *Node) setAsked(groupID string, p peer.ID, ok bool) {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	if !ok {
		delete(k.asked[groupID], p)
		return
	}
	if k.asked == nil {
		k.asked = map[string]map[peer.ID]bool{}
	}
	if k.asked[groupID] == nil {
		k.asked[groupID] = map[peer.ID]bool{}
	}
	k.asked[groupID][p] = true
}

// heardOf is one member a node has heard about.
type heardOf struct {
	group  *group.Group
	peer   peer.ID
	models []*pb.ModelInfo
	free   uint32
	direct bool // the member said so itself
	// by runs along models: the link that brought each claim first. nil
	// when the member said all of it itself.
	by []peer.ID
}

// heard lists what this node has heard about members of the given groups.
func (n *Node) heard(groups []*group.Group) []heardOf {
	now := time.Now()
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	var out []heardOf
	for _, g := range groups {
		for id, e := range k.groups[g.ID()] {
			if now.Sub(e.at) <= knownTTL && g.IsMember(id) && e.expire(now) {
				out = append(out, heardOf{g, id, slices.Clone(e.models), e.free, e.hops == 0, slices.Clone(e.by)})
			}
		}
	}
	return out
}

// forgetKnown drops what was heard about a group this node is no longer in.
func (n *Node) forgetKnown(groupID string) {
	n.known.mu.Lock()
	delete(n.known.groups, groupID)
	delete(n.known.told, groupID)
	delete(n.known.asked, groupID)
	for key := range n.known.silent {
		if key.group == groupID {
			delete(n.known.silent, key)
		}
	}
	n.known.mu.Unlock()
	n.setSlowLink("", false, false)
}

// A lookup waits for the connected members it asks, a lookup by name for
// all of them up to its time limit (a name is resolved by hearing every
// link). One member that takes the question and answers late or never
// would hold every such lookup for the whole limit. So a member whose
// exchange took slowLinkAfter or longer, whatever came of it, is marked,
// and is waited for no longer than slowLinkAfter in the lookups of the
// next slowLinkFor. The first lookup still waits, and so does the first
// one after slowLinkFor: the mark is not made new while it runs.
//
// slowLinkAfter: the exchange is one stream on a connection that is open,
// two round trips at most. One second leaves room for round trips of half
// a second, several times what a relayed connection between continents
// takes. It is what any link can take from every lookup without being
// marked, so a marked member is given the same and no less: one that
// answers in 400 ms, behind a relay, is heard while it is marked.
//
// An error that comes quickly (a refused stream, a reset) is not slow: a
// third party that can make a member refuse streams can not have it
// marked.
//
// An answer within slowLinkAfter eases the mark; the mark stays. (Dropping
// it there gave a member that answers every second lookup the whole limit
// in each of the others.) A member that is dialled is given more time
// again once its mark is eased, see askHeard.
//
// A mark only shortens a wait. Whose word counts in a lookup is another
// matter, see queryPeers ("the rule for a name") and keepSaid.
const (
	slowLinkWait  = 300 * time.Millisecond // for the others, once enough members are found
	slowLinkFor   = 5 * time.Minute
	slowLinkAfter = time.Second
	// slowDialAfter is slowLinkAfter for a member that is dialled first
	// (askHeard): connecting, through a relay if there is no direct path,
	// is a few round trips more. (Not measured over a real relay.)
	slowDialAfter = 3 * time.Second
)

// unmark drops a member's mark. The table's lock is held.
func (k *known) unmark(p peer.ID) {
	delete(k.slow, p)
	delete(k.eased, p)
}

// linkWait returns how long a member is waited for in a lookup: 0 for the
// lookup's own limit, slowLinkAfter for a member marked as slow, and
// after for a marked member that answered in time since.
func (n *Node) linkWait(p peer.ID, after time.Duration) time.Duration {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	at, ok := k.slow[p]
	switch {
	case !ok:
		return 0
	case time.Since(at) > slowLinkFor:
		k.unmark(p)
		return 0
	case k.eased[p]:
		return after
	}
	return slowLinkAfter
}

// slowLink reports whether a member is marked as slow and did not answer
// in time since.
func (n *Node) slowLink(p peer.ID) bool {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	at, ok := k.slow[p]
	if ok && time.Since(at) > slowLinkFor {
		k.unmark(p)
		return false
	}
	return ok && !k.eased[p]
}

// setSlowLink records how a member answered a lookup: late (the exchange
// took too long, whatever came of it), or answered in time. Anything
// else, such as a connection that broke at once, changes nothing.
// Whenever a mark is added, members that have left and marks that are
// over are dropped from the table: it holds members of this node's
// groups only.
func (n *Node) setSlowLink(p peer.ID, late, answered bool) {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	switch {
	case late:
		if at, ok := k.slow[p]; ok && time.Since(at) <= slowLinkFor {
			// The mark keeps its time: when it is over the member gets
			// the whole limit once more.
			delete(k.eased, p)
			return
		}
		if k.slow == nil {
			k.slow = map[peer.ID]time.Time{}
		}
		k.slow[p] = time.Now()
		delete(k.eased, p)
	case answered:
		if _, ok := k.slow[p]; ok && !k.eased[p] {
			if k.eased == nil {
				k.eased = map[peer.ID]bool{}
			}
			k.eased[p] = true
		}
		return // without a mark, the usual case: nothing to do
	case p != "":
		return
	}
	for q, at := range k.slow {
		if time.Since(at) > slowLinkFor || !n.Groups.IsMember(q) {
			k.unmark(q)
		}
	}
}

// saidKey names one member asked in one group.
type saidKey struct {
	group string
	peer  peer.ID
}

// keptCaps is the last answer of a member to "what do you offer", and
// when it came.
type keptCaps struct {
	pc peerCaps
	at time.Time
}

// keepSaid keeps what a member answered in a lookup (what it offers
// itself; the caller has taken out what it has heard). It is kept for
// knownTTL, for every member that is asked, and replaced only by the
// member's next answer: a lookup that gets nothing from the member in
// time uses it in the member's place (askMember). Marks do not touch it.
// The table holds members of this node's groups: see dropSaid.
func (n *Node) keepSaid(pc peerCaps) {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.said == nil {
		k.said = map[saidKey]keptCaps{}
	}
	k.said[saidKey{pc.group.ID(), pc.peer}] = keptCaps{pc, time.Now()}
	delete(k.silent, saidKey{pc.group.ID(), pc.peer})
}

// setSilent records that a member had the whole limit of a lookup by name
// and gave nothing after slowLinkAfter or longer (queryPeers, the rule for
// a name). The record lasts slowLinkFor from the lookup that made it; only
// a lookup that gave the whole limit makes one or makes it new: the
// first, the first after the record is over, and a second try (find.again).
// The member's next answer drops it (keepSaid), also one that comes after
// a lookup stopped waiting (askSilent).
//
// The table holds members of this node's groups that were asked: when one
// is added, records that are over and those of members that left are
// dropped, and dropSaid does the same in every round of knownLoop.
func (n *Node) setSilent(g *group.Group, p peer.ID) {
	if !g.IsMember(p) {
		return
	}
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.silent == nil {
		k.silent = map[saidKey]time.Time{}
	}
	k.silent[saidKey{g.ID(), p}] = time.Now()
	n.dropSilent()
}

// silentFor reports whether a member is on record as silent in lookups by
// name (setSilent).
func (n *Node) silentFor(groupID string, p peer.ID) bool {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	at, ok := k.silent[saidKey{groupID, p}]
	return ok && time.Since(at) <= slowLinkFor
}

// dropSilent drops the records of silent members that are over, and those
// of members that left their group. The table's lock is held.
func (n *Node) dropSilent() {
	for key, at := range n.known.silent {
		g := n.Groups.Get(key.group)
		if time.Since(at) > slowLinkFor || g == nil || !g.IsMember(key.peer) {
			delete(n.known.silent, key)
		}
	}
}

// lastSaid returns the answer kept from a member, if it is not older than
// knownTTL and the member is still in the group.
func (n *Node) lastSaid(groupID string, p peer.ID) (peerCaps, bool) {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	kc, ok := k.said[saidKey{groupID, p}]
	if !ok || time.Since(kc.at) > knownTTL || !kc.pc.group.IsMember(p) || n.Groups.Get(groupID) == nil {
		return peerCaps{}, false
	}
	return kc.pc, true
}

// dropSaid drops the kept answers that are too old, and those of members
// that left their group. It is called once in every round of knownLoop.
func (n *Node) dropSaid() {
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	for key, kc := range k.said {
		if time.Since(kc.at) > knownTTL || !kc.pc.group.IsMember(key.peer) || n.Groups.Get(key.group) == nil {
			delete(k.said, key)
		}
	}
	n.dropSilent()
}

// heardAbout returns what links have passed on about one member.
func (n *Node) heardAbout(g *group.Group, p peer.ID) []*pb.ModelInfo {
	now := time.Now()
	k := &n.known
	k.mu.Lock()
	defer k.mu.Unlock()
	e := k.groups[g.ID()][p]
	if e == nil || now.Sub(e.at) > knownTTL || !g.IsMember(p) || !e.expire(now) {
		return nil
	}
	return slices.Clone(e.models)
}

// find says what a node is looking for among the members of its groups.
type find struct {
	names   []string // a model's ID or one of its names
	serving bool     // loaded and with a free slot; otherwise: its files
	enough  int      // connected members with it, above which nobody is dialled
	// missed is set by queryPeers: how many of the connected members that
	// were asked gave no answer within the time they were given (the
	// lookup's limit; slowLinkAfter for one on record as silent), and none
	// is kept from them.
	missed int
	// again says that this lookup is a second try with more time, after
	// "not found" with members missed: records of silent members are not
	// looked at, every member has the whole limit.
	again bool
	// also is set by queryPeers: what links have passed on about members
	// that were asked and gave no answer. It counts only for the question
	// whether members disagree about a name (resolveAmong).
	also []peerCaps
}

func (f *find) match(mi *pb.ModelInfo) bool {
	if f.serving && !mi.Serving || !f.serving && !mi.Seeding && !mi.Partial {
		return false
	}
	for _, nm := range f.names {
		if nm != "" && (mi.ModelId == nm || slices.Contains(mi.Names, nm)) {
			return true
		}
	}
	return false
}

// byID reports whether one of the models is looked for by its ID, not
// only by a name.
func (f *find) byID(models []*pb.ModelInfo) bool {
	return slices.ContainsFunc(models, func(mi *pb.ModelInfo) bool {
		return f.match(mi) && manifest.ValidID(mi.ModelId) && slices.Contains(f.names, mi.ModelId)
	})
}

func (f *find) in(models []*pb.ModelInfo) bool {
	return slices.ContainsFunc(models, f.match)
}

// askHeard dials members this node is not connected to but has heard to
// offer what is looked for, and asks them. It is called when too few
// connected members have it (have of them do).
//
// A member that is heard to offer a model and says nothing when it is
// dialled must not hold every lookup for that model (second security
// review, R2-MSG-2). So the mark for slow members counts here too (see
// slowLinkAfter): a member whose exchange, with the dialling, took
// slowDialAfter or longer is waited for no longer than slowLinkAfter for
// the next slowLinkFor.
//
// And when the model is looked for by its ID, the wait ends shortly after
// as many members as are still looked for have answered that they have
// it, as in queryPeers. One answer does not end it while two are looked
// for: what a member answers is its claim, and a member that says "I
// serve it" at once and then fails the request must not keep the slower
// ones, that do serve it, from being heard. For the same reason a member
// that failed a request lately is not counted (usable). A name still has
// to be resolved: for that every member that is dialled is heard, as
// every link is in queryPeers.
func (n *Node) askHeard(ctx context.Context, groups []*group.Group, f *find, asked map[peer.ID]bool, have int) (out, missed []peerCaps) {
	most, need := min(knownAsk, f.enough-have+2), f.enough-have
	var cands []heardOf
	for _, h := range n.heard(groups) {
		if !asked[h.peer] && f.in(h.models) {
			cands = append(cands, h)
		}
	}
	mrand.Shuffle(len(cands), func(i, j int) { cands[i], cands[j] = cands[j], cands[i] })
	cands = dialOrder(cands, f)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // the members that are not waited for any longer
	// A member that is dialled for a name, is not marked, and gives
	// nothing has had more than a lookup's whole limit: it is recorded as
	// silent like a connected one (queryPeers, the rule for a name).
	byName := !slices.ContainsFunc(f.names, manifest.ValidID)
	var mu sync.Mutex
	var wg sync.WaitGroup
	found, enough := 0, make(chan struct{})
	seen := map[peer.ID]bool{}
	var dialled []heardOf
	for _, h := range cands {
		if seen[h.peer] {
			continue
		}
		if len(seen) == most {
			break
		}
		seen[h.peer] = true
		dialled = append(dialled, h)
		wg.Add(1)
		go func() {
			defer wg.Done()
			// (The caller's context is not looked at: ctx ends with it.)
			pc, live, ok := n.askMember(ctx, context.Background(), h.group, h.peer, false, byName, false, slowDialAfter, func(ctx context.Context) (*pb.CapsResponse, time.Duration, error) {
				return n.Host.QueryCaps(ctx, h.group.ID(), h.peer, false)
			})
			if !ok {
				return
			}
			mu.Lock()
			out = append(out, pc)
			if live && f.byID(pc.caps.Models) && n.usable(f, h.peer, pc.caps) {
				if found++; found == need {
					close(enough)
				}
			}
			mu.Unlock()
		}()
	}
	all := make(chan struct{})
	go func() { wg.Wait(); close(all) }()
	select {
	case <-all:
	case <-enough:
		select {
		case <-all:
		case <-time.After(slowLinkWait):
		}
	}
	mu.Lock()
	defer mu.Unlock()
	out = slices.Clone(out)
	// A member that gave nothing: what was heard about it still counts
	// for a name (find.also).
	for _, h := range dialled {
		if !slices.ContainsFunc(out, func(o peerCaps) bool { return o.peer == h.peer && o.group == h.group }) {
			missed = append(missed, peerCaps{group: h.group, peer: h.peer, caps: &pb.CapsResponse{Models: h.models}})
		}
	}
	return out, missed
}

// dialOrder puts the members that are heard to offer what is looked for
// in the order in which they are dialled; only the first few are.
//
// First those that said so themselves, for a request those of them that
// had a free slot first. Then the others, in turn across the links that
// brought the claims: one member from each link, then a second from each,
// and so on. Before, all were put in one row, those said to have a free
// slot first, and the newest statement about a member decided whether it
// had one. So one link could say "no free slot" about the member that
// serves a model and "free slots" about four others, and the dials went
// to those four (second security review, R2-MSG-3). Now a link's word
// moves only the members it brought itself, and what links say about
// free slots does not move anybody: it is their word, and old by the
// time it is used.
//
// (A link that is the first to bring a true claim has it counted as its
// own; and what a liar says to other members reaches this node through
// honest links as theirs. Neither is seen here.)
func dialOrder(cands []heardOf, f *find) []heardOf {
	var out []heardOf
	var links []peer.ID
	from := map[peer.ID][]heardOf{}
	for _, h := range cands {
		if h.direct {
			out = append(out, h)
			continue
		}
		var mine []peer.ID // the links that brought what is looked for
		for i, mi := range h.models {
			if !f.match(mi) {
				continue
			}
			var b peer.ID
			if h.by != nil {
				b = h.by[i]
			}
			if !slices.Contains(mine, b) {
				mine = append(mine, b)
			}
		}
		for _, b := range mine {
			if _, ok := from[b]; !ok {
				links = append(links, b)
			}
			from[b] = append(from[b], h)
		}
	}
	if f.serving {
		slices.SortStableFunc(out, func(a, b heardOf) int {
			switch {
			case a.free > 0 && b.free == 0:
				return -1
			case a.free == 0 && b.free > 0:
				return 1
			}
			return 0
		})
	}
	for more := true; more; {
		more = false
		for _, b := range links {
			if l := from[b]; len(l) > 0 {
				out, from[b], more = append(out, l[0]), l[1:], true
			}
		}
	}
	return out
}

// knownLoop asks the connected members of every large group what they
// offer and have heard, so that this node hears of all members in time.
func (n *Node) knownLoop(ctx context.Context) {
	every := n.knownEvery
	if every <= 0 {
		every = knownEvery
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every/2 + mrand.N(every)):
		}
		n.dropSaid()
		for _, g := range n.Groups.All() {
			if n.Host.AllLinked(g) {
				continue
			}
			n.forgetTold(g)
			var wg sync.WaitGroup
			for _, p := range n.Host.ConnectedIn(g) {
				// Links only: asking a member that was dialled for one
				// exchange would keep that connection in use for ever.
				if !n.Host.LinkedIn(g, p) {
					continue
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					// "Again" from the second question on: the link then
					// leaves out what it told before. After a question
					// that failed the next one asks for everything, since
					// the link may have counted an answer as told that
					// never arrived.
					caps, took, err := n.Host.QueryKnown(qctx, g.ID(), p, n.askedBefore(g.ID(), p))
					n.setAsked(g.ID(), p, err == nil)
					if err == nil {
						n.learnAsked(g, p, caps, took)
					}
				}()
			}
			wg.Wait()
		}
	}
}
