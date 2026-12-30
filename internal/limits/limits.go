// Package limits keeps the GPU owner in control: per-peer quotas, slots
// reserved for the owner, and an instant pause switch.
//
// All state is local. Limits are enforced by the serving node, never by the
// requester, so a peer that ignores them gains nothing.
package limits

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

type Config struct {
	OwnerReservedSlots  int
	MaxRemoteConcurrent int // 0 = no extra cap beyond slots - reserved
	PerPeerConcurrent   int
	PerPeerRPM          int
	PerPeerTokensPerDay int64
	// QueueLen is how many requests of peers may wait for a slot at the
	// same time, all models together (0: none waits). QueueWait is the
	// longest one of them waits. See AcquireGroupWait.
	QueueLen  int
	QueueWait time.Duration
}

// Reason says why a remote request was refused.
type Reason int

const (
	Paused Reason = iota + 1
	Busy
	RateLimited
	QuotaExceeded
)

// Denied is the error returned when a remote request is refused.
type Denied struct {
	Reason  Reason
	Message string
	// Slots: every slot the peer could take is in use. That passes when
	// a request ends; the peer's own limits were not reached.
	Slots bool
}

func (d *Denied) Error() string { return d.Message }

type modelSlots struct {
	local, remote int
}

type peerState struct {
	active int
	recent []time.Time // request start times within the last minute
}

// Group is what applies to requests made in one group: the limits are the
// values in force (the node's defaults or the group's own), 0 meaning no
// limit of that kind.
type Group struct {
	ID     string `json:"-"`
	Paused bool   `json:"paused"`
	// MaxConcurrent caps the requests all members of this group run at
	// once, so one busy group cannot take every slot shared with peers.
	MaxConcurrent       int   `json:"max_concurrent"`
	PerPeerConcurrent   int   `json:"per_peer_concurrent"`
	PerPeerRPM          int   `json:"per_peer_requests_per_minute"`
	PerPeerTokensPerDay int64 `json:"per_peer_tokens_per_day"`
}

type Limiter struct {
	cfg Config
	// TokensToday reports tokens already served today to a peer as a
	// member of a group.
	TokensToday func(group, peer string) int64
	now         func() time.Time

	mu          sync.Mutex
	paused      bool
	models      map[string]*modelSlots
	peers       map[string]*peerState // by group and peer: a peer in two groups is counted in each
	groups      map[string]int        // running requests per group
	remoteTotal int
	waiting     []*waiter
	waitSeq     uint64
	// refused: peers that are served nothing until a time, in any group
	// (Refuse).
	refused map[string]time.Time
}

// waiter is a request of a peer that waits for a slot.
type waiter struct {
	g          Group
	peer       string
	model      string
	totalSlots int
	used       int64 // tokens served to the peer today, when it began to wait
	seq        uint64
	got        chan func()   // the slot, when one is given
	out        chan struct{} // closed when the place went to another group's request
}

// Defaults returns the node's own limits as the limits of a group.
func (l *Limiter) Defaults(groupID string) Group {
	return Group{ID: groupID, PerPeerConcurrent: l.cfg.PerPeerConcurrent, PerPeerRPM: l.cfg.PerPeerRPM,
		PerPeerTokensPerDay: l.cfg.PerPeerTokensPerDay}
}

func New(cfg Config, paused bool) *Limiter {
	return &Limiter{cfg: cfg, paused: paused, now: time.Now,
		models: map[string]*modelSlots{}, peers: map[string]*peerState{}, groups: map[string]int{}, refused: map[string]time.Time{}}
}

// Refuse makes every request of a peer be refused for d from now, in
// every group it is in. The node uses it for the members whose requests
// were running when a model's engine was stopped for the memory it took
// (node.blamed). Other nodes are told nothing.
func (l *Limiter) Refuse(peer string, d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	for p, until := range l.refused { // only peers whose requests ran; kept small all the same
		if !until.After(now) {
			delete(l.refused, p)
		}
	}
	l.refused[peer] = now.Add(d)
}

// RefusedFor is how much longer a peer is refused (Refuse), or 0.
func (l *Limiter) RefusedFor(peer string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return max(l.refused[peer].Sub(l.now()), 0)
}

func (l *Limiter) SetPaused(p bool) {
	l.mu.Lock()
	l.paused = p
	l.mu.Unlock()
}

func (l *Limiter) Paused() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.paused
}

func (l *Limiter) slots(model string) *modelSlots {
	s := l.models[model]
	if s == nil {
		s = &modelSlots{}
		l.models[model] = s
	}
	return s
}

// remoteCap is how many slots of a model remote peers may hold at once.
func (l *Limiter) remoteCap(total int) int {
	c := total - l.cfg.OwnerReservedSlots
	if c < 0 {
		c = 0
	}
	return c
}

// AcquireLocal registers a request from the node's owner. It never fails:
// local requests have priority, and the engine queues them if all slots are
// busy. The returned function must be called when the request ends.
func (l *Limiter) AcquireLocal(model string) (release func()) {
	l.mu.Lock()
	s := l.slots(model)
	s.local++
	l.mu.Unlock()
	return l.releaser(func() { s.local-- })
}

// AcquireLocalWithin is AcquireLocal for a caller of the local API that
// showed no credential. weight is the number of tasks the request gives
// the engine (one, or more for a request with several prompts, inputs or
// answers); it is refused (ok is false) when the model would then have
// more than max of the local API running or waiting. Without it nothing
// but the number of connections (128) bounded what such callers had
// waiting in the engine's own queue, in front of the owner's next request.
func (l *Limiter) AcquireLocalWithin(model string, max, weight int) (release func(), ok bool) {
	if weight < 1 {
		weight = 1
	}
	l.mu.Lock()
	s := l.slots(model)
	if weight > max || s.local > max-weight {
		l.mu.Unlock()
		return nil, false
	}
	s.local += weight
	l.mu.Unlock()
	return l.releaser(func() { s.local -= weight }), true
}

// AcquireRemote admits or refuses a request from a peer under the node's
// default limits, outside any group.
func (l *Limiter) AcquireRemote(peer, model string, totalSlots int) (release func(), err error) {
	return l.AcquireGroup(l.Defaults(""), peer, model, totalSlots)
}

// AcquireGroup admits or refuses a request a peer makes as a member of a
// group. totalSlots is the engine's slot count for the model.
func (l *Limiter) AcquireGroup(g Group, peer, model string, totalSlots int) (release func(), err error) {
	// Read the daily counter before taking the lock: it queries the database.
	var used int64
	if g.PerPeerTokensPerDay > 0 && l.TokensToday != nil {
		used = l.TokensToday(g.ID, peer)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	release, d := l.acquireLocked(g, peer, model, totalSlots, used, false)
	if d != nil {
		return nil, d
	}
	return release, nil
}

// AcquireGroupWait is AcquireGroup for a peer that said it would wait:
// when the only thing in the way is that every slot is in use, the request
// waits for one, for at most wait and at most Config.QueueWait.
//
// Before, such a request was refused at once and the asking node tried
// the next member; when all of them were busy its user got an error, and
// a slot that became free a moment later stayed empty until somebody
// asked again (docs/RESEARCH.md, section 3).
//
// The queue is bounded: Config.QueueLen requests in all, and one per peer
// and group, so a member cannot fill it. A group cannot fill it either
// (finding R2-ROUTE-3): when every place is taken, a request of a group
// that holds at least two places fewer than the group with the most takes
// the place of that group's newest request, which is refused as if the
// queue had been full. So the places are shared evenly between the groups
// that have requests waiting, and a group alone may use all of them.
// Taking a place counts as a request for the peer's requests per minute,
// also when no slot comes: a peer cannot wait, give up and wait again as
// often as it likes. Every limit of AcquireGroup is checked again when
// the slot is given. When a slot becomes free it goes
// to the waiting peer that was served the fewest tokens today, the one
// that waited longest among equals.
//
// current returns the group's limits as they are now. The request waits
// under the limits of the moment it arrived, and they may change while it
// waits (a pause, a lower quota), as may what the peer has used. So when
// a slot is given, the limits and the peer's tokens of today are read
// again, and a request they no longer allow gives the slot back and is
// refused.
func (l *Limiter) AcquireGroupWait(ctx context.Context, current func() Group, peer, model string, totalSlots int, wait time.Duration) (release func(), err error) {
	g := current()
	var used int64
	if l.TokensToday != nil {
		used = l.TokensToday(g.ID, peer)
	}
	l.mu.Lock()
	release, d := l.acquireLocked(g, peer, model, totalSlots, used, false)
	if d == nil {
		l.mu.Unlock()
		return release, nil
	}
	wait = min(wait, l.cfg.QueueWait)
	if !d.Slots || wait <= 0 || l.cfg.QueueLen <= 0 ||
		slices.ContainsFunc(l.waiting, func(w *waiter) bool { return w.peer == peer && w.g.ID == g.ID }) ||
		len(l.waiting) >= l.cfg.QueueLen && !l.makeRoomLocked(g.ID) {
		l.mu.Unlock()
		return nil, d
	}
	// The place is this request for the peer's requests per minute (the
	// limit was checked just now). When the slot is given it is not
	// counted again.
	if ps := l.peers[g.ID+"\x00"+peer]; ps != nil {
		ps.recent = append(ps.recent, l.now())
	}
	l.waitSeq++
	w := &waiter{g: g, peer: peer, model: model, totalSlots: totalSlots, used: used, seq: l.waitSeq,
		got: make(chan func(), 1), out: make(chan struct{})}
	l.waiting = append(l.waiting, w)
	l.mu.Unlock()

	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case release = <-w.got:
		return l.recheck(ctx, release, current(), peer)
	case <-w.out:
		return nil, d // not said why: that would tell about another group
	case <-t.C:
	case <-ctx.Done():
	}
	l.mu.Lock()
	l.waiting = slices.DeleteFunc(l.waiting, func(x *waiter) bool { return x == w })
	l.mu.Unlock()
	select {
	case release = <-w.got: // given in the same moment
		return l.recheck(ctx, release, current(), peer)
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, d
}

// makeRoomLocked frees a place of a full queue for a request of a group,
// if that group has a claim to one: the newest request of the group that
// holds the most places gives its place up when that group holds at least
// two more than the asking group. The caller holds the lock.
func (l *Limiter) makeRoomLocked(group string) bool {
	places := map[string]int{}
	for _, w := range l.waiting {
		places[w.g.ID]++
	}
	var last *waiter // the newest request of a group with the most places
	for _, w := range l.waiting {
		if last == nil || places[w.g.ID] > places[last.g.ID] || places[w.g.ID] == places[last.g.ID] && w.seq > last.seq {
			last = w
		}
	}
	if last == nil || places[last.g.ID] < places[group]+2 {
		return false
	}
	l.waiting = slices.DeleteFunc(l.waiting, func(x *waiter) bool { return x == last })
	close(last.out)
	return true
}

// recheck decides whether a request that waited and was given a slot may
// still run under the limits as they are now. If not, the slot goes back
// (to the next waiting request, if one may have it).
func (l *Limiter) recheck(ctx context.Context, release func(), g Group, peer string) (func(), error) {
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	var used int64
	if g.PerPeerTokensPerDay > 0 && l.TokensToday != nil {
		used = l.TokensToday(g.ID, peer)
	}
	l.mu.Lock()
	var d *Denied
	ps := l.peers[g.ID+"\x00"+peer]
	switch {
	case l.paused:
		d = &Denied{Reason: Paused, Message: "sharing is paused on this node"}
	case g.Paused:
		d = &Denied{Reason: Paused, Message: "sharing with this group is paused on this node"}
	case g.PerPeerTokensPerDay > 0 && used >= g.PerPeerTokensPerDay:
		d = &Denied{Reason: QuotaExceeded, Message: fmt.Sprintf("daily quota of %d tokens is used up", g.PerPeerTokensPerDay)}
	// The counts below include this request.
	case g.PerPeerRPM > 0 && ps != nil && len(ps.recent) > g.PerPeerRPM:
		d = &Denied{Reason: RateLimited, Message: fmt.Sprintf("rate limit: %d requests per minute", g.PerPeerRPM)}
	case g.PerPeerConcurrent > 0 && ps != nil && ps.active > g.PerPeerConcurrent:
		d = &Denied{Reason: Busy, Message: fmt.Sprintf("concurrency limit: %d requests at once per peer", g.PerPeerConcurrent)}
	case g.MaxConcurrent > 0 && l.groups[g.ID] > g.MaxConcurrent:
		d = &Denied{Reason: Busy, Message: "all slots shared with this group are busy"}
	}
	l.mu.Unlock()
	if d != nil {
		release()
		return nil, d
	}
	return release, nil
}

// Waiting reports how many requests of peers wait for a slot.
func (l *Limiter) Waiting() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.waiting)
}

// WaitingIn reports how many requests made as members of one group wait
// for a slot. A member is told this number and not Waiting, which would
// tell it about the requests of other groups.
func (l *Limiter) WaitingIn(group string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, w := range l.waiting {
		if w.g.ID == group {
			n++
		}
	}
	return n
}

// giveLocked hands slots that are free now to waiting requests: fewest
// tokens today first. A request that still cannot run (another limit, or a
// model whose slots are in use) stays. The caller holds the lock.
func (l *Limiter) giveLocked() {
	if len(l.waiting) == 0 {
		return
	}
	order := slices.Clone(l.waiting)
	slices.SortFunc(order, func(a, b *waiter) int {
		if a.used != b.used {
			if a.used < b.used {
				return -1
			}
			return 1
		}
		if a.seq < b.seq {
			return -1
		}
		return 1
	})
	for _, w := range order {
		release, d := l.acquireLocked(w.g, w.peer, w.model, w.totalSlots, w.used, true)
		if d != nil {
			continue
		}
		l.waiting = slices.DeleteFunc(l.waiting, func(x *waiter) bool { return x == w })
		w.got <- release
	}
}

// acquireLocked is AcquireGroup with the lock held and the peer's tokens
// of today read. counted says that the request was counted for the
// peer's requests per minute when it began to wait.
func (l *Limiter) acquireLocked(g Group, peer, model string, totalSlots int, used int64, counted bool) (release func(), denied *Denied) {
	if l.paused {
		return nil, &Denied{Reason: Paused, Message: "sharing is paused on this node"}
	}
	if g.Paused {
		return nil, &Denied{Reason: Paused, Message: "sharing with this group is paused on this node"}
	}
	now := l.now()
	if left := l.refused[peer].Sub(now); left > 0 {
		return nil, &Denied{Reason: RateLimited, Message: fmt.Sprintf("a model's engine was stopped for its memory while a request of yours was running; this node takes your requests again in %d minutes", int((left+time.Minute-1)/time.Minute))}
	}
	key := g.ID + "\x00" + peer
	ps := l.peers[key]
	if ps == nil {
		ps = &peerState{}
		l.peers[key] = ps
	}
	cut := now.Add(-time.Minute)
	keep := ps.recent[:0]
	for _, t := range ps.recent {
		if t.After(cut) {
			keep = append(keep, t)
		}
	}
	ps.recent = keep
	if !counted && g.PerPeerRPM > 0 && len(ps.recent) >= g.PerPeerRPM {
		return nil, &Denied{Reason: RateLimited, Message: fmt.Sprintf("rate limit: %d requests per minute", g.PerPeerRPM)}
	}
	if g.PerPeerTokensPerDay > 0 && used >= g.PerPeerTokensPerDay {
		return nil, &Denied{Reason: QuotaExceeded, Message: fmt.Sprintf("daily quota of %d tokens is used up", g.PerPeerTokensPerDay)}
	}
	if g.PerPeerConcurrent > 0 && ps.active >= g.PerPeerConcurrent {
		return nil, &Denied{Reason: Busy, Message: fmt.Sprintf("concurrency limit: %d requests at once per peer", g.PerPeerConcurrent)}
	}
	if g.MaxConcurrent > 0 && l.groups[g.ID] >= g.MaxConcurrent {
		return nil, &Denied{Reason: Busy, Message: "all slots shared with this group are busy", Slots: true}
	}
	if l.cfg.MaxRemoteConcurrent > 0 && l.remoteTotal >= l.cfg.MaxRemoteConcurrent {
		return nil, &Denied{Reason: Busy, Message: "all slots shared with peers are busy", Slots: true}
	}
	s := l.slots(model)
	if s.remote >= l.remoteCap(totalSlots) || s.local+s.remote >= totalSlots {
		// With no slot for peers at all, waiting would not help.
		return nil, &Denied{Reason: Busy, Message: "no free slot for peers (the owner's slots are reserved)", Slots: l.remoteCap(totalSlots) > 0}
	}
	s.remote++
	l.remoteTotal++
	l.groups[g.ID]++
	ps.active++
	if !counted {
		ps.recent = append(ps.recent, now)
	}
	return l.releaser(func() {
		s.remote--
		l.remoteTotal--
		ps.active--
		if l.groups[g.ID]--; l.groups[g.ID] <= 0 {
			delete(l.groups, g.ID)
		}
		if ps.active == 0 && len(ps.recent) == 0 {
			delete(l.peers, key)
		}
	}), nil
}

// HoldPeer counts one more request of a peer in a group as running, for
// the peer's own limit of requests at once only: no slot is taken. The
// serving node calls it when a request's engine work has ended and its
// slot goes back while the answer is still being sent, so that a peer has
// no more answers on their way than requests it may run. The returned
// function must be called when the answer was sent.
func (l *Limiter) HoldPeer(group, peer string) (done func()) {
	key := group + "\x00" + peer
	l.mu.Lock()
	ps := l.peers[key]
	if ps == nil {
		ps = &peerState{}
		l.peers[key] = ps
	}
	ps.active++
	l.mu.Unlock()
	return l.releaser(func() {
		ps.active--
		if ps.active == 0 && len(ps.recent) == 0 && l.peers[key] == ps {
			delete(l.peers, key)
		}
	})
}

func (l *Limiter) releaser(f func()) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			f()
			l.giveLocked() // a slot is free: for a request that waits
			l.mu.Unlock()
		})
	}
}

// FreeRemote reports how many slots of a model a peer could take right now.
func (l *Limiter) FreeRemote(model string, totalSlots int) int {
	return l.FreeGroup(Group{}, model, totalSlots)
}

// GroupActive reports how many requests of a group are running.
func (l *Limiter) GroupActive(groupID string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.groups[groupID]
}

// FreeGroup reports how many slots of a model the members of a group could
// take right now.
func (l *Limiter) FreeGroup(g Group, model string, totalSlots int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.paused || g.Paused {
		return 0
	}
	s := l.slots(model)
	free := l.remoteCap(totalSlots) - s.remote
	if rest := totalSlots - s.local - s.remote; rest < free {
		free = rest
	}
	if l.cfg.MaxRemoteConcurrent > 0 {
		if rest := l.cfg.MaxRemoteConcurrent - l.remoteTotal; rest < free {
			free = rest
		}
	}
	if g.MaxConcurrent > 0 {
		if rest := g.MaxConcurrent - l.groups[g.ID]; rest < free {
			free = rest
		}
	}
	if free < 0 {
		free = 0
	}
	return free
}

// Active reports local and remote requests running on a model.
func (l *Limiter) Active(model string) (local, remote int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.slots(model)
	return s.local, s.remote
}
