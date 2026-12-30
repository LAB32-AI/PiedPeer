// Package router ranks the hosts that could serve a request.
//
// The formula is deliberately simple and is printed in debug logs:
//
//	score = 1000 (local engine only)
//	      + 100  if the host reports a free slot
//	      + 0.25 * min(tokens per second, 200)
//	      - 0.1  * min(round-trip ms, 1000)
//	      - 30   * failures in the last 5 minutes
//
// Every input except the round-trip time and the failure count is a claim
// made by the host itself, so the score is a preference, not a guarantee.
package router

import (
	"sort"
	"sync"
	"time"
)

type Candidate struct {
	Peer      string // "" means the local engine
	Group     string // the group the peer is asked in; "" for the local engine
	Name      string // display name
	FreeSlots int
	TPS       float64
	RTT       time.Duration
	Failures  int
	Score     float64
}

func Score(c Candidate) float64 {
	s := 0.0
	if c.Peer == "" {
		s += 1000
	}
	if c.FreeSlots > 0 {
		s += 100
	}
	tps := c.TPS
	if tps > 200 {
		tps = 200
	}
	if tps > 0 {
		s += 0.25 * tps
	}
	ms := float64(c.RTT.Milliseconds())
	if ms > 1000 {
		ms = 1000
	}
	s -= ms / 10 // same as 0.1*ms, but exact in floating point
	s -= 30 * float64(c.Failures)
	return s
}

// Rank scores the candidates and sorts them best first. Ties are broken by
// peer ID so the order is deterministic.
func Rank(cs []Candidate) []Candidate {
	for i := range cs {
		cs[i].Score = Score(cs[i])
	}
	sort.SliceStable(cs, func(i, j int) bool {
		if cs[i].Score != cs[j].Score {
			return cs[i].Score > cs[j].Score
		}
		return cs[i].Peer < cs[j].Peer
	})
	return cs
}

// Spread changes the order of ranked candidates so that many callers with
// the same candidates do not all start with the same member. Among the
// members with a free slot two are drawn at random, and the better of the
// two is asked first ("the power of two choices"): always taking the best
// by a figure that is a moment old sends every caller to the same member,
// which then answers "busy" to all but a few. The local engine stays
// first, and with fewer than three such members the order is kept.
func Spread(cs []Candidate, intn func(int) int) []Candidate {
	var free []int
	for i, c := range cs {
		if c.Peer != "" && c.FreeSlots > 0 {
			free = append(free, i)
		}
	}
	if len(free) < 3 {
		return cs
	}
	a := intn(len(free))
	b := intn(len(free) - 1)
	if b >= a {
		b++
	}
	pick := free[min(a, b)] // ranked: the lower index is the better one
	first := free[0]
	c := cs[pick]
	copy(cs[first+1:pick+1], cs[first:pick])
	cs[first] = c
	return cs
}

// Failures remembers recent failures per peer. It is local only.
type Failures struct {
	mu  sync.Mutex
	at  map[string][]time.Time
	Now func() time.Time
}

const failureWindow = 5 * time.Minute

func (f *Failures) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

func (f *Failures) Add(peer string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.at == nil {
		f.at = map[string][]time.Time{}
	}
	f.at[peer] = append(f.at[peer], f.now())
}

func (f *Failures) Count(peer string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	cut := f.now().Add(-failureWindow)
	keep := f.at[peer][:0]
	for _, t := range f.at[peer] {
		if t.After(cut) {
			keep = append(keep, t)
		}
	}
	if f.at != nil {
		f.at[peer] = keep
	}
	return len(keep)
}

// Prefer moves a member to the front of the members in a ranked list, if
// it is there, has a free slot and did not fail lately. The local engine
// stays first. It is for the member that answered the earlier turns of a
// conversation: an engine keeps what it computed for them (its prompt
// cache), so the next turn starts sooner there than anywhere else.
func Prefer(cs []Candidate, peer string) []Candidate {
	if peer == "" {
		return cs
	}
	first := -1
	for i, c := range cs {
		if c.Peer == "" {
			continue
		}
		if first < 0 {
			first = i
		}
		if c.Peer == peer {
			if c.FreeSlots <= 0 || c.Failures > 0 {
				return cs
			}
			copy(cs[first+1:i+1], cs[first:i])
			cs[first] = c
			return cs
		}
	}
	return cs
}

// Affinity remembers which member answered a conversation last. It is
// local, in memory only, and holds no text: a conversation is named by a
// hash.
type Affinity struct {
	mu  sync.Mutex
	m   map[[32]byte]affinity
	Now func() time.Time
}

type affinity struct {
	peer string
	at   time.Time
}

const (
	affinityFor = 30 * time.Minute
	affinityMax = 512
)

func (a *Affinity) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}

// Get returns the member that answered the conversation last, if that was
// within the last half hour.
func (a *Affinity) Get(key [32]byte) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	e, ok := a.m[key]
	if !ok || a.now().Sub(e.at) > affinityFor {
		delete(a.m, key)
		return ""
	}
	return e.peer
}

// Put records the member that answered a conversation.
func (a *Affinity) Put(key [32]byte, peer string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.m == nil {
		a.m = map[[32]byte]affinity{}
	}
	now := a.now()
	if _, ok := a.m[key]; !ok && len(a.m) >= affinityMax {
		// Make room: what is too old goes, and if nothing is, the oldest.
		var oldest [32]byte
		var oldestAt time.Time
		for k, e := range a.m {
			if now.Sub(e.at) > affinityFor {
				delete(a.m, k)
			} else if oldestAt.IsZero() || e.at.Before(oldestAt) {
				oldest, oldestAt = k, e.at
			}
		}
		if len(a.m) >= affinityMax {
			delete(a.m, oldest)
		}
	}
	a.m[key] = affinity{peer: peer, at: now}
}
