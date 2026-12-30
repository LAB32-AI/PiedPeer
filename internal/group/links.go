package group

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"sort"

	"github.com/libp2p/go-libp2p/core/peer"
)

// In a small group every member keeps a connection to every other one. That
// does not scale: 1,000 members would be half a million connections. So in
// a group above ConnectAll members each member keeps connections to a fixed
// few, its links, and reaches the others through them (rosters, room
// messages and what is known about models are passed on from link to link)
// or dials them when it has something for exactly them.
//
// The links follow from the roster alone, so both ends of a link agree on
// it without talking. Every member has a place on a ring: the first 64 bits
// of SHA-256(the value the owner wrote into its entry, group ID, peer ID);
// see placeOf. A member is linked to
//
//   - the three members before it and the three after it on the ring, and
//   - for each distance d = 1/2, 1/4, 1/8, ... of the ring: the member
//     nearest to its own place plus d,
//
// and to every member that is linked to it by these rules. With 1,000
// members that is about 26 links, and any member is a handful of links
// away from any other.
//
// The far links are places on the ring, not positions in a list, for a
// reason: when a member joins or leaves, only the links that pointed just
// past its place change. If they were counted in members ("the 64th after
// me"), every join would move most links of most members, and a group
// that is filling up would do nothing but reconnect.

// ConnectAll is the largest group in which every member is linked to every
// other one.
const ConnectAll = 32

// near is how many members before and after it on the ring a member is
// linked to.
const near = 3

// PlaceLen is the length of the value the owner writes into a member's
// roster entry for its place (Member.place).
const PlaceLen = 8

// placeOf is a member's place on the ring. chosen is the value the owner
// wrote into the member's entry when it added it, or empty for an entry
// written before owners did that.
//
// Without that value the place follows from two IDs that are known before
// the member joins: whoever makes keys until one hashes where it wants
// chooses its place, and with a dozen such keys it was every link of a
// member it picked (docs/SECURITY-REVIEW.md, S9). The owner's value is
// random and new for every entry, and a joiner sees it only in the roster
// that already has it as a member: a new key gets a new value, so making
// keys no longer chooses a place.
func placeOf(groupID string, id peer.ID, chosen []byte) uint64 {
	var h [sha256.Size]byte
	if len(chosen) == 0 {
		h = sha256.Sum256([]byte(groupID + "\n" + string(id)))
	} else {
		// The value first: it has a fixed length (verifyRoster), so no
		// two members' inputs can be the same bytes.
		h = sha256.Sum256([]byte(string(chosen) + groupID + "\n" + string(id)))
	}
	return binary.BigEndian.Uint64(h[:8])
}

// newPlace is the value the owner writes into a new member's entry.
func newPlace() ([]byte, error) {
	b := make([]byte, PlaceLen)
	_, err := rand.Read(b)
	return b, err
}

func (g *Group) setRing() {
	g.ring = g.ring[:0]
	g.place = g.place[:0]
	keys := make(map[peer.ID]uint64, len(g.member))
	for _, m := range g.roster.GetMembers() {
		// As set reads the roster: of two entries for one member the
		// last counts.
		if id, ok := g.byText[m.PeerId]; ok {
			keys[id] = placeOf(g.id, id, m.Place)
		}
	}
	for id := range g.member {
		g.ring = append(g.ring, id)
	}
	sort.Slice(g.ring, func(i, j int) bool {
		a, b := g.ring[i], g.ring[j]
		if keys[a] != keys[b] {
			return keys[a] < keys[b]
		}
		return a < b
	})
	g.linkMu.Lock()
	g.linkSet = nil
	g.linkMu.Unlock()
	g.at = make(map[peer.ID]int, len(g.ring))
	for i, id := range g.ring {
		g.at[id] = i
		g.place = append(g.place, keys[id])
	}
}

// from returns the index of the first member at or after a place on the
// ring, going round at the end.
func (g *Group) from(place uint64) int {
	i := sort.Search(len(g.place), func(i int) bool { return g.place[i] >= place })
	if i == len(g.place) {
		return 0
	}
	return i
}

// reach returns the part of the ring that is nearer to member i than to
// its neighbours on either side: from lo to hi, both included, going round.
// A far link that points into it is a link to member i.
func (g *Group) reach(i int) (lo, hi uint64) {
	n := len(g.ring)
	me := g.place[i]
	prev, next := g.place[((i-1)%n+n)%n], g.place[(i+1)%n]
	return me - (me-prev)/2, me + (next-me)/2 - 1 + (next-me)%2
}

// farBits is how many far links a member of a ring of n has: distances
// 1/2, 1/4, ... down to about the average gap between members.
func farBits(n int) int {
	b := 0
	for m := 1; m < n; m *= 2 {
		b++
	}
	return min(b, 62)
}

// linksOf returns the indexes of the members that member i is linked to.
// The caller holds the lock and the ring is larger than connectAll.
func (g *Group) linksOf(i int) map[int]bool {
	// Mostly one member is asked about: this node itself.
	g.linkMu.Lock()
	if g.linkSet != nil && g.linkOf == i {
		defer g.linkMu.Unlock()
		return g.linkSet
	}
	g.linkMu.Unlock()
	n := len(g.ring)
	out := map[int]bool{}
	for s := 1; s <= near; s++ {
		out[(i+s)%n] = true
		out[((i-s)%n+n)%n] = true
	}
	me := g.place[i]
	lo, hi := g.reach(i)
	for k := 1; k <= farBits(n); k++ {
		d := uint64(1) << (64 - k)
		// Whom this member points to: the member nearest to its own
		// place plus d.
		t := me + d
		j := g.from(t)
		if l, h := g.reach(j); h-l < t-l { // not in j's part: it is the one before
			j = ((j-1)%n + n) % n
		}
		out[j] = true
		// Who points to this member: those whose place plus d falls
		// into this member's part of the ring.
		from, to := lo-d, hi-d
		for c, j := 0, g.from(from); c < n; c, j = c+1, (j+1)%n {
			if to-from < g.place[j]-from {
				break
			}
			out[j] = true
		}
	}
	delete(out, i)
	g.linkMu.Lock()
	g.linkOf, g.linkSet = i, out
	g.linkMu.Unlock()
	return out
}

// Links returns the members p keeps a connection to, in a group where all
// members connect to each other up to connectAll members (0: ConnectAll).
// It is empty if p is not a member.
func (g *Group) Links(p peer.ID, connectAll int) []peer.ID {
	if connectAll <= 0 {
		connectAll = ConnectAll
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	i, ok := g.at[p]
	if !ok {
		return nil
	}
	n := len(g.ring)
	if n <= connectAll {
		out := make([]peer.ID, 0, n-1)
		for _, id := range g.ring {
			if id != p {
				out = append(out, id)
			}
		}
		return out
	}
	idx := g.linksOf(i)
	out := make([]peer.ID, 0, len(idx))
	for j := range idx {
		out = append(out, g.ring[j])
	}
	return out
}

// Linked reports whether two members keep a connection to each other.
func (g *Group) Linked(a, b peer.ID, connectAll int) bool {
	if connectAll <= 0 {
		connectAll = ConnectAll
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	i, ok1 := g.at[a]
	j, ok2 := g.at[b]
	if !ok1 || !ok2 || a == b {
		return false
	}
	if len(g.ring) <= connectAll {
		return true
	}
	return g.linksOf(i)[j]
}

// After returns up to max members that follow p on the ring, nearest
// first, skipping the first skip of them. A member whose links are mostly
// offline connects to these in their place.
func (g *Group) After(p peer.ID, skip, max int) []peer.ID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	i, ok := g.at[p]
	if !ok {
		return nil
	}
	n := len(g.ring)
	var out []peer.ID
	for s := 1 + skip; s < n && len(out) < max; s++ {
		out = append(out, g.ring[(i+s)%n])
	}
	return out
}
