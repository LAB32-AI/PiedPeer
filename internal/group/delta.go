package group

import (
	"errors"

	"google.golang.org/protobuf/encoding/protowire"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Roster changes (ADR 0010). A roster names every member: 150 kB with
// 1,000 of them. Every join and every removal makes a new one, and each
// member fetched it whole from a link, often from several links at once.
// While 1,000 simulated nodes joined, passing rosters on was most of what
// the nodes did (docs/PERF-REVIEW.md, section 10, 2026-12-28).
//
// A member that says which version it holds is now sent what changed since:
// the new entries, the IDs that are gone, the few bytes around the member
// entries, and the owner's signature of the new roster. It puts the new
// roster's bytes together and checks them exactly as a roster that arrived
// whole (verifyRoster). Nothing in a delta is trusted: a wrong one gives
// bytes the owner's signature does not fit, and the member then asks for
// the whole roster.

const (
	rosterGroupField   = 1 // Roster.group_id
	rosterMembersField = 4 // Roster.members
	rosterRelaysField  = 6 // Roster.relays
	memberIDField      = 1 // Member.peer_id
	memberAddrsField   = 3 // Member.addrs
	listGroupField     = 1 // MemberList.group_id
	syncDeltaField     = 6 // RosterSync.delta
	deltaRemovedField  = 4 // RosterDelta.removed
	deltaAddedField    = 5 // RosterDelta.added
	listMembersField   = 3 // MemberList.member_ids
	// maxGone is how many removals a node remembers for making deltas.
	// With more, a member that is far behind gets the whole roster.
	maxGone = 256
)

// ErrDeltaStale: the delta was made for another version than the one held
// here. Usual when several links send one at the same moment: the first
// is taken, and the others no longer fit.
var ErrDeltaStale = errors.New("delta: not for the roster held here")

// gone is a member that left the roster, and the version this node held
// when it saw that.
type gone struct {
	id string
	at uint64
}

// pieces is a serialized Roster or MemberList cut into the bytes before
// its repeated member field, each entry of it (without tag and length),
// and the bytes after.
type pieces struct {
	head, tail []byte
	entries    [][]byte
}

// cut splits a serialized message at one repeated bytes field. It fails
// if the entries of that field do not stand together.
func cut(raw []byte, field protowire.Number) (*pieces, error) {
	p := &pieces{}
	first, last := -1, -1
	for off := 0; off < len(raw); {
		num, typ, n := protowire.ConsumeTag(raw[off:])
		if n < 0 {
			return nil, errors.New("delta: bad field tag")
		}
		m := protowire.ConsumeFieldValue(num, typ, raw[off+n:])
		if m < 0 {
			return nil, errors.New("delta: bad field value")
		}
		if num == field {
			if typ != protowire.BytesType || last >= 0 && off != last {
				return nil, errors.New("delta: member entries are not together")
			}
			v, _ := protowire.ConsumeBytes(raw[off+n:])
			p.entries = append(p.entries, v)
			if first < 0 {
				first = off
			}
			last = off + n + m
		}
		off += n + m
	}
	if first < 0 {
		return nil, errors.New("delta: no members")
	}
	p.head, p.tail = raw[:first], raw[last:]
	return p, nil
}

// join is the reverse of cut.
func (p *pieces) join(field protowire.Number, max int) ([]byte, error) {
	size := len(p.head) + len(p.tail)
	for _, e := range p.entries {
		size += len(e) + 6
	}
	if size > max+6*len(p.entries) {
		return nil, errors.New("delta: result too large")
	}
	out := make([]byte, 0, size)
	out = append(out, p.head...)
	for _, e := range p.entries {
		out = protowire.AppendTag(out, field, protowire.BytesType)
		out = protowire.AppendBytes(out, e)
	}
	out = append(out, p.tail...)
	if len(out) > max {
		return nil, errors.New("delta: result too large")
	}
	return out, nil
}

// track notes, for making deltas later, what changed from the roster held
// before to the one just set. The caller holds the lock.
func (g *Group) track(old map[string]bool, sameGroup bool, r *pb.Roster) {
	g.cutRoster, g.cutList = nil, nil
	if r == nil || !sameGroup || g.since == nil {
		// Nothing is known about earlier versions.
		g.since, g.gone = map[string]uint64{}, nil
		if r != nil {
			g.floor = r.Version
		}
		return
	}
	now := map[string]bool{}
	for _, m := range r.Members {
		now[m.PeerId] = true
		if !old[m.PeerId] {
			g.since[m.PeerId] = r.Version
		}
	}
	for id := range old {
		if !now[id] {
			delete(g.since, id)
			g.gone = append(g.gone, gone{id, r.Version})
		}
	}
	if over := len(g.gone) - maxGone; over > 0 {
		// A member that holds a version older than a forgotten removal
		// cannot be told of it.
		g.floor = max(g.floor, g.gone[over-1].at)
		g.gone = append([]gone(nil), g.gone[over:]...)
	}
}

// DeltaFrom returns what a member that holds version from needs to make
// this node's roster, or nil if this node cannot say.
//
// What was added since is read from the roster itself where the owner
// wrote it down (Member.since, Roster.changes_from), so that a member that
// has just joined can tell its links; otherwise from what this node saw.
// What was removed is known only to a node that followed the group since;
// the roster says at which version the last removal was.
func (g *Group) DeltaFrom(from uint64) *pb.RosterDelta {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.roster == nil || g.signed == nil || g.since == nil || from == 0 || from > g.roster.Version {
		return nil
	}
	written := g.roster.ChangesFrom > 0 && from >= g.roster.ChangesFrom
	followed := from >= g.floor
	if !followed && !(written && from >= g.roster.LastRemoval) {
		return nil
	}
	if g.cutRoster == nil || g.cutOf != g.signed.MemberList {
		// Checked once per roster: cut and joined again it must be the
		// same bytes, or no delta is made from it.
		c, err := cut(g.signed.Roster, rosterMembersField)
		if err != nil || len(c.entries) != len(g.roster.Members) {
			return nil
		}
		g.cutRoster = c
		g.cutList, g.cutOf = nil, g.signed.MemberList
		if ml := g.signed.MemberList; ml != nil {
			if c, err := cut(ml.List, listMembersField); err == nil && len(c.entries) == len(g.roster.Members) {
				g.cutList = c
			}
		}
	}
	d := &pb.RosterDelta{FromVersion: from, Head: g.cutRoster.head, Tail: g.cutRoster.tail, Signature: g.signed.Signature}
	for i, m := range g.roster.Members {
		since := m.Since
		if since == 0 {
			since = g.since[m.PeerId]
		}
		if since > from {
			d.Added = append(d.Added, g.cutRoster.entries[i])
		}
	}
	if len(d.Added) >= len(g.roster.Members) {
		return nil // nothing to keep: the whole roster is no larger
	}
	if followed {
		for _, x := range g.gone {
			if x.at > from {
				d.Removed = append(d.Removed, x.id)
			}
		}
	}
	if g.cutList != nil {
		d.ListHead, d.ListTail, d.ListSignature = g.cutList.head, g.cutList.tail, g.signed.MemberList.Signature
	}
	return d
}

// CheckSync walks a serialized RosterSync as it came from a peer, before
// it is decoded: a delta in it may name at most MaxMembers removed members
// and bring at most MaxMembers entries. FromDelta checks the same numbers,
// but only once the message is decoded, and two megabytes of empty
// entries are a million objects by then (132 MB were measured).
func CheckSync(raw []byte) error {
	_, _, err := countSync(raw)
	return err
}

// countSync is CheckSync; it also returns what it counted. The entries are
// counted over the whole message, not for each "delta" field by itself: a
// field that holds one message may be given several times, and decoding
// then joins the lists of all of them (255 parts of 4,096 entries passed
// a count for each part and became a delta of a million entries: finding
// docs/SECURITY-REVIEW.md, R2-GROUP-1).
func countSync(raw []byte) (added, removed int, err error) {
	err = scanFields(raw, func(num protowire.Number, v []byte) error {
		if num != syncDeltaField {
			return nil
		}
		return scanFields(v, func(num protowire.Number, _ []byte) error {
			switch num {
			case deltaAddedField:
				added++
			case deltaRemovedField:
				removed++
			}
			if added > MaxMembers || removed > MaxMembers {
				return errors.New("delta: too many entries")
			}
			return nil
		})
	})
	return added, removed, err
}

// memberID returns the peer ID of a serialized Member: the last one, as
// decoding takes it.
func memberID(raw []byte) (id string, err error) {
	err = scanFields(raw, func(num protowire.Number, v []byte) error {
		if num == memberIDField {
			if len(v) > 128 {
				return errors.New("peer id too long")
			}
			id = string(v)
		}
		return nil
	})
	return id, err
}

// FromDelta puts a roster together from the one this node holds and a
// delta a member sent. The result is untrusted and unchecked: it goes
// through Set.Apply like a roster that arrived whole.
func (g *Group) FromDelta(d *pb.RosterDelta) (*pb.SignedRoster, error) {
	if d == nil || len(d.Added) > MaxMembers || len(d.Removed) > MaxMembers ||
		len(d.Head)+len(d.Tail) > MaxRosterBytes || len(d.ListHead)+len(d.ListTail) > 1024 {
		return nil, errors.New("delta: missing or too large")
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.roster == nil || g.signed == nil || g.roster.Version != d.FromVersion {
		return nil, ErrDeltaStale
	}
	have, err := cut(g.signed.Roster, rosterMembersField)
	if err != nil || len(have.entries) != len(g.roster.Members) {
		return nil, errors.New("delta: the roster held here cannot be cut")
	}
	removed := make(map[string]bool, len(d.Removed))
	for _, id := range d.Removed {
		removed[id] = true
	}
	next := &pieces{head: d.Head, tail: d.Tail}
	list := &pieces{head: d.ListHead, tail: d.ListTail}
	kept := make(map[string]bool, len(have.entries)+len(d.Added))
	for i, m := range g.roster.Members {
		if !removed[m.PeerId] {
			kept[m.PeerId] = true
			next.entries = append(next.entries, have.entries[i])
			list.entries = append(list.entries, []byte(m.PeerId))
		}
	}
	for _, raw := range d.Added {
		// The peer ID is read from the entry as it came. The entry is not
		// decoded here: one entry may be as long as the whole delta, and
		// filled with empty addresses it is 43 times as large decoded
		// (measured). The roster put together is counted by verifyRoster
		// before it is decoded.
		id, err := memberID(raw)
		if err != nil {
			return nil, errors.New("delta: bad member entry")
		}
		if kept[id] {
			continue // the sender could not know that it is here already
		}
		kept[id] = true
		next.entries = append(next.entries, raw)
		list.entries = append(list.entries, []byte(id))
	}
	if len(next.entries) == 0 || len(next.entries) > MaxMembers {
		return nil, errors.New("delta: member count out of range")
	}
	sr := &pb.SignedRoster{Signature: d.Signature}
	if sr.Roster, err = next.join(rosterMembersField, MaxRosterBytes); err != nil {
		return nil, err
	}
	if len(d.ListSignature) > 0 {
		raw, err := list.join(listMembersField, MaxMemberListBytes)
		if err != nil {
			return nil, err
		}
		sr.MemberList = &pb.SignedMemberList{List: raw, Signature: d.ListSignature}
	}
	return sr, nil
}
