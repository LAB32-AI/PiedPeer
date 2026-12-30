// Package group implements private groups: a signed member list (roster),
// invites, and removal.
//
// A group's ID names its owner: "<owner peer ID>.<16 hex characters>", or
// for groups made by older builds the owner's peer ID alone. A node can be
// in several groups at once (Set); each is a Group. Only the owner can
// change the roster. Every change produces a new roster with a higher version, signed by
// the owner; members accept only a valid roster that is newer than theirs.
package group

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

const (
	rosterDomain     = app.Name + "/roster/v1\n"
	inviteDomain     = app.Name + "/invite/v1\n"
	memberListDomain = app.Name + "/member-list/v1\n"
	tokenPrefix      = "inv1."
	// Entries kept per group (store.GroupKey).
	kvRoster = "roster"
	// kvMaxVersion is the highest roster version this node signed for the
	// group as its owner, so a version number is never used twice.
	kvMaxVersion = "max_version"
	// kvRemoved lists peers the owner removed; they cannot rejoin with an invite.
	kvRemoved = "removed"
	// kvMemberInvites records which invite each member joined with.
	kvMemberInvites = "member_invites"
	// kvMemberInvite + a member's ID: the invite that member joined with.
	kvMemberInvite = "member_invite/"

	// MaxGroups is how many groups one node can be in, owned and joined.
	MaxGroups = 16

	// kvClosing holds, on the owner's computer, the state of a group that
	// was closed and whose members and relays are still being told.
	kvClosing = "closing"

	// MemberListValid is how long a relay takes and keeps a member list
	// after the owner signed it. The owner signs a fresh one when the
	// current one is older than memberListRenew.
	MemberListValid = 30 * 24 * time.Hour
	memberListRenew = 7 * 24 * time.Hour
	// MemberListMaxValid is the furthest ahead a list may expire for a
	// relay to take it (a closing list lasts a little longer than others).
	MemberListMaxValid = 40 * 24 * time.Hour
	// memberListSkew is how far a relay's clock may differ from the owner's.
	memberListSkew = 10 * time.Minute
	// CloseTellFor is how long the owner of a closed group goes on trying
	// to tell members that were not reachable.
	CloseTellFor = 7 * 24 * time.Hour
	// CloseKeepFor is how long the closing list lasts at relays, and the
	// longest the owner keeps trying to hand it to a relay. It is longer
	// than MemberListValid, so every list signed before has expired by then.
	CloseKeepFor = 31 * 24 * time.Hour

	// MaxMembers is the most members a group can have. Groups of 1,000
	// were run in a simulation (docs/SIMULATION.md); nothing larger was.
	MaxMembers     = 4096
	MaxRosterBytes = 2 << 20
	MaxTokenLen    = 4096
)

type Group struct {
	self *identity.Identity
	st   *store.Store
	id   string // fixed for the life of the object; "" for a group that does not exist

	mu     sync.RWMutex
	roster *pb.Roster
	signed *pb.SignedRoster
	member map[peer.ID]bool
	byText map[string]peer.ID // the members by their ID as the roster writes it
	names  map[peer.ID]string
	addrs  map[peer.ID][]string
	// ring is every member in the group's fixed order (see links.go), and
	// at is each member's place in it.
	ring        []peer.ID
	place       []uint64                    // of ring[i], rising
	openInvites atomic.Pointer[openInvites] // see HasOpenInvites
	invitesGen  atomic.Int64
	// removedAt is when a roster last arrived in which a member was gone.
	removedAt time.Time
	at        map[peer.ID]int
	// The links of the member last asked about; nobody changes the set.
	linkMu  sync.Mutex
	linkOf  int
	linkSet map[int]bool
	// departed holds peers that left the roster and have not been told
	// yet, each with the version of the roster in which this node saw it
	// gone. It is filled inside set, under the lock, so no change can be
	// missed however quickly roster changes follow each other.
	//
	// removedSR is the one roster such a peer may still be sent: the last
	// one this node took in which members were gone and none was new, so
	// that it names nobody who joined after the peer was removed. It goes
	// only to the peers that left in that very version (removedV). One
	// roster is kept for a group, at most MaxRosterBytes; a peer that
	// left in another version is sent nothing. Neither survives a restart.
	departed  map[peer.ID]uint64
	removedSR *pb.SignedRoster
	removedV  uint64
	// For roster deltas (delta.go): the version from which this node
	// followed the group, the version at which each member that joined
	// since was first seen, the members seen to leave, and the roster and
	// its list for relays cut into entries.
	floor              uint64
	since              map[string]uint64
	gone               []gone
	cutRoster, cutList *pieces
	cutOf              *pb.SignedMemberList // the list cutList was made from
	listExp            atomic.Pointer[listExp]
	// closing is set on the owner's computer after it closed the group.
	closing  *closingState
	closedSR *pb.SignedRoster // the closed roster, decoded from closing

	// OnChange is called (without locks held) after the roster changed.
	OnChange func()
}

func (g *Group) set(r *pb.Roster, sr *pb.SignedRoster) {
	old := g.member
	// "Departed" only means something within one group. If the group ended
	// or changed, forget it: otherwise a peer removed from an old group
	// would later be sent the roster of a new one.
	sameGroup := g.roster != nil && r != nil && g.roster.GroupId == r.GroupId
	if !sameGroup {
		old = nil
		g.departed = nil
		g.removedSR, g.removedV = nil, 0
	}
	before := map[string]bool{}
	if sameGroup {
		for _, m := range g.roster.Members {
			before[m.PeerId] = true
		}
	}
	g.track(before, sameGroup, r)
	g.roster, g.signed = r, sr
	g.member = map[peer.ID]bool{}
	g.names = map[peer.ID]string{}
	g.addrs = map[peer.ID][]string{}
	g.byText = map[string]peer.ID{}
	if r != nil {
		for _, m := range r.Members {
			if id, err := decodeID(m.PeerId); err == nil {
				g.byText[m.PeerId] = id
				g.member[id] = true
				g.names[id] = m.Name
				g.addrs[id] = m.Addrs
			}
		}
	}
	g.setRing()
	if g.departed == nil {
		g.departed = map[peer.ID]uint64{}
	}
	left := false
	for id := range old {
		if !g.member[id] {
			g.removedAt = time.Now()
		}
		if !g.member[id] && id != g.self.ID {
			g.departed[id] = r.Version
			left = true
		}
	}
	nobodyNew := true
	for id := range g.member {
		delete(g.departed, id)
		nobodyNew = nobodyNew && old[id]
	}
	// The owner removes one member in one version, and a member that
	// follows the group sees just that. A member that was behind may see
	// in one step a removal and the members that joined after it: that
	// roster is not for the removed peer.
	if left && nobodyNew {
		g.removedSR, g.removedV = sr, r.Version
	}
}

// RemovedLately reports whether a member left the roster within d. Such a
// roster is passed on without delay; one that only adds members can wait.
func (g *Group) RemovedLately(d time.Duration) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return !g.removedAt.IsZero() && time.Since(g.removedAt) < d
}

// TakeDeparted reports whether a peer left the roster and has not been
// notified yet, and marks it as notified. It returns the roster to send
// to it: the one in which it was removed. That is nil when this node no
// longer has it (it keeps one for a group, see removedSR) or never had it
// as such (it saw the removal together with members that joined later).
// The current roster is never the answer: it names everybody who joined
// since, and a removed member must not learn them.
func (g *Group) TakeDeparted(p peer.ID) (sr *pb.SignedRoster, was bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	v, was := g.departed[p]
	if !was {
		return nil, false
	}
	delete(g.departed, p)
	if v == g.removedV {
		sr = g.removedSR
	}
	return sr, true
}

// Departed reports whether a peer left the roster and has not been
// notified yet, without marking it.
func (g *Group) Departed(p peer.ID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, was := g.departed[p]
	return was
}

// verifyRoster checks the owner's signature and basic shape.
//
// The bytes are a peer's. Nothing of them is decoded into objects, and no
// signature is checked, before the bytes were walked: the group must be one
// the caller expects (expect; nil for a roster from this node's own
// database), and the entries that cost more memory decoded than on the
// wire are counted. Two megabytes of empty member entries nobody signed
// became a million objects otherwise (docs/SECURITY-REVIEW.md, S3). The
// signature alone does not stop that: the owner's key is named by the
// group ID in the same bytes, so anyone can sign a roster of a group it
// made up.
func verifyRoster(sr *pb.SignedRoster, expect func(groupID string) bool) (*pb.Roster, error) {
	if sr == nil || len(sr.Roster) == 0 || len(sr.Roster) > MaxRosterBytes {
		return nil, errors.New("roster missing or too large")
	}
	groupID, members, err := scanRoster(sr.Roster)
	if err != nil {
		return nil, err
	}
	if expect != nil && !expect(groupID) {
		return nil, errors.New("roster of a group that is not expected here")
	}
	if members == 0 || members > MaxMembers {
		return nil, errors.New("member count out of range")
	}
	owner, err := OwnerOf(groupID)
	if err != nil {
		return nil, fmt.Errorf("bad group id: %w", err)
	}
	if err := identity.Verify(owner, rosterDomain, sr.Roster, sr.Signature); err != nil {
		return nil, err
	}
	var r pb.Roster
	if err := proto.Unmarshal(sr.Roster, &r); err != nil {
		return nil, err
	}
	if r.GroupId != groupID {
		return nil, errors.New("roster: group id read two ways")
	}
	if len(r.Members) == 0 || len(r.Members) > MaxMembers {
		return nil, errors.New("member count out of range")
	}
	hasOwner := false
	ownerText := owner.String()
	for _, m := range r.Members {
		if _, err := decodeID(m.PeerId); err != nil {
			return nil, fmt.Errorf("bad member id: %w", err)
		}
		if n := len(m.Place); n != 0 && n != PlaceLen {
			return nil, errors.New("roster: a member's place value has the wrong length")
		}
		hasOwner = hasOwner || m.PeerId == ownerText
	}
	if !hasOwner {
		return nil, errors.New("roster does not contain the owner")
	}
	if _, err := ParseRelays(r.Relays); err != nil {
		return nil, err
	}
	// The list for relays sits outside the roster's signature. Whoever
	// passed this roster on could have changed it, so keep it only if it is
	// the owner's and matches this roster.
	if ml, err := verifyMemberList(sr.MemberList, r.GroupId); err != nil || ml.GroupId != r.GroupId || ml.Version != r.Version {
		sr.MemberList = nil
	} else {
		// Keep only the two verified fields. Anything else a sender packed
		// into the wrapper (unknown fields) is dropped, so it is neither
		// stored nor passed on to relays.
		sr.MemberList = &pb.SignedMemberList{List: sr.MemberList.List, Signature: sr.MemberList.Signature}
	}
	sr.ProtoReflect().SetUnknown(nil)
	return &r, nil
}

// maxRosterAddrs bounds the member addresses of a whole roster. The owner
// writes one address for each member that joins and its own listen
// addresses for itself, so an honest roster has at most MaxMembers of them
// and the owner's few. There was no limit before; this one is twice
// MaxMembers, which no honest roster comes near, and it keeps what a
// roster of 2 MiB can become when decoded to 8,192 strings instead of a
// million. One member's entry has no limit of its own: its other content
// takes no more memory decoded than on the wire.
const maxRosterAddrs = 2 * MaxMembers

// scanRoster walks the fields of a serialized Roster without decoding
// them. It returns the group ID (the last one, as decoding takes it) and
// the number of member entries, and fails if the roster has more relay
// addresses than ParseRelays takes or more member addresses than
// maxRosterAddrs.
func scanRoster(raw []byte) (groupID string, members int, err error) {
	relays, addrs := 0, 0
	err = scanFields(raw, func(num protowire.Number, v []byte) error {
		switch num {
		case rosterGroupField:
			if len(v) > 128 {
				return errors.New("roster: group id too long")
			}
			groupID = string(v)
		case rosterMembersField:
			members++
			return scanFields(v, func(num protowire.Number, _ []byte) error {
				if num == memberAddrsField {
					if addrs++; addrs > maxRosterAddrs {
						return errors.New("roster: too many member addresses")
					}
				}
				return nil
			})
		case rosterRelaysField:
			if relays++; relays > MaxRelayAddrs {
				return fmt.Errorf("too many relay addresses (at most %d)", MaxRelayAddrs)
			}
		}
		return nil
	})
	return groupID, members, err
}

// scanFields calls f for every length-delimited field of a serialized
// message, in order. Nothing is decoded or copied.
func scanFields(raw []byte, f func(num protowire.Number, v []byte) error) error {
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return errors.New("bad field tag")
		}
		m := protowire.ConsumeFieldValue(num, typ, raw[n:])
		if m < 0 {
			return errors.New("bad field value")
		}
		if typ == protowire.BytesType {
			v, _ := protowire.ConsumeBytes(raw[n:])
			if err := f(num, v); err != nil {
				return err
			}
		}
		raw = raw[n+m:]
	}
	return nil
}

// MaxMemberListBytes bounds the list shown to relays.
const MaxMemberListBytes = 512 << 10

// VerifyMemberList checks an untrusted signed member list: size, the group
// owner's signature and shape. It says nothing about whether it is current.
func VerifyMemberList(sml *pb.SignedMemberList) (*pb.MemberList, error) {
	return verifyMemberList(sml, "")
}

// verifyMemberList is VerifyMemberList; with expectGroup, a list of
// another group is refused before its signature is looked at. As with a
// roster, the names are counted before anything is decoded: the list sits
// outside the roster's signature, so whoever passes a roster on can put
// any bytes there.
func verifyMemberList(sml *pb.SignedMemberList, expectGroup string) (*pb.MemberList, error) {
	if sml == nil || len(sml.List) == 0 || len(sml.List) > MaxMemberListBytes || len(sml.Signature) != 64 {
		return nil, errors.New("member list missing, too large or badly signed")
	}
	groupID, names, err := scanList(sml.List)
	if err != nil {
		return nil, err
	}
	if expectGroup != "" && groupID != expectGroup {
		return nil, errors.New("member list of another group")
	}
	if names == 0 || names > MaxMembers {
		return nil, errors.New("member count out of range")
	}
	var ml pb.MemberList
	if err := proto.Unmarshal(sml.List, &ml); err != nil {
		return nil, err
	}
	owner, err := OwnerOf(ml.GroupId)
	if err != nil {
		return nil, fmt.Errorf("bad group id: %w", err)
	}
	if err := identity.Verify(owner, memberListDomain, sml.List, sml.Signature); err != nil {
		return nil, err
	}
	if len(ml.MemberIds) == 0 || len(ml.MemberIds) > MaxMembers {
		return nil, errors.New("member count out of range")
	}
	// The owner is always a member, as in a roster. A list with one name
	// is therefore the owner alone: a group without members, or a closed one.
	if !slices.Contains(ml.MemberIds, owner.String()) {
		return nil, errors.New("member list does not name the group's owner")
	}
	return &ml, nil
}

// scanList walks the fields of a serialized MemberList without decoding
// them. It returns the group ID (the last one, as decoding takes it) and
// the number of names.
func scanList(raw []byte) (groupID string, names int, err error) {
	err = scanFields(raw, func(num protowire.Number, v []byte) error {
		switch num {
		case listGroupField:
			if len(v) > 128 {
				return errors.New("member list: group id too long")
			}
			groupID = string(v)
		case listMembersField:
			names++
		}
		return nil
	})
	return groupID, names, err
}

// ErrMemberListAhead is MemberListCurrent's answer for a list that says it
// was signed later than now.
var ErrMemberListAhead = errors.New("member list was signed ahead of this relay's clock: check the clock of the group owner's computer")

// MemberListCurrent checks a verified list against the clock: a relay takes
// and keeps a list only while this passes.
//
// A list that says it was signed later than now (beyond memberListSkew)
// is not taken: the owner's clock is ahead, and such a list would outlast
// the lists signed after the clock is set right (R2-RELAY-2). The owner
// is told so by the relay and sees it in the log.
func MemberListCurrent(ml *pb.MemberList, now time.Time) error {
	switch exp := time.Unix(ml.ExpiresUnix, 0); {
	case ml.ExpiresUnix <= 0:
		return errors.New("member list has no expiry time")
	case time.Unix(ml.IssuedUnix, 0).After(now.Add(memberListSkew)):
		return ErrMemberListAhead
	case now.After(exp.Add(memberListSkew)):
		return errors.New("member list has expired")
	case exp.After(now.Add(MemberListMaxValid + memberListSkew)):
		return errors.New("member list expires too far ahead")
	}
	return nil
}

// listExpiry is the expiry time of a signed list, or -1 without one.
func listExpiry(sml *pb.SignedMemberList) int64 {
	var ml pb.MemberList
	if sml == nil || proto.Unmarshal(sml.List, &ml) != nil {
		return -1
	}
	return ml.ExpiresUnix
}

// expiryOf is listExpiry of the list this group holds, decoded once per
// list: both sides of every roster exchange ask for it (Stamp), and a
// list of 1,000 members is 52 kB to decode (docs/PERF-REVIEW.md F9).
func (g *Group) expiryOf(sml *pb.SignedMemberList) int64 {
	if c := g.listExp.Load(); c != nil && c.of == sml {
		return c.exp
	}
	exp := listExpiry(sml)
	g.listExp.Store(&listExp{of: sml, exp: exp})
	return exp
}

type listExp struct {
	of  *pb.SignedMemberList
	exp int64
}

// signList signs a member list as the group's owner.
func (g *Group) signList(version uint64, ids []string, valid time.Duration) (*pb.SignedMemberList, error) {
	now := time.Now()
	raw, err := proto.Marshal(&pb.MemberList{GroupId: g.id, Version: version, MemberIds: ids,
		IssuedUnix: now.Unix(), ExpiresUnix: now.Add(valid).Unix()})
	if err != nil {
		return nil, err
	}
	sig, err := g.self.Sign(memberListDomain, raw)
	if err != nil {
		return nil, err
	}
	return &pb.SignedMemberList{List: raw, Signature: sig}, nil
}

// RefreshMemberList signs, on the owner's computer, a fresh list for
// relays when the current one is missing or older than a week. The roster
// itself does not change. It reports whether a new list was made; members
// and relays then get it (OnChange).
func (g *Group) RefreshMemberList() bool {
	g.mu.RLock()
	fresh := time.Until(time.Unix(listExpiry(g.signed.GetMemberList()), 0)) > MemberListValid-memberListRenew
	g.mu.RUnlock()
	return !fresh && g.SignMemberList(MemberListValid)
}

// SignMemberList signs, on the owner's computer, a new list for relays of
// the current roster that lasts for the given time.
func (g *Group) SignMemberList(valid time.Duration) bool {
	g.mu.Lock()
	if g.roster == nil || g.signed == nil || g.closing != nil || !ownedBy(g.id, g.self.ID) {
		g.mu.Unlock()
		return false
	}
	var ids []string
	for _, m := range g.roster.Members {
		ids = append(ids, m.PeerId)
	}
	sml, err := g.signList(g.roster.Version, ids, valid)
	if err != nil {
		g.mu.Unlock()
		return false
	}
	sr := &pb.SignedRoster{Roster: g.signed.Roster, Signature: g.signed.Signature, MemberList: sml}
	raw, err := proto.Marshal(sr)
	if err != nil || g.st.PutKV(store.GroupKey(g.id, kvRoster), raw) != nil {
		g.mu.Unlock()
		return false
	}
	g.signed = sr
	g.mu.Unlock()
	g.changed()
	return true
}

// MemberListForRelays returns the signed list of member IDs, or nil.
func (g *Group) MemberListForRelays() *pb.SignedMemberList {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.signed == nil {
		return nil
	}
	return g.signed.MemberList
}

// ClosingList is the last member list of a group its owner closes: it names
// only the owner and carries the highest version there is, so no list
// signed before or meanwhile can follow it. Shown to the group's relays, it
// ends what the earlier lists allowed. Nil if this node is not the owner.
func (g *Group) ClosingList() (*pb.SignedMemberList, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.roster == nil || !ownedBy(g.id, g.self.ID) {
		return nil, nil
	}
	return g.signList(math.MaxUint64, []string{g.self.ID.String()}, CloseKeepFor)
}

// VerifyRoster checks an untrusted signed roster: size, the owner's
// signature, and the shape of its content. It says nothing about whether the
// roster is current.
//
// It takes a roster of any group, so its cost is bounded only by the
// counts above. What a peer sent goes through Set.VerifyRoster or
// Group.VerifyRoster, which refuse a group this node has nothing to do
// with before the signature is checked.
func VerifyRoster(sr *pb.SignedRoster) (*pb.Roster, error) { return verifyRoster(sr, nil) }

// VerifyRoster is the package's VerifyRoster for a roster a peer sent: it
// is refused, before its signature is checked and before anything is
// decoded, unless it is of a group this node is in or is closing.
func (s *Set) VerifyRoster(sr *pb.SignedRoster) (*pb.Roster, error) {
	return verifyRoster(sr, func(id string) bool { return s.known(id, "") })
}

// VerifyRoster is the package's VerifyRoster for a roster a peer sent as
// this group's: one of any other group is refused before its signature is
// checked.
func (g *Group) VerifyRoster(sr *pb.SignedRoster) (*pb.Roster, error) {
	return verifyRoster(sr, func(id string) bool { return id == g.id })
}

// known reports whether a roster of this group may arrive here: a group
// this node is in, one it closed and still tells its members of, or the
// one it is joining right now (expectGroup).
func (s *Set) known(id, expectGroup string) bool {
	if expectGroup != "" && id == expectGroup {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.groups[id] != nil || s.closing[id] != nil
}

// MaxRelayAddrs bounds the relay list of a group (a relay usually has two
// addresses: TCP and QUIC).
const MaxRelayAddrs = 16

// ParseRelays validates relay addresses (multiaddrs ending in /p2p/<id>) and
// groups them by relay.
func ParseRelays(addrs []string) ([]peer.AddrInfo, error) {
	if len(addrs) > MaxRelayAddrs {
		return nil, fmt.Errorf("too many relay addresses (at most %d)", MaxRelayAddrs)
	}
	var mas []ma.Multiaddr
	for _, a := range addrs {
		if len(a) > 256 {
			return nil, errors.New("relay address too long")
		}
		// These strings are shown in terminals; a DNS name inside a
		// multiaddr could otherwise carry control characters.
		for _, c := range a {
			if manifest.IsUnsafeRune(c) || c == ' ' {
				return nil, errors.New("relay address contains characters that are not allowed")
			}
		}
		m, err := ma.NewMultiaddr(a)
		if err != nil {
			return nil, fmt.Errorf("bad relay address %q: %w", a, err)
		}
		if _, last := ma.SplitLast(m); last == nil || last.Protocol().Code != ma.P_P2P {
			return nil, fmt.Errorf("relay address %q must end in /p2p/<relay id>", a)
		}
		mas = append(mas, m)
	}
	return peer.AddrInfosFromP2pAddrs(mas...)
}

// Relays returns the group's relay addresses.
func (g *Group) Relays() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.roster == nil {
		return nil
	}
	return append([]string{}, g.roster.Relays...)
}

// SetRelays replaces the group's relay list. Only the owner can do it; the
// new roster reaches the members like any other roster change.
func (g *Group) SetRelays(addrs []string) error {
	if !g.IsOwner() {
		return errors.New("only the group owner can change the group's relays")
	}
	infos, err := ParseRelays(addrs)
	if err != nil {
		return err
	}
	for _, ai := range infos {
		if ai.ID == g.self.ID {
			return errors.New("this node cannot be its own relay")
		}
	}
	g.mu.Lock()
	r := proto.Clone(g.roster).(*pb.Roster)
	r.Version++
	r.Relays = append([]string{}, addrs...)
	_, err = g.signAndStore(r)
	g.mu.Unlock()
	if err == nil {
		g.changed()
	}
	return err
}

// ---------- read access ----------

func (g *Group) Exists() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.roster != nil
}

func (g *Group) IsOwner() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.roster != nil && ownedBy(g.roster.GroupId, g.self.ID)
}

// ID returns the group's ID ("" for a group that does not exist).
func (g *Group) ID() string { return g.id }

// Name returns the group's name as its owner wrote it. It is peer text for
// everyone but the owner: clean it before showing it.
func (g *Group) Name() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.roster == nil {
		return ""
	}
	return g.roster.Name
}

// CreatedMs returns when the owner created the group (0 for groups made
// before that was recorded).
func (g *Group) CreatedMs() int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.roster == nil {
		return 0
	}
	return g.roster.CreatedUnixMs
}

// Members returns every member, ourselves included.
func (g *Group) Members() []peer.ID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]peer.ID, 0, len(g.member))
	for id := range g.member {
		out = append(out, id)
	}
	return out
}

// IsMember reports whether a peer is in our current roster.
func (g *Group) IsMember(p peer.ID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.member[p]
}

// MemberID returns the member whose ID is written as text in the roster,
// without decoding the text. What other members say about the group names
// members by that text, hundreds per answer.
func (g *Group) MemberID(text string) (peer.ID, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	id, ok := g.byText[text]
	return id, ok
}

// Roster returns a copy of the current roster, or nil.
func (g *Group) Roster() *pb.Roster {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.roster == nil {
		return nil
	}
	return proto.Clone(g.roster).(*pb.Roster)
}

func (g *Group) Signed() *pb.SignedRoster {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.signed
}

// Peers returns every member except ourselves.
func (g *Group) Peers() []peer.ID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var out []peer.ID
	for id := range g.member {
		if id != g.self.ID {
			out = append(out, id)
		}
	}
	return out
}

// MemberName returns the display name a member has in the roster.
func (g *Group) MemberName(p peer.ID) string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.names[p]
}

// Version returns the version of the roster this node holds, 0 if none.
func (g *Group) Version() uint64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.roster.GetVersion()
}

// Stamp says how new this node's roster is: its version, and when the
// list for relays that came with it expires. Of two rosters the one with
// the higher version is newer; of the same version, the later list.
func (g *Group) Stamp() (version uint64, listExpires int64) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.roster == nil || g.signed == nil {
		return 0, 0
	}
	return g.roster.Version, g.expiryOf(g.signed.MemberList)
}

// MemberAddrs returns the addresses the roster has for a member.
func (g *Group) MemberAddrs(p peer.ID) []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.addrs[p]
}

// Size returns the number of members.
func (g *Group) Size() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.member)
}

// HasOpenInvites reports whether an unknown peer could still join.
func (g *Group) HasOpenInvites() bool {
	if !g.IsOwner() {
		return false
	}
	// Asked for every connection from a node that is not a member yet,
	// while that connection is being set up. The answer may be a second
	// old: such a node can only ask to join, and whether its invite is
	// still good is decided in the database then (UseInvite). Going to
	// the database here each time made the owner of a large group slow
	// to accept connections while members joined (simulation of 1,000).
	now := time.Now()
	if v := g.openInvites.Load(); v != nil && now.Sub(v.at) < time.Second {
		return v.open
	}
	gen := g.invitesGen.Load()
	n, err := g.st.OpenInvites(g.id, now)
	open := err == nil && n > 0
	// Not kept if an invite was made, used or revoked meanwhile.
	if g.invitesGen.Load() == gen {
		g.openInvites.Store(&openInvites{open, now})
	}
	return open
}

func (g *Group) invitesChanged() {
	g.invitesGen.Add(1)
	g.openInvites.Store(nil)
}

type openInvites struct {
	open bool
	at   time.Time
}

// ---------- owner operations ----------

func (g *Group) maxVersion() uint64 {
	raw, err := g.st.GetKV(store.GroupKey(g.id, kvMaxVersion))
	if err != nil {
		return 0
	}
	v, _ := strconv.ParseUint(string(raw), 10, 64)
	return v
}

func (g *Group) loadSet(key string) map[string]string {
	out := map[string]string{}
	if raw, err := g.st.GetKV(store.GroupKey(g.id, key)); err == nil {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

func (g *Group) saveSet(key string, m map[string]string) error {
	raw, _ := json.Marshal(m)
	return g.st.PutKV(store.GroupKey(g.id, key), raw)
}

func (g *Group) signAndStore(r *pb.Roster) (*pb.SignedRoster, error) {
	// Record the version before signing: if we crash in between, a version
	// number is skipped, which is harmless; reusing one would not be.
	if err := g.st.PutKV(store.GroupKey(g.id, kvMaxVersion), []byte(strconv.FormatUint(r.Version, 10))); err != nil {
		return nil, err
	}
	r.IssuedUnix = time.Now().Unix()
	if r.ChangesFrom == 0 {
		// The first roster this node signs that says when members were
		// added (ADR 0010): those without Member.since came before it.
		r.ChangesFrom = r.Version
	}
	raw, err := proto.Marshal(r)
	if err != nil {
		return nil, err
	}
	sig, err := g.self.Sign(rosterDomain, raw)
	if err != nil {
		return nil, err
	}
	sr := &pb.SignedRoster{Roster: raw, Signature: sig}
	// The list for relays: member IDs only.
	var ids []string
	for _, m := range r.Members {
		ids = append(ids, m.PeerId)
	}
	if sr.MemberList, err = g.signList(r.Version, ids, MemberListValid); err != nil {
		return nil, err
	}
	return sr, g.persist(r, sr)
}

func (g *Group) persist(r *pb.Roster, sr *pb.SignedRoster) error {
	raw, err := proto.Marshal(sr)
	if err != nil {
		return err
	}
	// PutGroup also adds the group to the node's list of groups if it is new.
	if err := g.st.PutGroup(g.id, raw); err != nil {
		return err
	}
	g.set(r, sr)
	return nil
}

func (g *Group) changed() {
	if g.OnChange != nil {
		g.OnChange()
	}
}

// create makes this (new, empty) object a group owned by this node.
func (g *Group) create(name, selfName string, addrs []string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.roster != nil {
		return errors.New("group already exists")
	}
	place, err := newPlace()
	if err != nil {
		return err
	}
	r := &pb.Roster{GroupId: g.id, Name: sanitizeName(name), Version: g.maxVersion() + 1, CreatedUnixMs: time.Now().UnixMilli(),
		Members: []*pb.Member{{PeerId: g.self.ID.String(), Name: selfName, Addrs: addrs, Place: place}}}
	_, err = g.signAndStore(r)
	return err
}

// An invite is passed on by hand, and a line typed or pasted at a
// terminal holds 1,023 characters on macOS (4,095 on Linux): a token
// should fit. So an invite carries a choice of the owner's addresses.
const (
	// maxInviteAddrs is the most owner addresses in an invite: four
	// networks with TCP and QUIC each. A node with more interfaces (VPNs,
	// virtual machines) is still reached at the first ones, or through
	// the group's relays.
	maxInviteAddrs = 8
	// minInviteAddrs are kept even when the token then gets longer than
	// inviteLine (a group with many relays): the first address of each of
	// two networks.
	minInviteAddrs = 2
	// inviteLine is the length a token is kept under by leaving out
	// addresses.
	inviteLine = 1000
)

// InviteAddrs chooses, from a node's addresses, those that go into an
// invite, in the form they have there:
//   - not an address that only this computer can use (loopback) or that
//     says nothing elsewhere (unspecified, IPv6 link-local), unless the
//     node has no other: then two nodes on one computer can still join;
//   - not an address through a relay: the joiner builds those from the
//     relays that the invite names;
//   - without the "/p2p/<owner>" at the end: the owner is in the group's
//     ID, and a joiner has always taken addresses with or without it;
//   - each once; the first address of every network address before the
//     second ones (TCP before QUIC as the node lists them), so that
//     leaving out the last ones drops a second way to an address before
//     the only way to another;
//   - at most maxInviteAddrs.
//
// What cannot be read as an address is left out.
func InviteAddrs(addrs []string) []string {
	var first, second, local []string
	seen, seenHost := map[string]bool{}, map[string]bool{}
	for _, a := range addrs {
		if i := strings.LastIndex(a, "/p2p/"); i >= 0 && !strings.Contains(a[i+5:], "/") {
			a = a[:i]
		}
		m, err := ma.NewMultiaddr(a)
		if err != nil || seen[a] || strings.Contains(a, "/p2p-circuit") {
			continue
		}
		seen[a] = true
		host, err := m.ValueForProtocol(ma.P_IP4)
		if err != nil {
			host, _ = m.ValueForProtocol(ma.P_IP6)
		}
		if ip := net.ParseIP(host); ip != nil && (ip.IsLoopback() || ip.IsUnspecified() || ip.IsLinkLocalUnicast()) {
			if ip.IsLoopback() {
				local = append(local, a)
			}
			continue
		}
		if host == "" {
			host = a // a name: every such address counts as its own network
		}
		if seenHost[host] {
			second = append(second, a)
			continue
		}
		seenHost[host] = true
		first = append(first, a)
	}
	out := append(first, second...)
	if len(out) == 0 {
		out = local
	}
	if len(out) > maxInviteAddrs {
		out = out[:maxInviteAddrs]
	}
	return out
}

// CreateInvite returns a bearer token that lets its holder join.
// The token must be treated like a password and is never logged.
func (g *Group) CreateInvite(ttl time.Duration, maxUses int, ownerAddrs []string) (token, id string, err error) {
	if !g.IsOwner() {
		return "", "", errors.New("only the group owner can create invites")
	}
	if maxUses < 1 || maxUses > 1000 || ttl <= 0 || ttl > 30*24*time.Hour {
		return "", "", errors.New("invite: uses must be 1..1000 and ttl at most 30 days")
	}
	rawID := make([]byte, 16)
	if _, err := rand.Read(rawID); err != nil {
		return "", "", err
	}
	expires := time.Now().Add(ttl)
	inv := &pb.Invite{GroupId: g.id, InviteId: rawID, ExpiresUnix: expires.Unix(),
		MaxUses: uint32(maxUses), OwnerAddrs: InviteAddrs(ownerAddrs), GroupName: g.Roster().Name, Relays: g.Relays()}
	var tok []byte
	for {
		raw, err := proto.Marshal(inv)
		if err != nil {
			return "", "", err
		}
		sig, err := g.self.Sign(inviteDomain, raw)
		if err != nil {
			return "", "", err
		}
		if tok, err = proto.Marshal(&pb.SignedInvite{Invite: raw, Signature: sig}); err != nil {
			return "", "", err
		}
		// Too long for a terminal line: without the last address.
		if len(tokenPrefix)+base64.RawURLEncoding.EncodedLen(len(tok)) <= inviteLine || len(inv.OwnerAddrs) <= minInviteAddrs {
			break
		}
		inv.OwnerAddrs = inv.OwnerAddrs[:len(inv.OwnerAddrs)-1]
	}
	id = hex.EncodeToString(rawID)
	if err := g.st.PutInvite(g.id, id, expires, maxUses); err != nil {
		return "", "", err
	}
	g.invitesChanged()
	return tokenPrefix + base64.RawURLEncoding.EncodeToString(tok), id, nil
}

// ParseInvite decodes an untrusted token and verifies the owner's signature.
func ParseInvite(token string) (*pb.SignedInvite, *pb.Invite, error) {
	token = strings.TrimSpace(token)
	if len(token) > MaxTokenLen || !strings.HasPrefix(token, tokenPrefix) {
		return nil, nil, errors.New("invite: not an invite token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(token[len(tokenPrefix):])
	if err != nil {
		return nil, nil, errors.New("invite: bad encoding")
	}
	var si pb.SignedInvite
	if err := proto.Unmarshal(raw, &si); err != nil {
		return nil, nil, errors.New("invite: bad token")
	}
	inv, err := VerifyInvite(&si)
	return &si, inv, err
}

// VerifyInvite checks the signature and expiry of an invite.
func VerifyInvite(si *pb.SignedInvite) (*pb.Invite, error) {
	if si == nil || len(si.Invite) == 0 || len(si.Invite) > MaxTokenLen {
		return nil, errors.New("invite: missing or too large")
	}
	var inv pb.Invite
	if err := proto.Unmarshal(si.Invite, &inv); err != nil {
		return nil, errors.New("invite: bad token")
	}
	owner, err := OwnerOf(inv.GroupId)
	if err != nil {
		return nil, errors.New("invite: bad group id")
	}
	if err := identity.Verify(owner, inviteDomain, si.Invite, si.Signature); err != nil {
		return nil, errors.New("invite: bad signature")
	}
	if _, err := ParseRelays(inv.Relays); err != nil {
		return nil, errors.New("invite: bad relay list")
	}
	if len(inv.InviteId) != 16 {
		return nil, errors.New("invite: bad id")
	}
	if time.Now().Unix() >= inv.ExpiresUnix {
		return nil, errors.New("invite: expired")
	}
	return &inv, nil
}

// AcceptJoin is called by the owner when a peer presents an invite. The
// peer's identity comes from the authenticated connection, not the message.
func (g *Group) AcceptJoin(remote peer.ID, req *pb.JoinRequest, addrs []string) (*pb.SignedRoster, error) {
	if !g.IsOwner() {
		return nil, errors.New("this node does not own a group")
	}
	inv, err := VerifyInvite(req.GetInvite())
	if err != nil {
		return nil, err
	}
	if inv.GroupId != g.id {
		return nil, errors.New("invite: for a different group")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.member[remote] {
		return g.signed, nil // already a member; do not burn an invite use
	}
	if len(g.roster.Members) >= MaxMembers {
		return nil, errors.New("group is full")
	}
	if _, removed := g.loadSet(kvRemoved)[remote.String()]; removed {
		return nil, errors.New("this peer was removed from the group by its owner")
	}
	// The database decides whether the invite is still usable; this is atomic,
	// so a token replayed in parallel cannot exceed max_uses.
	inviteID := hex.EncodeToString(inv.InviteId)
	if err := g.st.UseInvite(g.id, inviteID, time.Now()); err != nil {
		return nil, err
	}
	g.invitesChanged() // it may have been the last use
	// The use is counted first, so that two joins at the same moment
	// cannot both take the last one. If the member then does not get into
	// the roster, the use is given back: a join that failed here (a name
	// that could not be written, a full disk) used up the invite before
	// (docs/SECURITY-REVIEW.md, S26).
	memberKey := store.GroupKey(g.id, kvMemberInvite+remote.String())
	giveBack := func() {
		_ = g.st.DeleteKV(memberKey)
		if err := g.st.UnuseInvite(g.id, inviteID); err == nil {
			g.invitesChanged()
		}
	}
	// One entry per member. They were one list for the whole group, read
	// and written whole at every join: 100 kB each time with 1,000 members
	// (docs/PERF-REVIEW.md F9). Remove still reads that list for members
	// who joined before.
	if err := g.st.PutKV(memberKey, []byte(inviteID)); err != nil {
		giveBack()
		return nil, err
	}
	name := sanitizeName(req.GetName())
	// The member's place among the others comes from a value chosen here,
	// now: the joiner could not know it when it made its key (links.go,
	// placeOf). An entry is never given a second value.
	place, err := newPlace()
	if err != nil {
		giveBack()
		return nil, err
	}
	r := proto.Clone(g.roster).(*pb.Roster)
	r.Version++
	r.Members = append(r.Members, &pb.Member{PeerId: remote.String(), Name: name, Addrs: addrs, Since: r.Version, Place: place})
	sr, err := g.signAndStore(r)
	if err != nil {
		giveBack()
		return nil, err
	}
	go g.changed()
	return sr, nil
}

// sanitizeName makes a name a peer gave fit for a roster: valid UTF-8
// without control characters, at most 64 bytes, cut between two
// characters. Cut inside one, the roster could not be serialized.
func sanitizeName(s string) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
	if len(s) > 64 {
		cut := 64
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	return s
}

// Remove drops a member. It returns the new roster so the caller can push it.
func (g *Group) Remove(p peer.ID) (*pb.SignedRoster, error) {
	if !g.IsOwner() {
		return nil, errors.New("only the group owner can remove members")
	}
	if p == g.self.ID {
		return nil, errors.New("the owner cannot be removed")
	}
	g.mu.Lock()
	if !g.member[p] {
		g.mu.Unlock()
		return nil, errors.New("not a member")
	}
	// Removal must hold against a peer that simply asks again. Peer keys are
	// free to create, so besides refusing this peer ID we also revoke the
	// invite it joined with: whoever holds that token cannot use it again
	// under a new identity.
	removed := g.loadSet(kvRemoved)
	removed[p.String()] = strconv.FormatInt(time.Now().Unix(), 10)
	if err := g.saveSet(kvRemoved, removed); err != nil {
		g.mu.Unlock()
		return nil, err
	}
	inviteID := ""
	if raw, err := g.st.GetKV(store.GroupKey(g.id, kvMemberInvite+p.String())); err == nil {
		inviteID = string(raw)
	} else {
		inviteID = g.loadSet(kvMemberInvites)[p.String()]
	}
	if inviteID != "" {
		_ = g.st.RevokeInvite(g.id, inviteID)
	}
	r := proto.Clone(g.roster).(*pb.Roster)
	r.Version++
	keep := r.Members[:0]
	for _, m := range r.Members {
		if m.PeerId != p.String() {
			keep = append(keep, m)
		}
	}
	r.Members = keep
	r.LastRemoval = r.Version
	sr, err := g.signAndStore(r)
	g.mu.Unlock()
	if err == nil {
		g.changed()
	}
	return sr, err
}

// RevokeInvite makes an invite unusable from now on.
func (g *Group) RevokeInvite(id string) error {
	g.invitesChanged()
	return g.st.RevokeInvite(g.id, id)
}

// Invites lists the group's invites.
func (g *Group) Invites() ([]store.Invite, error) { return g.st.ListInvites(g.id) }

// ---------- member operations ----------

// ApplyResult describes what Apply did.
type ApplyResult int

const (
	Ignored ApplyResult = iota // not newer, or not for our group
	Updated
	RemovedSelf // the new roster no longer contains us; we left the group
	Refreshed   // same roster, with a fresher list for relays
	Closed      // the owner closed the group; we left it
)

// apply takes a verified roster of this group that came from the network.
// Older or equal versions are ignored, so a removed member cannot roll the
// group back by replaying an old roster. When the roster no longer lists
// this node, the caller (Set) drops the group.
func (g *Group) apply(r *pb.Roster, sr *pb.SignedRoster) (ApplyResult, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.roster != nil && r.Version <= g.roster.Version {
		// The list for relays is not covered by the roster's signature, so
		// whoever passed the roster on may have left it out. If we lack it
		// and this copy of the same roster has the owner's list, take it.
		// The same holds when this copy carries a list that expires later:
		// the owner signs a fresh one from time to time.
		if r.Version == g.roster.Version && g.signed != nil && sr.MemberList != nil &&
			listExpiry(sr.MemberList) > g.expiryOf(g.signed.MemberList) {
			// A new SignedRoster, as in SignMemberList: the one held was
			// handed out by Signed() and may be read or sent right now.
			// The list was verified against this roster by verifyRoster.
			g.signed = &pb.SignedRoster{Roster: g.signed.Roster, Signature: g.signed.Signature, MemberList: sr.MemberList}
			if raw, err := proto.Marshal(g.signed); err == nil {
				_ = g.st.PutKV(store.GroupKey(g.id, kvRoster), raw)
			}
			return Refreshed, nil
		}
		return Ignored, nil
	}
	if r.Closed {
		return Closed, nil
	}
	self := g.self.ID.String()
	for _, m := range r.Members {
		if m.PeerId == self {
			return Updated, g.persist(r, sr)
		}
	}
	return RemovedSelf, nil
}

// ---------- group IDs ----------

const idSuffixLen = 16

// NewID makes the ID of a new group owned by the given peer.
func NewID(owner peer.ID) (string, error) {
	b := make([]byte, idSuffixLen/2)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return owner.String() + "." + hex.EncodeToString(b), nil
}

// OwnerOf returns the owner named by a group ID, or an error if the ID is
// not well formed. It accepts the old form too: the owner's peer ID alone.
func OwnerOf(groupID string) (peer.ID, error) {
	if len(groupID) > 128 {
		return "", errors.New("group id too long")
	}
	own, suffix, has := strings.Cut(groupID, ".")
	if has {
		if len(suffix) != idSuffixLen {
			return "", errors.New("bad group id")
		}
		for _, c := range suffix {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
				return "", errors.New("bad group id")
			}
		}
	}
	return peer.Decode(own)
}

func ownedBy(groupID string, p peer.ID) bool {
	o, err := OwnerOf(groupID)
	return err == nil && o == p
}

// ShortID is the end of a group ID, enough to tell two groups with the same
// name apart on screen.
func ShortID(groupID string) string {
	if len(groupID) > 8 {
		return groupID[len(groupID)-8:]
	}
	return groupID
}

// ---------- the groups of one node ----------

// Set holds every group this node is in.
type Set struct {
	self *identity.Identity
	st   *store.Store

	mu     sync.RWMutex
	groups map[string]*Group
	// closing holds groups this node closed that are not forgotten yet.
	// They are not among the node's groups (All, Get, Len) any more.
	closing map[string]*Group
	order   []string
	max     int

	// OnChange is called (without locks held) after a group's roster
	// changed, a group was added, or a group ended. It gets the group's ID;
	// Get returns nil for a group that ended.
	OnChange func(groupID string)
	// OnEnded is called (without locks held) when a group ended for this
	// node because of a roster from the network: its owner closed it
	// (closed is true) or removed this node.
	OnEnded func(groupID, name string, closed bool)
}

// Load reads the node's groups from the store. A database written by a
// single-group build is moved to the new layout first; legacySettings is
// stored as that group's settings.
func Load(self *identity.Identity, st *store.Store, legacyCounters []string, legacySettings []byte) (*Set, error) {
	s := &Set{self: self, st: st, groups: map[string]*Group{}, closing: map[string]*Group{}, max: MaxGroups}
	if !st.GroupsMigrated() {
		id := ""
		if raw, err := st.GetKV(store.LegacyRosterKey); err == nil {
			var sr pb.SignedRoster
			if err := proto.Unmarshal(raw, &sr); err != nil {
				return nil, fmt.Errorf("group: stored roster is corrupt: %w", err)
			}
			r, err := verifyRoster(&sr, nil)
			if err != nil {
				return nil, fmt.Errorf("group: stored roster is invalid: %w", err)
			}
			id = r.GroupId
		} else if !errors.Is(err, store.ErrNotFound) {
			return nil, err
		}
		if err := st.MigrateLegacyGroup(id, legacyCounters, legacySettings); err != nil {
			return nil, fmt.Errorf("group: could not move the stored group to the new layout: %w", err)
		}
	}
	ids, err := st.GroupIDs()
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		raw, err := st.GetKV(store.GroupKey(id, kvRoster))
		if err != nil {
			return nil, fmt.Errorf("group: roster of %s is missing: %w", ShortID(id), err)
		}
		var sr pb.SignedRoster
		if err := proto.Unmarshal(raw, &sr); err != nil {
			return nil, fmt.Errorf("group: stored roster is corrupt: %w", err)
		}
		r, err := verifyRoster(&sr, nil)
		if err != nil || r.GroupId != id {
			return nil, fmt.Errorf("group: stored roster of %s is invalid: %v", ShortID(id), err)
		}
		g := s.newGroup(id)
		g.set(r, &sr)
		if g.loadClosing() {
			s.closing[id] = g
			continue
		}
		s.groups[id] = g
		s.order = append(s.order, id)
	}
	return s, nil
}

func (s *Set) newGroup(id string) *Group {
	g := &Group{self: s.self, st: s.st, id: id}
	g.OnChange = func() { s.changed(id) }
	return g
}

func (s *Set) changed(id string) {
	if s.OnChange != nil {
		s.OnChange(id)
	}
}

// SetMax lowers how many groups the node may be in (at most MaxGroups).
func (s *Set) SetMax(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n >= 1 && n <= MaxGroups {
		s.max = n
	}
}

// All returns the groups in the order they were added.
func (s *Set) All() []*Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Group, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.groups[id])
	}
	return out
}

// Get returns a group by ID, or nil.
func (s *Set) Get(id string) *Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.groups[id]
}

// First returns the group that was added first. If the node is in no group
// it returns an empty Group, for which Exists and IsMember report false.
func (s *Set) First() *Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.order) == 0 {
		return &Group{self: s.self, st: s.st}
	}
	return s.groups[s.order[0]]
}

// Len is the number of groups.
func (s *Set) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.order)
}

// Resolve finds a group by what a user typed: a full ID, the end of an ID
// (at least 4 characters), or a name if exactly one group has it. With an
// empty string it returns the only group, if there is exactly one.
//
// A group's name is chosen by its owner, who may be somebody else, so a
// name must never stand in for an ID: a reference that has the form of a
// group ID matches that exact group or nothing, and a reference that fits
// both the end of one group's ID and the name of another is refused.
// Programs (the web page, the request header) send full IDs.
func (s *Set) Resolve(ref string) (*Group, error) {
	all := s.All()
	if len(all) == 0 {
		return nil, errors.New("this node is not in a group")
	}
	if ref == "" {
		if len(all) == 1 {
			return all[0], nil
		}
		return nil, errors.New("this node is in several groups; say which one (name or ID)")
	}
	if _, err := OwnerOf(ref); err == nil {
		if g := s.Get(ref); g != nil {
			return g, nil
		}
		return nil, errors.New("no such group")
	}
	var hit []*Group
	byID, byName := false, false
	for _, g := range all {
		switch {
		case len(ref) >= 4 && strings.HasSuffix(g.id, ref):
			byID = true
			hit = append(hit, g)
		case g.Name() == ref:
			byName = true
			hit = append(hit, g)
		}
	}
	if byID && byName {
		return nil, errors.New("this fits one group's ID and another group's name; use the group's full ID")
	}
	switch len(hit) {
	case 0:
		return nil, errors.New("no such group")
	case 1:
		return hit[0], nil
	}
	return nil, errors.New("several groups match; use the group's ID")
}

// IsMember reports whether a peer is in any of our groups.
func (s *Set) IsMember(p peer.ID) bool {
	for _, g := range s.All() {
		if g.IsMember(p) {
			return true
		}
	}
	return false
}

// Shared returns the groups a peer is in with us.
func (s *Set) Shared(p peer.ID) []*Group {
	var out []*Group
	for _, g := range s.All() {
		if g.IsMember(p) {
			out = append(out, g)
		}
	}
	return out
}

// Member returns the group with the given ID if the peer is a member of it,
// or nil. An unknown group and a group the peer is not in look the same.
func (s *Set) Member(groupID string, p peer.ID) *Group {
	if g := s.Get(groupID); g != nil && g.IsMember(p) {
		return g
	}
	return nil
}

// Peers returns every member of every group except ourselves, once each.
func (s *Set) Peers() []peer.ID {
	seen := map[peer.ID]bool{}
	var out []peer.ID
	for _, g := range s.All() {
		for _, p := range g.Peers() {
			if !seen[p] {
				seen[p] = true
				out = append(out, p)
			}
		}
	}
	return out
}

// HasOpenInvites reports whether an unknown peer could still join a group
// this node owns.
func (s *Set) HasOpenInvites() bool {
	for _, g := range s.All() {
		if g.HasOpenInvites() {
			return true
		}
	}
	return false
}

// Create starts a new group owned by this node.
func (s *Set) Create(name, selfName string, addrs []string) (*Group, error) {
	id, err := NewID(s.self.ID)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if len(s.order) >= s.max {
		s.mu.Unlock()
		return nil, s.fullErr()
	}
	g := s.newGroup(id)
	if err := g.create(name, selfName, addrs); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	s.groups[id] = g
	s.order = append(s.order, id)
	s.mu.Unlock()
	s.changed(id)
	return g, nil
}

func (s *Set) fullErr() error {
	if s.max == 1 {
		return errors.New("this node is already in a group; leave it first")
	}
	return fmt.Errorf("this node is already in %d groups, the most it can be in", s.max)
}

// CanJoin says whether an invite for the given group could be used now.
func (s *Set) CanJoin(groupID string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if ownedBy(groupID, s.self.ID) {
		return errors.New("this invite is for a group of this node")
	}
	if s.groups[groupID] != nil {
		return errors.New("this node is already in that group")
	}
	if len(s.order) >= s.max {
		return s.fullErr()
	}
	return nil
}

// AcceptJoin is called when a peer presents an invite. The invite names its
// group, which must be one this node owns.
func (s *Set) AcceptJoin(remote peer.ID, req *pb.JoinRequest, addrs []string) (*pb.SignedRoster, error) {
	inv, err := VerifyInvite(req.GetInvite())
	if err != nil {
		return nil, err
	}
	g := s.Get(inv.GroupId)
	if g == nil || !g.IsOwner() {
		return nil, errors.New("invite: for a different group")
	}
	return g.AcceptJoin(remote, req, addrs)
}

// Apply handles a roster received from the network. For a group we are in,
// it is taken if it is newer. For a group we are not in, it is taken only
// if expectGroup names it: that is the group we are joining right now.
func (s *Set) Apply(sr *pb.SignedRoster, expectGroup string) (ApplyResult, error) {
	r, err := verifyRoster(sr, func(id string) bool { return s.known(id, expectGroup) })
	if err != nil {
		return Ignored, fmt.Errorf("roster rejected: %w", err)
	}
	return s.ApplyVerified(r, sr, expectGroup)
}

// ApplyVerified is Apply for a roster that VerifyRoster has just checked:
// r is what VerifyRoster returned for sr. For a caller that has to know
// whether a roster is valid before it may act on it.
func (s *Set) ApplyVerified(r *pb.Roster, sr *pb.SignedRoster, expectGroup string) (ApplyResult, error) {
	var err error
	// The owner is the only issuer of its groups' rosters. It never takes
	// one from the network, whether or not the group still exists locally.
	if ownedBy(r.GroupId, s.self.ID) {
		return Ignored, nil
	}
	s.mu.Lock()
	g := s.groups[r.GroupId]
	if g == nil {
		if expectGroup == "" || r.GroupId != expectGroup {
			s.mu.Unlock()
			return Ignored, nil
		}
		if len(s.order) >= s.max {
			s.mu.Unlock()
			return Ignored, s.fullErr()
		}
		g = s.newGroup(r.GroupId)
		res, err := g.apply(r, sr)
		if err != nil || res != Updated {
			s.mu.Unlock()
			return Ignored, err // a roster that does not list us is not a join
		}
		s.groups[g.id] = g
		s.order = append(s.order, g.id)
		s.mu.Unlock()
		s.changed(g.id)
		return Updated, nil
	}
	res, err := g.apply(r, sr)
	name := g.Name()
	if err == nil && (res == RemovedSelf || res == Closed) {
		err = s.dropLocked(g)
	}
	s.mu.Unlock()
	if err == nil && res != Ignored {
		if (res == RemovedSelf || res == Closed) && s.OnEnded != nil {
			s.OnEnded(r.GroupId, name, res == Closed)
		}
		s.changed(r.GroupId)
	}
	return res, err
}

// dropLocked forgets a group. Caller holds s.mu.
func (s *Set) dropLocked(g *Group) error {
	err := s.st.DeleteGroup(g.id)
	g.mu.Lock()
	g.set(nil, nil)
	g.mu.Unlock()
	delete(s.groups, g.id)
	delete(s.closing, g.id)
	keep := s.order[:0]
	for _, id := range s.order {
		if id != g.id {
			keep = append(keep, id)
		}
	}
	s.order = keep
	return err
}

// Leave forgets a group locally. If this node owns it, that closes the
// group: its invites die with it. A member that leaves should also be
// removed by the owner.
func (s *Set) Leave(groupID string) error {
	s.mu.Lock()
	g := s.groups[groupID]
	if g == nil {
		g = s.closing[groupID]
	}
	if g == nil {
		s.mu.Unlock()
		return errors.New("no such group")
	}
	err := s.dropLocked(g)
	s.mu.Unlock()
	s.changed(groupID)
	return err
}

// ---------- closing a group ----------

// closingState is what the owner keeps about a group it closed until the
// members and the relays have been told.
type closingState struct {
	Since  int64    `json:"since"`  // when the group was closed, Unix seconds
	Roster []byte   `json:"roster"` // the signed closed roster
	Told   []string `json:"told"`   // members that received it
	// Final is set when the relays are being told: from then on no member
	// is told any more.
	Final      bool     `json:"final"`
	RelaysDone []string `json:"relays_done"`
}

// loadClosing reads the closing state of a stored group, if it has one.
func (g *Group) loadClosing() bool {
	raw, err := g.st.GetKV(store.GroupKey(g.id, kvClosing))
	if err != nil {
		return false
	}
	var c closingState
	var sr pb.SignedRoster
	if json.Unmarshal(raw, &c) != nil || proto.Unmarshal(c.Roster, &sr) != nil {
		// Unreadable: the group stays closed; nobody else is told.
		c = closingState{Since: time.Now().Unix(), Final: true}
	} else {
		g.closedSR = &sr
	}
	g.closing = &c
	return true
}

func (g *Group) saveClosing() error {
	raw, _ := json.Marshal(g.closing)
	return g.st.PutKV(store.GroupKey(g.id, kvClosing), raw)
}

// Close ends a group this node owns. The group disappears from the node's
// groups at once: nothing is shared with it and nobody can join it. It is
// kept aside until its members were told (see Untold) and its relays were
// shown the closing list; the caller then calls Leave.
func (s *Set) Close(groupID string) (*Group, error) {
	s.mu.Lock()
	g := s.groups[groupID]
	if g == nil {
		s.mu.Unlock()
		return nil, errors.New("no such group")
	}
	if !ownedBy(groupID, s.self.ID) {
		s.mu.Unlock()
		return nil, errors.New("only the owner can close a group")
	}
	g.mu.Lock()
	raw, err := proto.Marshal(&pb.Roster{GroupId: g.id, Name: g.roster.Name, Version: math.MaxUint64, Closed: true,
		IssuedUnix: time.Now().Unix(), CreatedUnixMs: g.roster.CreatedUnixMs,
		Members: []*pb.Member{{PeerId: s.self.ID.String()}}})
	var sig []byte
	if err == nil {
		sig, err = s.self.Sign(rosterDomain, raw)
	}
	if err == nil {
		g.closedSR = &pb.SignedRoster{Roster: raw, Signature: sig}
		srRaw, _ := proto.Marshal(g.closedSR)
		g.closing = &closingState{Since: time.Now().Unix(), Roster: srRaw}
		err = g.saveClosing()
		// Everything else kept about the group goes now, as when a group
		// is left: invites, sharing, per-member usage; its counters move
		// to "groups you left". The roster stays for telling the members.
		if err == nil {
			err = s.st.DeleteGroup(g.id, kvClosing)
		}
		if rosterRaw, merr := proto.Marshal(g.signed); err == nil && merr == nil {
			err = s.st.PutGroup(g.id, rosterRaw)
		}
		if err != nil {
			g.closing, g.closedSR = nil, nil
		}
	}
	g.mu.Unlock()
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	delete(s.groups, g.id)
	keep := s.order[:0]
	for _, id := range s.order {
		if id != g.id {
			keep = append(keep, id)
		}
	}
	s.order = keep
	s.closing[g.id] = g
	s.mu.Unlock()
	s.changed(groupID)
	return g, nil
}

// Closing returns the groups this node closed and is still telling about.
func (s *Set) Closing() []*Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Group, 0, len(s.closing))
	for _, g := range s.closing {
		out = append(out, g)
	}
	slices.SortFunc(out, func(a, b *Group) int { return strings.Compare(a.id, b.id) })
	return out
}

// ClosingGroup returns a closed group that is still kept, or nil.
func (s *Set) ClosingGroup(id string) *Group {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closing[id]
}

// IsClosing reports whether this node closed the group and still keeps it.
func (g *Group) IsClosing() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.closing != nil
}

// Outgoing is the roster to send to others: the closed roster for a group
// this node closed, otherwise the current one.
func (g *Group) Outgoing() *pb.SignedRoster {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closing != nil {
		return g.closedSR
	}
	return g.signed
}

// Untold lists the members of a closed group that have not received the
// closed roster yet. Empty once the relays are being told.
func (g *Group) Untold() []peer.ID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closing == nil || g.closing.Final || g.closedSR == nil {
		return nil
	}
	var out []peer.ID
	for id := range g.member {
		if id != g.self.ID && !slices.Contains(g.closing.Told, id.String()) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// MarkTold records that a member received the closed roster.
func (g *Group) MarkTold(p peer.ID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closing == nil || !g.member[p] || slices.Contains(g.closing.Told, p.String()) {
		return
	}
	g.closing.Told = append(g.closing.Told, p.String())
	_ = g.saveClosing()
}

// ClosedSince is when the group was closed (zero if it is not).
func (g *Group) ClosedSince() time.Time {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.closing == nil {
		return time.Time{}
	}
	return time.Unix(g.closing.Since, 0)
}

// SetFinal ends the telling of members: the relays come next.
func (g *Group) SetFinal() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closing != nil && !g.closing.Final {
		g.closing.Final = true
		_ = g.saveClosing()
	}
}

// IsFinal reports whether the relays are being told.
func (g *Group) IsFinal() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.closing != nil && g.closing.Final
}

// RelayDone records that a relay needs no (further) closing list, and
// RelaysDone lists those relays.
func (g *Group) RelayDone(p peer.ID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closing != nil && !slices.Contains(g.closing.RelaysDone, p.String()) {
		g.closing.RelaysDone = append(g.closing.RelaysDone, p.String())
		_ = g.saveClosing()
	}
}

func (g *Group) RelaysDone() map[peer.ID]bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := map[peer.ID]bool{}
	if g.closing != nil {
		for _, s := range g.closing.RelaysDone {
			if id, err := peer.Decode(s); err == nil {
				out[id] = true
			}
		}
	}
	return out
}

// NetGroups returns every group the network layer deals with: the node's
// groups and those it closed and is still telling members and relays about.
func (s *Set) NetGroups() []*Group { return append(s.All(), s.Closing()...) }

// NetPeer reports whether the node keeps connections to a peer: a member
// of one of its groups, or a member of a closed group that is yet to be told.
func (s *Set) NetPeer(p peer.ID) bool {
	if s.IsMember(p) {
		return true
	}
	for _, g := range s.Closing() {
		if slices.Contains(g.Untold(), p) {
			return true
		}
	}
	return false
}

// decodeID is peer.Decode with a memory. A roster of a large group names a
// thousand members, and a node reads a new roster for every change of the
// group: reading the same IDs again and again was a tenth of all the work
// while 1,000 simulated nodes joined (2026-12-26).
func decodeID(s string) (peer.ID, error) {
	if v, ok := decoded.Load(s); ok {
		return v.(peer.ID), nil
	}
	id, err := peer.Decode(s)
	if err != nil {
		return "", err
	}
	if len(s) > 128 {
		return id, nil // not a usual ID: not kept, so the memory stays bounded
	}
	if decodedN.Add(1) > 4*MaxMembers {
		decoded.Clear()
		decodedN.Store(0)
	}
	decoded.Store(s, id)
	return id, nil
}

var (
	decoded  sync.Map
	decodedN atomic.Int64
)
