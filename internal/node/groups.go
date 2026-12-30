package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/limits"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// A node can be in several groups at once. Everything it shares is decided
// per group: which models, how much, and whether sharing is paused. Every
// request from a member names its group, and the checks below are made for
// that group only.

// GroupSettings is what the user chose for one group on this computer.
// Other members never see it.
type GroupSettings struct {
	// ShareAll shares every model on this computer with the group, also
	// models added later. When false, only the models chosen for the group
	// are shared; a new group starts with none.
	ShareAll bool `json:"share_all"`
	// Paused stops serving this group; other groups are not affected.
	Paused bool `json:"paused"`
	// NoRequests keeps this computer's own requests away from the group.
	NoRequests bool `json:"no_requests"`
	// MaxConcurrent caps the requests the whole group runs here at once.
	// 0 means no cap of its own.
	MaxConcurrent int `json:"max_concurrent"`
	// Per-member limits: 0 uses the node's default from the config file,
	// -1 means no limit.
	PerPeerConcurrent   int   `json:"per_peer_concurrent"`
	PerPeerRPM          int   `json:"per_peer_requests_per_minute"`
	PerPeerTokensPerDay int64 `json:"per_peer_tokens_per_day"`
}

const kvGroupSettings = "settings"

func (s GroupSettings) valid() error {
	if s.MaxConcurrent < 0 || s.MaxConcurrent > 1024 {
		return errors.New("slots for the group must be 0 to 1024")
	}
	if s.PerPeerConcurrent < -1 || s.PerPeerConcurrent > 1024 {
		return errors.New("requests at once per member must be -1 to 1024")
	}
	if s.PerPeerRPM < -1 || s.PerPeerRPM > 1_000_000 {
		return errors.New("requests per minute per member must be -1 to 1000000")
	}
	if s.PerPeerTokensPerDay < -1 || s.PerPeerTokensPerDay > 1_000_000_000_000 {
		return errors.New("tokens per day per member is out of range")
	}
	return nil
}

// legacyGroupSettings is stored for the group a single-group database held:
// it shared every model, and keeps doing so.
func legacyGroupSettings() []byte {
	raw, _ := json.Marshal(GroupSettings{ShareAll: true})
	return raw
}

// groupCounters are the activity counters that belong to a group.
var groupCounters = []string{StatServedRequests, StatServedIn, StatServedOut, StatUsedRequests, StatUsedIn, StatUsedOut, StatSentBytes, StatRecvBytes}

// backupBeforeGroups copies a single-group database aside before it is
// moved to the several-groups layout, which older builds cannot read.
func backupBeforeGroups(st *store.Store, dataDir string) error {
	if st.GroupsMigrated() {
		return nil
	}
	if _, err := st.GetKV(store.LegacyRosterKey); err != nil {
		return nil // no group to lose
	}
	path := filepath.Join(dataDir, "node.db.before-multigroup")
	if _, err := os.Stat(path); err == nil {
		return os.Chmod(path, 0o600) // an earlier attempt already made it
	}
	if err := st.Backup(path); err != nil {
		return fmt.Errorf("could not write a backup of the database before upgrading it (%s): %w", path, err)
	}
	return os.Chmod(path, 0o600)
}

func (n *Node) groupSettings(groupID string) GroupSettings {
	n.gsMu.Lock()
	defer n.gsMu.Unlock()
	if s, ok := n.gs[groupID]; ok {
		return s
	}
	var s GroupSettings
	raw, err := n.Store.GetKV(store.GroupKey(groupID, kvGroupSettings))
	if errors.Is(err, store.ErrNotFound) {
		n.gs[groupID] = s // nothing chosen yet: nothing shared, no limits of its own
		return s
	}
	if err == nil {
		if err = json.Unmarshal(raw, &s); err == nil {
			err = s.valid()
		}
	}
	if err != nil {
		// Settings that cannot be read may have said "paused" or "do not
		// send my requests there". Until they can be read, or the user
		// saves new ones, the group gets nothing and is sent nothing. Not
		// cached, so the next call reads again.
		n.Log.Error("a group's settings cannot be read; it is paused until they can", "group", group.ShortID(groupID), "err", err)
		return GroupSettings{Paused: true, NoRequests: true}
	}
	n.gs[groupID] = s
	return s
}

// SetGroupSettings stores the user's settings for a group.
func (n *Node) SetGroupSettings(ref string, s GroupSettings) error {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	if err := s.valid(); err != nil {
		return err
	}
	old := n.groupSettings(g.ID())
	raw, _ := json.Marshal(s)
	if err := n.Store.PutKV(store.GroupKey(g.ID(), kvGroupSettings), raw); err != nil {
		return err
	}
	n.gsMu.Lock()
	n.gs[g.ID()] = s
	n.gsMu.Unlock()
	// The members see in their room what changed for them.
	if old.ShareAll != s.ShareAll {
		kind := pb.NoteKind_NOTE_MODEL_UNSHARED
		if s.ShareAll {
			kind = pb.NoteKind_NOTE_MODEL_SHARED
		}
		n.noteEvent(g.ID(), kind, AllModels)
	}
	if old.Paused != s.Paused && !n.Limits.Paused() {
		kind := pb.NoteKind_NOTE_SHARING_RESUMED
		if s.Paused {
			kind = pb.NoteKind_NOTE_SHARING_PAUSED
		}
		n.noteEvent(g.ID(), kind, "")
	}
	// The group may have ended while this ran; its entry must not come back.
	if n.Groups.Get(g.ID()) == nil {
		n.forgetGroup(g.ID())
	}
	return nil
}

// PatchGroupSettings changes only the settings named in patch (JSON field
// names of GroupSettings) and keeps the others as they are stored now. Two
// pages or commands that each change one setting therefore cannot undo each
// other's change with an old copy, for example switch a pause back off.
func (n *Node) PatchGroupSettings(ref string, patch map[string]json.RawMessage) (GroupSettings, error) {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return GroupSettings{}, err
	}
	n.gsPatchMu.Lock()
	defer n.gsPatchMu.Unlock()
	raw, err := n.Store.GetKV(store.GroupKey(g.ID(), kvGroupSettings))
	var s GroupSettings
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		return s, err
	default:
		// Unreadable stored settings may have said "paused" or "do not
		// send my requests there". The change starts from that, as
		// groupSettings does: only a patch that names those two lifts them.
		if json.Unmarshal(raw, &s) != nil || s.valid() != nil {
			s = GroupSettings{Paused: true, NoRequests: true}
		}
	}
	for k, v := range patch {
		var err error
		switch k {
		case "share_all":
			err = json.Unmarshal(v, &s.ShareAll)
		case "paused":
			err = json.Unmarshal(v, &s.Paused)
		case "no_requests":
			err = json.Unmarshal(v, &s.NoRequests)
		case "max_concurrent":
			err = json.Unmarshal(v, &s.MaxConcurrent)
		case "per_peer_concurrent":
			err = json.Unmarshal(v, &s.PerPeerConcurrent)
		case "per_peer_requests_per_minute":
			err = json.Unmarshal(v, &s.PerPeerRPM)
		case "per_peer_tokens_per_day":
			err = json.Unmarshal(v, &s.PerPeerTokensPerDay)
		default:
			return s, fmt.Errorf("unknown group setting %q", manifest.CleanText(k, 40))
		}
		if err != nil {
			return s, fmt.Errorf("bad value for group setting %q", k)
		}
	}
	return s, n.SetGroupSettings(g.ID(), s)
}

// forgetGroup drops what is cached about a group that ended.
func (n *Node) forgetGroup(groupID string) {
	n.gsMu.Lock()
	delete(n.gs, groupID)
	n.gsMu.Unlock()
	_ = n.Store.DeleteKV(store.GroupKey(groupID, kvGroupSettings))
	n.forgetKnown(groupID)
}

// groupLimits returns the limits in force for a group: its own values, or
// the node's defaults where it has none.
func (n *Node) groupLimits(groupID string) limits.Group {
	s := n.groupSettings(groupID)
	l := n.Limits.Defaults(groupID)
	l.Paused, l.MaxConcurrent = s.Paused, s.MaxConcurrent
	pick := func(own, def int64) int64 {
		switch {
		case own < 0:
			return 0
		case own > 0:
			return own
		}
		return def
	}
	l.PerPeerConcurrent = int(pick(int64(s.PerPeerConcurrent), int64(l.PerPeerConcurrent)))
	l.PerPeerRPM = int(pick(int64(s.PerPeerRPM), int64(l.PerPeerRPM)))
	l.PerPeerTokensPerDay = pick(s.PerPeerTokensPerDay, l.PerPeerTokensPerDay)
	return l
}

// sharing says what a group may do with the models on this computer.
type sharing struct {
	all    bool
	models map[string]store.GroupModel
	// unknown: the user's choices could not be read. Nothing is shared,
	// and nothing may be assumed about what the user chose.
	unknown bool
}

func (n *Node) sharing(groupID string) sharing {
	if n.groupSettings(groupID).ShareAll {
		return sharing{all: true}
	}
	m, err := n.Store.GroupModels(groupID)
	if err != nil {
		return sharing{unknown: true} // on an error nothing is shared
	}
	return sharing{models: m}
}

// use reports whether members may send requests to a model.
func (s sharing) use(modelID string) bool { return s.all || s.models[modelID].Use }

// download reports whether members may copy a model's files. The model's
// own "seed" switch must be on as well; the caller checks that.
func (s sharing) download(modelID string) bool { return s.all || s.models[modelID].Download }

// SetGroupModel chooses what a group may do with one model. It has no
// effect while the group is set to share everything.
func (n *Node) SetGroupModel(ref, model string, use, download bool) error {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	id, err := n.resolveLocal(model)
	if err != nil {
		return err
	}
	before := n.sharing(g.ID())
	if err := n.Store.SetGroupModel(g.ID(), string(id), use, download); err != nil {
		return err
	}
	if !before.all && before.use(string(id)) != use {
		kind := pb.NoteKind_NOTE_MODEL_UNSHARED
		if use {
			kind = pb.NoteKind_NOTE_MODEL_SHARED
		}
		n.noteEvent(g.ID(), kind, n.modelLabel(id))
	}
	return nil
}

// ---------- group operations ----------

// GroupCreate starts a group owned by this node. With shareAll the new
// group may use every model here; otherwise it starts with none.
func (n *Node) GroupCreate(name string, shareAll bool) (*group.Group, error) {
	g, err := n.Groups.Create(name, n.Cfg.NodeName, n.Host.Addrs())
	if err != nil {
		return nil, err
	}
	if shareAll {
		err = n.SetGroupSettings(g.ID(), GroupSettings{ShareAll: true})
	}
	return g, err
}

func (n *Node) GroupInvite(ref string, ttl time.Duration, uses int) (token, id string, err error) {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return "", "", err
	}
	return g.CreateInvite(ttl, uses, n.Host.Addrs())
}

// GroupJoin uses an invite. With shareAll the joined group may use every
// model here; otherwise it starts with none.
func (n *Node) GroupJoin(ctx context.Context, token string, shareAll bool) (*group.Group, error) {
	_, inv, err := group.ParseInvite(token)
	if err != nil {
		return nil, err
	}
	if err := n.Host.Join(ctx, token, n.Cfg.NodeName); err != nil {
		return nil, err
	}
	g := n.Groups.Get(inv.GroupId)
	if g == nil {
		return nil, errors.New("joined, but the group is gone again")
	}
	if shareAll {
		err = n.SetGroupSettings(g.ID(), GroupSettings{ShareAll: true})
	}
	return g, err
}

// GroupLeave leaves a group, or closes it if this node owns it. Everything
// kept about the group goes: members, invites, sharing and messages.
//
// A member that leaves just forgets the group. An owner that closes a
// group has others to tell: the members, so their computers drop the group
// and say why, and the group's relays, so a relay limited to listed groups
// stops serving the former members. Those that cannot be reached now are
// tried again later (closeLoop): members for a week, relays for a month.
// With now set, nothing is tried again.
func (n *Node) GroupLeave(ref string, now bool) error {
	if g := n.Groups.ClosingGroup(ref); g != nil {
		// Already closed: "now" ends the telling.
		if now {
			n.finishClose(g, true)
		}
		return nil
	}
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	if !g.IsOwner() {
		return n.Groups.Leave(g.ID())
	}
	// The change makes the network layer send the closed roster to every
	// connected member before this returns.
	if _, err := n.Groups.Close(g.ID()); err != nil {
		return err
	}
	if g := n.Groups.ClosingGroup(g.ID()); g != nil {
		n.Host.TellClosed(g)
		n.finishClose(g, now)
	}
	return nil
}

// finishClose moves a closed group one step on: once every member was
// told, or a week passed, the relays are shown the closing list; once
// every relay has it, or a month passed, the group is forgotten. With
// force it is forgotten after one attempt at the relays.
func (n *Node) finishClose(g *group.Group, force bool) {
	n.closeMu.Lock()
	defer n.closeMu.Unlock()
	if n.Groups.ClosingGroup(g.ID()) == nil {
		return
	}
	age := time.Since(g.ClosedSince())
	if !force && !g.IsFinal() && len(g.Untold()) > 0 && age < group.CloseTellFor {
		return
	}
	if !g.IsFinal() {
		g.SetFinal()
		n.Log.Info("a closed group: its relays are told now", "group", group.ShortID(g.ID()), "members_not_told", len(g.Untold()))
	}
	if n.Host.RelayClose(g) || force || age > group.CloseKeepFor {
		if err := n.Groups.Leave(g.ID()); err != nil {
			n.Log.Warn("a closed group could not be forgotten", "err", err)
		}
	}
}

// closeLoop goes on telling the members and relays of closed groups, and
// keeps the lists for relays of this node's own groups fresh.
func (n *Node) closeLoop(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		for _, g := range n.Groups.Closing() {
			n.finishClose(g, false)
		}
		for _, g := range n.Groups.All() {
			if g.RefreshMemberList() {
				n.Log.Info("signed a fresh member list for relays", "group", group.ShortID(g.ID()))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// ClosingView is a group this node closed and still tells others about.
type ClosingView struct {
	ID      string `json:"group_id"`
	Name    string `json:"name"`
	Since   int64  `json:"since"`
	Waiting int    `json:"members_waiting"` // members not told yet
	Relays  bool   `json:"relays_waiting"`  // the relays are being told
	Until   int64  `json:"until"`           // when this node stops trying
}

func (n *Node) closingViews() []ClosingView {
	var out []ClosingView
	for _, g := range n.Groups.Closing() {
		v := ClosingView{ID: g.ID(), Name: g.Name(), Since: g.ClosedSince().Unix(), Waiting: len(g.Untold()), Relays: g.IsFinal()}
		if v.Relays {
			v.Until = g.ClosedSince().Add(group.CloseKeepFor).Unix()
		} else {
			v.Until = g.ClosedSince().Add(group.CloseTellFor).Unix()
		}
		out = append(out, v)
	}
	return out
}

// ---------- groups that ended for this node ----------

// EndedGroup tells the user that a group is gone: its owner closed it or
// removed this computer. It stays until the user dismisses it.
type EndedGroup struct {
	ID     string `json:"group_id"`
	Name   string `json:"name"`
	Closed bool   `json:"closed"` // false: this computer was removed
	At     int64  `json:"at"`
}

const (
	kvEnded  = "ended_groups"
	maxEnded = 32
)

func (n *Node) EndedGroups() []EndedGroup {
	var out []EndedGroup
	if raw, err := n.Store.GetKV(kvEnded); err == nil {
		_ = json.Unmarshal(raw, &out)
	}
	return out
}

func (n *Node) groupEnded(groupID, name string, closed bool) {
	n.endedMu.Lock()
	defer n.endedMu.Unlock()
	// The name was chosen by the group's owner: cleaned before it is kept.
	list := append(n.EndedGroups(), EndedGroup{ID: groupID, Name: manifest.CleanText(name, 64), Closed: closed, At: time.Now().Unix()})
	if len(list) > maxEnded {
		list = list[len(list)-maxEnded:]
	}
	raw, _ := json.Marshal(list)
	_ = n.Store.PutKV(kvEnded, raw)
}

// DismissEnded removes one notice (by group ID), or all with an empty ID.
func (n *Node) DismissEnded(groupID string) error {
	n.endedMu.Lock()
	defer n.endedMu.Unlock()
	var keep []EndedGroup
	for _, e := range n.EndedGroups() {
		if groupID != "" && e.ID != groupID {
			keep = append(keep, e)
		}
	}
	raw, _ := json.Marshal(keep)
	return n.Store.PutKV(kvEnded, raw)
}

func (n *Node) GroupInvites(ref string) ([]store.Invite, error) {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return nil, err
	}
	return g.Invites()
}

func (n *Node) GroupRevoke(ref, inviteID string) error {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	return g.RevokeInvite(inviteID)
}

// GroupRelayAdd adds relay addresses to a group's signed relay list.
func (n *Node) GroupRelayAdd(ref string, addrs []string) error {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	have := g.Relays()
	seen := map[string]bool{}
	for _, a := range have {
		seen[a] = true
	}
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a != "" && !seen[a] {
			seen[a] = true
			have = append(have, a)
		}
	}
	return g.SetRelays(have)
}

// GroupRelayRemove removes a relay from a group's list, by its ID or by one
// of its addresses.
func (n *Node) GroupRelayRemove(ref, which string) error {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	which = strings.TrimSpace(which)
	var keep []string
	for _, a := range g.Relays() {
		if a != which && !strings.HasSuffix(a, "/p2p/"+which) {
			keep = append(keep, a)
		}
	}
	if len(keep) == len(g.Relays()) {
		return errors.New("no such relay in the group's list")
	}
	return g.SetRelays(keep)
}

// GroupRemove removes a member from a group. Its rights in that group end
// on this node at once and its running requests in that group are stopped;
// other members follow when they receive the new roster. The connection is
// closed only if the peer is in no other group of this node.
func (n *Node) GroupRemove(ref, peerID string) error {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	p, err := peer.Decode(peerID)
	if err != nil {
		return fmt.Errorf("bad peer id: %w", err)
	}
	_, err = g.Remove(p)
	return err
}

// ---------- what the status shows about a group ----------

// SharedModel is one local model as one group sees it.
type SharedModel struct {
	ID       string   `json:"model_id"`
	Names    []string `json:"names"`
	Use      bool     `json:"use"`      // members may send requests to it
	Download bool     `json:"download"` // members may copy its files
	Serving  bool     `json:"serving"`  // loaded now
	Seeding  bool     `json:"seeding"`  // the model's own download switch
}

// GroupView is one group in the status output.
type GroupView struct {
	ID      string           `json:"group_id"`
	Short   string           `json:"short"` // end of the ID, to tell groups with one name apart
	Name    string           `json:"name"`
	Owned   bool             `json:"owned"` // this node owns the group
	Members []PeerView       `json:"members"`
	Online  int              `json:"online"` // other members connected now
	Relays  []string         `json:"relays,omitempty"`
	Set     GroupSettings    `json:"settings"`
	Limits  limits.Group     `json:"limits"` // the limits in force
	Active  int              `json:"active"` // requests of this group running now
	Unread  int              `json:"unread_notes"`
	Models  []SharedModel    `json:"models"`
	Totals  map[string]int64 `json:"totals,omitempty"`
	// Counters per UTC day for the last StatDays days.
	Daily map[string]map[string]int64 `json:"daily,omitempty"`
}

func (n *Node) groupView(g *group.Group, locals []*ModelView, totals map[string]map[string]int64) GroupView {
	r := g.Roster()
	v := GroupView{ID: g.ID(), Short: group.ShortID(g.ID()), Owned: g.IsOwner(), Set: n.groupSettings(g.ID()),
		Limits: n.groupLimits(g.ID()), Active: n.Limits.GroupActive(g.ID()), Members: []PeerView{}, Models: []SharedModel{}}
	if r == nil {
		return v
	}
	v.Name = manifest.CleanText(r.Name, 64)
	owner, _ := group.OwnerOf(r.GroupId)
	for _, m := range r.Members {
		id, _ := peer.Decode(m.PeerId)
		on := id != n.ID.ID && n.Host.Connected(id)
		if on {
			v.Online++
		}
		v.Members = append(v.Members, PeerView{ID: m.PeerId, Name: manifest.CleanText(m.Name, 64), Connected: on,
			Relayed: on && n.Host.IsRelayed(id), Owner: id == owner, Self: id == n.ID.ID})
	}
	sort.Slice(v.Members, func(i, j int) bool { return v.Members[i].ID < v.Members[j].ID })
	for _, a := range r.Relays {
		v.Relays = append(v.Relays, manifest.CleanText(a, 256))
	}
	sh := n.sharing(g.ID())
	for _, m := range locals {
		if !m.Complete {
			continue
		}
		v.Models = append(v.Models, SharedModel{ID: m.ID, Names: m.Names, Use: sh.use(m.ID), Download: sh.download(m.ID),
			Serving: m.Serving, Seeding: m.Seeding})
	}
	v.Unread = n.unreadNotes(g.ID())
	v.Totals = totals[g.ID()]
	v.Daily, _ = n.Store.GroupCountersSince(g.ID(), time.Now().AddDate(0, 0, -(StatDays-1)))
	return v
}
