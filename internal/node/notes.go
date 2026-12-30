package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// Messages between group members ("notes" in the code, to keep them apart
// from the chat messages sent to a model).
//
// A note goes to the group's room or to one member. Its author signs it.
// Nothing is kept on a server or a relay:
//   - a room note is sent to every member that is online; a member that was
//     offline asks the others for what it lacks when it comes back;
//   - a note to one member stays on its author's computer until that member
//     is online, and is never given to anyone else.
//
// The text of a note is never logged.
const (
	noteSigDomain = app.Name + "/note/v1\n"
	// NoteKeep is how long a note is kept, offered to others and retried,
	// unless the user chose another time (SetNoteKeepDays): between
	// NoteKeepMinDays and NoteKeepMaxDays. Each computer decides this for
	// its own copies.
	NoteKeep        = 30 * 24 * time.Hour
	NoteKeepMinDays = 1
	NoteKeepMaxDays = 365
	// NoteMaxAbout is the longest subject of a note that has one, in bytes.
	NoteMaxAbout = 120
	// NoteMaxShare is the most notes one shared chat is cut into.
	NoteMaxShare = 60
	// kvNoteKeep stores the user's choice, in days.
	kvNoteKeep = "notes_keep_days"
	// NoteMaxText is the longest text of one note, in bytes.
	NoteMaxText = 3000
	// noteMaxPerSender bounds what one member can make this node store, per
	// conversation.
	noteMaxPerSender = 2000
	// noteFuture is how far ahead of our clock an author's clock may be.
	noteFuture = 10 * time.Minute
)

// notes is the state of the messenger inside a Node.
type notes struct {
	mu    sync.Mutex
	rev   int64         // changes whenever stored notes change
	wake  chan struct{} // closed on every change
	peers map[peer.ID]*notePeer
	queue map[peer.ID]*noteQueueOf // room notes to pass on
	held  int                      // entries in the holds tables of all members together
	// authors bounds how fast room notes of one author are taken from
	// members that pass them on.
	authors map[string]*notePeer
	seen    seenNotes
	refused seenNotes // notes that were not taken and never will be
	storing storingNotes
	// Room notes that members offered and this node lacks (ADR 0009).
	wanted   map[string]*wantedNote
	wantOf   map[peer.ID]int  // entries of wanted by the member that offered first
	wantRun  bool             // wantLoop is running
	wantBusy map[peer.ID]bool // members asked for offered notes right now
	// roundBusy: members with whom an exchange started by the timer
	// (noteRound) is still going on. The timer does not wait for them
	// and does not start a second exchange with them.
	roundBusy map[peer.ID]bool
	eagerSalt [8]byte
	puts      chan *putReq // notes that wait to be stored, see putNotes
	stop      chan struct{}
	ready     chan struct{} // closed when the host exists
	closed    bool
	keep      atomic.Int64 // days notes are kept
	// lastSent is the time of the newest message written here.
	lastSent atomic.Int64
	// noLines switches the lines about the group off. Only tests set it:
	// those written before the lines existed count the written messages.
	noLines atomic.Bool

	// members is, for each group this computer owns, who was in it when
	// it last looked: the difference becomes "added" and "removed" lines
	// in the room.
	membersMu sync.Mutex
	members   map[string]map[string]string

	// groupMu keeps storing a note and deleting a group's notes apart. A
	// group's gen changes each time its notes are deleted; a note checked
	// under an earlier gen is not stored. broken marks a group whose last
	// deletion failed: nothing of it is stored or handed out until that
	// succeeds. brokenAll means the notes of groups this computer has left
	// could not be deleted: then messages are off for every group.
	groupMu   sync.RWMutex
	gens      map[string]int64
	broken    map[string]bool
	brokenAll bool
	// followed: the stored notes were brought in line with exactly the
	// groups in followSig, and nothing failed.
	followed  bool
	followSig string
}

// notePeer holds what we track per member: one exchange at a time, and how
// much it may send us.
type notePeer struct {
	work     sync.Mutex // one flush or sync with this peer at a time
	tokens   float64    // notes of its own it may still push
	passed   float64    // room notes of other members it may still pass on
	refilled time.Time
	lastSync time.Time // last time it asked us for the room
	lastWant time.Time // last time it asked us for notes by ID
	syncs    int       // room syncs we started with it
	noPrints bool      // it does not answer summaries (ADR 0009)
}

// refill adds what the member may send since it was last looked at. The
// caller holds notes.mu.
func (np *notePeer) refill(now time.Time) {
	if since := now.Sub(np.refilled).Seconds(); since > 0 {
		np.tokens = min(np.tokens+since*notePerSecond, noteBurst)
		np.passed = min(np.passed+since*notePassPerSecond, notePassBurst)
		np.refilled = now
	}
}

const (
	noteBurst     = 300
	notePerSecond = 5
	// A member also passes on room notes of other members (in a large
	// group that is how the room travels). Those are bounded separately,
	// and what each author can make this node store is bounded as before.
	notePassBurst     = 1000
	notePassPerSecond = 20
	// noteQueue is the most notes that wait to be passed on to one member;
	// what does not fit reaches it when it next asks for what it lacks.
	noteQueue = 4000
	// noteDials is how many members with a message waiting for them are
	// dialled in one round.
	noteDials      = 8
	noteSyncEvery  = 2 * time.Second
	noteTick       = 30 * time.Second
	noteSyncTicks  = 10 // room sync with every connected member each 5 minutes
	noteSyncRounds = 40
	noteSyncPeers  = 3 // links asked for the room in one round
)

// Time limits against a member that answers slowly on purpose. They are
// variables only so that tests can shorten them; nothing else sets them.
var (
	// noteSyncTime is the longest a room sync with one member takes, all
	// its groups and requests together.
	noteSyncTime = 60 * time.Second
	// noteRoundWait is the longest a round of the timer waits for the
	// members it asked. What is not done by then goes on by itself.
	noteRoundWait = 30 * time.Second
)

func (n *Node) initNotes() {
	n.notes = &notes{rev: time.Now().UnixMilli(), wake: make(chan struct{}), peers: map[peer.ID]*notePeer{}, queue: map[peer.ID]*noteQueueOf{}, authors: map[string]*notePeer{},
		stop: make(chan struct{}), ready: make(chan struct{}), gens: map[string]int64{}, broken: map[string]bool{},
		members: map[string]map[string]string{}, puts: make(chan *putReq, 256),
		wanted: map[string]*wantedNote{}, wantOf: map[peer.ID]int{}, wantBusy: map[peer.ID]bool{}, roundBusy: map[peer.ID]bool{}}
	_, _ = rand.Read(n.notes.eagerSalt[:])
	n.loadNoteKeep()
	go n.putLoop()
}

// loadNoteKeep reads the user's choice of how long notes are kept; without
// one, or with one that is out of range, it is the default.
func (n *Node) loadNoteKeep() {
	days := int64(NoteKeep / (24 * time.Hour))
	if raw, err := n.Store.GetKV(kvNoteKeep); err == nil {
		if d, err := strconv.Atoi(string(raw)); err == nil && d >= NoteKeepMinDays && d <= NoteKeepMaxDays {
			days = int64(d)
		}
	}
	n.notes.keep.Store(days)
}

func (n *Node) startNotes() {
	close(n.notes.ready)
	go n.noteLoop()
}

func (n *Node) stopNotes() {
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	if !n.notes.closed {
		n.notes.closed = true
		close(n.notes.stop)
	}
}

func (n *Node) notePeer(p peer.ID) *notePeer {
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	np := n.notes.peers[p]
	if np == nil {
		np = &notePeer{tokens: noteBurst, passed: notePassBurst, refilled: time.Now()}
		n.notes.peers[p] = np
	}
	return np
}

// noteChanged wakes every page that waits for new messages.
func (n *Node) noteChanged() {
	n.notes.mu.Lock()
	n.notes.rev++
	close(n.notes.wake)
	n.notes.wake = make(chan struct{})
	n.notes.mu.Unlock()
}

// NotesWait returns the current revision as soon as it differs from rev, or
// when ctx ends.
func (n *Node) NotesWait(ctx context.Context, rev int64) int64 {
	for {
		n.notes.mu.Lock()
		cur, ch := n.notes.rev, n.notes.wake
		n.notes.mu.Unlock()
		if cur != rev {
			return cur
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return cur
		case <-n.notes.stop:
			return cur
		}
	}
}

// ---------- text ----------

// CleanNoteText makes typed text fit to send: line ends become "\n", tabs
// become spaces, and control and text-direction characters are removed.
func CleanNoteText(s string) string {
	s = strings.ToValidUTF8(s, "")
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '\n':
			return r
		case r == '\t', r == '\r', r == 0x2028, r == 0x2029:
			return ' '
		case manifest.IsUnsafeRune(r):
			return -1
		}
		return r
	}, s)
	return strings.TrimSpace(s)
}

// validAbout reports whether s can be the subject of a note: short, one
// line, and exactly what manifest.CleanText leaves of it.
func validAbout(s string) bool {
	return s != "" && len(s) <= NoteMaxAbout && utf8.ValidString(s) && !strings.ContainsAny(s, "\n\r") && manifest.CleanText(s, NoteMaxAbout) == s
}

// noteKinds names each kind for the page.
var noteKinds = map[pb.NoteKind]string{
	pb.NoteKind_NOTE_TEXT: "", pb.NoteKind_NOTE_MEMBER_ADDED: "member_added", pb.NoteKind_NOTE_MEMBER_REMOVED: "member_removed",
	pb.NoteKind_NOTE_MODEL_SHARED: "model_shared", pb.NoteKind_NOTE_MODEL_UNSHARED: "model_unshared",
	pb.NoteKind_NOTE_SHARING_PAUSED: "sharing_paused", pb.NoteKind_NOTE_SHARING_RESUMED: "sharing_resumed",
	pb.NoteKind_NOTE_QUESTION: "question", pb.NoteKind_NOTE_ANSWER: "answer",
	pb.NoteKind_NOTE_CHAT_USER: "chat_user", pb.NoteKind_NOTE_CHAT_MODEL: "chat_model",
}

// AllModels is the subject of a "shared" or "unshared" line that is about
// every model of the author's computer.
const AllModels = "*"

// memberAbout splits the subject of a member line: a peer ID, then the
// name the member had.
func memberAbout(about string) (peer.ID, string, bool) {
	id, name, _ := strings.Cut(about, " ")
	p, err := peer.Decode(id)
	if err != nil || p.String() != id {
		return "", "", false
	}
	return p, name, true
}

// validNoteShape checks that a note's fields fit its kind. owner is the
// owner of the note's group.
func validNoteShape(nt *pb.Note, from, owner peer.ID) bool {
	switch nt.Kind {
	case pb.NoteKind_NOTE_TEXT:
		return nt.About == "" && validNoteText(nt.Text)
	case pb.NoteKind_NOTE_MEMBER_ADDED, pb.NoteKind_NOTE_MEMBER_REMOVED:
		// Only the owner decides who is in the group, so only the owner's
		// word about it is shown.
		_, _, ok := memberAbout(nt.About)
		return ok && from == owner && nt.To == "" && nt.Text == "" && validAbout(nt.About)
	case pb.NoteKind_NOTE_MODEL_SHARED, pb.NoteKind_NOTE_MODEL_UNSHARED:
		return nt.To == "" && nt.Text == "" && validAbout(nt.About)
	case pb.NoteKind_NOTE_SHARING_PAUSED, pb.NoteKind_NOTE_SHARING_RESUMED:
		return nt.To == "" && nt.Text == "" && nt.About == ""
	case pb.NoteKind_NOTE_QUESTION, pb.NoteKind_NOTE_ANSWER:
		return nt.To == "" && validNoteText(nt.Text) && validAbout(nt.About)
	case pb.NoteKind_NOTE_CHAT_USER, pb.NoteKind_NOTE_CHAT_MODEL:
		return validNoteText(nt.Text) && validAbout(nt.About)
	}
	return false
}

// validNoteText reports whether text is exactly what CleanNoteText produces
// and within the size limit. A note from a peer must pass unchanged, because
// its signature covers the text.
func validNoteText(s string) bool {
	return s != "" && len(s) <= NoteMaxText && utf8.ValidString(s) && CleanNoteText(s) == s
}

// ---------- checking a note ----------

// noteKey names a note everywhere: in the store, in acknowledgements and in
// the lists members exchange. It is a hash of the signed bytes, not the ID
// the author chose, so a member cannot make its own note stand in for
// someone else's by reusing an ID.
func noteKey(note []byte) []byte {
	sum := sha256.Sum256(note)
	return sum[:p2p.NoteIDLen]
}

// parseNote checks everything about a signed note that does not depend on
// who is in the group: its shape, its size, its time and its signature.
func parseNote(sn *pb.SignedNote, sc noteScope, now time.Time) (*pb.Note, peer.ID, error) {
	gid := sc.group
	// Fields we do not know are not covered by the signature and would be
	// stored and passed on, so a note that carries any is refused.
	if sn == nil || len(sn.Note) == 0 || len(sn.Note)+len(sn.Signature) > p2p.MaxNoteBytes || len(sn.ProtoReflect().GetUnknown()) > 0 {
		return nil, "", errors.New("note: bad size")
	}
	var nt pb.Note
	if err := proto.Unmarshal(sn.Note, &nt); err != nil || len(nt.ProtoReflect().GetUnknown()) > 0 {
		return nil, "", errors.New("note: not decodable")
	}
	if len(nt.Id) != p2p.NoteIDLen {
		return nil, "", errors.New("note: bad id")
	}
	if gid == "" || nt.GroupId != gid {
		return nil, "", errors.New("note: for another group")
	}
	from, err := peer.Decode(nt.From)
	if err != nil || from.String() != nt.From {
		return nil, "", errors.New("note: bad author")
	}
	owner, _ := group.OwnerOf(gid)
	if !validNoteShape(&nt, from, owner) {
		return nil, "", errors.New("note: bad content")
	}
	sent := time.UnixMilli(nt.SentUnixMs)
	// Nothing written before this group was created belongs to it.
	if sent.After(now.Add(noteFuture)) || nt.SentUnixMs < sc.notBefore {
		return nil, "", errors.New("note: time out of range")
	}

	if nt.To != "" {
		to, err := peer.Decode(nt.To)
		if err != nil || to.String() != nt.To || to == from {
			return nil, "", errors.New("note: bad receiver")
		}
	}
	if err := identity.Verify(from, noteSigDomain, sn.Note, sn.Signature); err != nil {
		return nil, "", errors.New("note: bad signature")
	}
	// Older than this computer keeps notes: never taken, and no fault of
	// the sender, whose own setting may be longer. The author is returned
	// so that the caller can tell the sender to stop offering it.
	if sent.Before(now.Add(-sc.keep)) {
		return nil, from, errNoteOld
	}
	return &nt, from, nil
}

// errNoteOld is parseNote's answer to a note older than this computer
// keeps notes.
var errNoteOld = errors.New("note: older than notes are kept here")

// keepNote stores a checked note. conv is the conversation it belongs to.
// It reports whether the sender should stop offering it, and whether it is new.
func (n *Node) keepNote(sc noteScope, sn *pb.SignedNote, nt *pb.Note, from peer.ID, conv string) (settled, fresh bool) {
	s, f := n.keepNotes(sc, []keepItem{{sn: sn, nt: nt, from: from, conv: conv}})
	return s[0], f[0]
}

// keepItem is one checked note and the conversation it belongs to.
type keepItem struct {
	sn   *pb.SignedNote
	nt   *pb.Note
	from peer.ID
	conv string
	// charged: the note was counted against its author's rate because
	// another member brought it (authorMay).
	charged bool
}

// keepNotes stores checked notes of one group, all in one write. For each
// it reports what keepNote reports.
func (n *Node) keepNotes(sc noteScope, items []keepItem) (settled, fresh []bool) {
	settled, fresh = make([]bool, len(items)), make([]bool, len(items))
	var recs []store.Note
	var at []int
	var keys []string
	for i, it := range items {
		key := noteKey(it.sn.Note)
		sk := seenKey(key, sc.gen)
		if n.notes.seen.has(sk) {
			settled[i] = true
			continue
		}
		// The same note, from another member, is being stored right now.
		// It is not new to this node; whether the sender may stop
		// offering it is known once that write is done, so it is left
		// unsettled and the sender offers it again if it has to.
		if !n.notes.storing.start(sk) {
			continue
		}
		// Store only the two checked fields.
		raw, err := proto.Marshal(&pb.SignedNote{Note: it.sn.Note, Signature: it.sn.Signature})
		if err != nil {
			n.notes.storing.done(sk)
			continue
		}
		recs = append(recs, store.Note{ID: key, Group: it.nt.GroupId, Conv: it.conv, Sender: it.nt.From,
			SentMs: it.nt.SentUnixMs, Text: it.nt.Text, Raw: raw, Mine: it.from == n.ID.ID, Kind: int(it.nt.Kind), About: it.nt.About})
		at = append(at, i)
		keys = append(keys, sk)
	}
	if len(recs) == 0 {
		return
	}
	states, err := n.putNotes(sc, recs)
	defer func() {
		for _, sk := range keys {
			n.notes.storing.done(sk)
		}
	}()
	if err != nil {
		n.Log.Debug("messages were not stored", "count", len(recs), "err", err)
		return
	}
	for j, st := range states {
		// Refused means the user deleted that part of the conversation or
		// the author is over its limit: either way it will never be taken.
		settled[at[j]] = true
		fresh[at[j]] = st == store.NoteNew
		if st != store.NoteRefused {
			n.notes.seen.add(keys[j])
		} else {
			n.notes.refused.add(keys[j])
		}
	}
	return
}

// kvNotesMarker remembers, per group, which instance of the group its
// stored notes were written in: the time the group was created.
const kvNotesMarker = "notes"

// noteScope is the group a note is checked against, read at one moment.
type noteScope struct {
	group     string
	gen       int64
	notBefore int64 // when the group was created, in milliseconds; 0 if unknown
	keep      time.Duration
}

// noteScope returns the scope of one of this computer's groups, or an empty
// scope if it is not in that group or the group's notes could not be
// brought in line with it.
func (n *Node) noteScope(groupID string) noteScope {
	n.notes.groupMu.RLock()
	defer n.notes.groupMu.RUnlock()
	g := n.Groups.Get(groupID)
	if g == nil || n.notes.brokenAll || n.notes.broken[groupID] {
		return noteScope{gen: n.notes.gens[groupID]}
	}
	return noteScope{group: groupID, gen: n.notes.gens[groupID], notBefore: g.CreatedMs(), keep: n.noteKeep()}
}

// noteGroup resolves what the user named and returns that group's scope.
func (n *Node) noteGroup(ref string) (*group.Group, noteScope, error) {
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return nil, noteScope{}, err
	}
	sc := n.noteScope(g.ID())
	if sc.group == "" {
		return nil, sc, errors.New("messages are switched off for this group until its old messages are deleted; see the log")
	}
	return g, sc, nil
}

// putNote stores a note unless its group ended or was reset since the note
// was checked.
func (n *Node) putNote(sc noteScope, rec store.Note) (bool, error) {
	st, err := n.putNotes(sc, []store.Note{rec})
	if err != nil {
		return false, err
	}
	return st[0] != store.NoteRefused, nil
}

// putReq is notes of one group that wait to be stored.
type putReq struct {
	sc   noteScope
	recs []store.Note
	out  chan putRes
}

type putRes struct {
	states []int
	err    error
}

// putNotes is putNote for several notes of one group. It waits until
// they are stored (or not).
//
// All storing goes through one place (putLoop), which writes everything
// that is waiting in one transaction. In a busy room notes arrive from
// several members at the same moment; each write to the disk waits for
// the disk, and one write for all that came meanwhile is far less waiting
// than one write each.
func (n *Node) putNotes(sc noteScope, recs []store.Note) ([]int, error) {
	req := &putReq{sc: sc, recs: recs, out: make(chan putRes, 1)}
	select {
	case n.notes.puts <- req:
	case <-n.notes.stop:
		return nil, errors.New("the node is stopping")
	}
	select {
	case r := <-req.out:
		return r.states, r.err
	case <-n.notes.stop:
		return nil, errors.New("the node is stopping")
	}
}

func (n *Node) putLoop() {
	for {
		var batch []*putReq
		select {
		case <-n.notes.stop:
			return
		case req := <-n.notes.puts:
			batch = append(batch, req)
		}
	more:
		for len(batch) < 256 {
			select {
			case req := <-n.notes.puts:
				batch = append(batch, req)
			default:
				break more
			}
		}
		n.putBatch(batch)
	}
}

func (n *Node) putBatch(batch []*putReq) {
	n.notes.groupMu.RLock()
	defer n.notes.groupMu.RUnlock()
	var recs []store.Note
	var ok []*putReq
	for _, req := range batch {
		sc := req.sc
		// A group that ended or was reset since the notes were checked
		// takes nothing.
		if sc.group == "" || n.notes.brokenAll || n.notes.broken[sc.group] || sc.gen != n.notes.gens[sc.group] || n.Groups.Get(sc.group) == nil {
			req.out <- putRes{err: errors.New("the group changed")}
			continue
		}
		ok = append(ok, req)
		recs = append(recs, req.recs...)
	}
	if len(ok) == 0 {
		return
	}
	states, err := n.Store.PutNotes(recs, noteMaxPerSender)
	for _, req := range ok {
		if err != nil {
			req.out <- putRes{err: err}
			continue
		}
		req.out <- putRes{states: states[:len(req.recs)]}
		states = states[len(req.recs):]
	}
}

// notesFollowGroups runs at start, after every change of a group and on a
// timer. It keeps the stored notes in line with the groups this computer is
// in:
//   - notes of a group it is no longer in (left, removed, or closed) are
//     deleted at once;
//   - if a group is not the instance its notes were written in (an owner
//     closed a group and a group with the same ID exists again), that
//     group's notes are deleted.
//
// It fails closed: if a deletion fails, nothing of that group (or, for the
// first kind, of any group) is stored or handed out until a later run
// succeeds.
func (n *Node) notesFollowGroups() {
	// It runs after every change of a roster, and in a large group rosters
	// change all the time. If the groups are the ones they were when it
	// last ran through, there is nothing to do: notes of other groups
	// cannot have been stored since (putBatch).
	var sigs []string
	for _, g := range n.Groups.All() {
		sigs = append(sigs, g.ID()+":"+strconv.FormatInt(g.CreatedMs(), 10))
	}
	sort.Strings(sigs)
	sig := strings.Join(sigs, ",")
	n.notes.groupMu.RLock()
	same := n.notes.followed && n.notes.followSig == sig
	n.notes.groupMu.RUnlock()
	if same {
		return
	}
	n.notes.groupMu.Lock()
	defer n.notes.groupMu.Unlock()
	n.notes.followed = false
	changed := false
	current := map[string]bool{}
	var ids []string
	sigs = nil
	for _, g := range n.Groups.All() {
		id := g.ID()
		current[id] = true
		ids = append(ids, id)
		cur := strconv.FormatInt(g.CreatedMs(), 10)
		sigs = append(sigs, id+":"+cur)
		key := store.GroupKey(id, kvNotesMarker)
		was, err := n.Store.GetKV(key)
		if err == nil && string(was) == cur && !n.notes.broken[id] {
			continue
		}
		// No marker, another instance, or an unreadable marker: start empty.
		n.notes.gens[id]++
		gone, err := n.Store.ResetGroupNotes(id, key, []byte(cur))
		if err != nil {
			n.notes.broken[id] = true
			n.Log.Error("old messages of a group were not deleted; messages are off for that group until this works", "group", group.ShortID(id), "err", err)
			continue
		}
		delete(n.notes.broken, id)
		if gone > 0 {
			n.Log.Info("messages of an earlier group with the same ID deleted", "group", group.ShortID(id), "count", gone)
			changed = true
		}
	}
	// A note that was checked while its group still existed must not be
	// stored after the group ended.
	for id := range n.notes.gens {
		if !current[id] {
			n.notes.gens[id]++
			delete(n.notes.broken, id)
		}
	}
	gone, err := n.Store.PruneNotesNotIn(ids)
	if err != nil {
		if !n.notes.brokenAll {
			n.Log.Error("messages of groups this computer has left were not deleted; messages are off until this works", "err", err)
		}
		n.notes.brokenAll = true
		return
	}
	if n.notes.brokenAll {
		n.notes.brokenAll = false
		changed = true
	}
	if gone > 0 {
		n.Log.Info("messages of groups this computer is no longer in deleted", "count", gone)
		changed = true
	}
	// Everything is in line, for exactly the groups worked through above.
	if len(n.notes.broken) == 0 {
		sort.Strings(sigs)
		n.notes.followed, n.notes.followSig = true, strings.Join(sigs, ",")
	}
	if changed {
		n.noteChanged()
	}
}

// noteGroupOf reads the group a pushed note names, without checking
// anything else about it.
func noteGroupOf(sn *pb.SignedNote) string {
	if sn == nil || len(sn.Note) == 0 || len(sn.Note) > p2p.MaxNoteBytes {
		return ""
	}
	var nt pb.Note
	if proto.Unmarshal(sn.Note, &nt) != nil {
		return ""
	}
	return nt.GroupId
}

// ---------- what we offer to members ----------

// Notes takes notes a member pushed: its own room notes and its notes to us.
// Each note names its group; it is taken only if the sender is in that
// group now.
func (s *services) Notes(remote peer.ID, in []*pb.SignedNote) ([][]byte, pb.ErrorCode) {
	n := s.node()
	if !n.Groups.IsMember(remote) {
		return nil, pb.ErrorCode_NOT_MEMBER
	}
	np := n.notePeer(remote)
	n.notes.mu.Lock()
	now := time.Now()
	np.refill(now)
	n.notes.mu.Unlock()
	// take charges one note to the sender: against what it may write
	// itself, or against what it may pass on.
	take := func(own bool) bool {
		n.notes.mu.Lock()
		defer n.notes.mu.Unlock()
		left := &np.passed
		if own {
			left = &np.tokens
		}
		if *left < 1 {
			return false
		}
		*left--
		return true
	}
	var have [][]byte
	changed := false
	taken := 0
	scopes := map[string]noteScope{}
	var fresh []queuedNote
	pend := map[string][]keepItem{}
	for _, sn := range in {
		if !take(noteAuthor(sn) == remote.String()) {
			if taken == 0 {
				return nil, pb.ErrorCode_RATE_LIMITED
			}
			break // the rest is offered again later
		}
		taken++
		gid := noteGroupOf(sn)
		sc, seen := scopes[gid]
		if !seen {
			// An empty scope: this node is not in that group, or the
			// sender is not. Both look the same to the sender.
			if n.Groups.Member(gid, remote) != nil {
				sc = n.noteScope(gid)
			}
			scopes[gid] = sc
		}
		if sc.group == "" {
			continue
		}
		// A note that is stored here is not checked again: in a large
		// group the same room note comes from several members.
		if sn != nil && n.notes.seen.has(seenKey(noteKey(sn.Note), sc.gen)) {
			if noteAuthor(sn) != remote.String() {
				n.holds(remote, sn)
			}
			have = append(have, noteKey(sn.Note))
			continue
		}
		charged := false
		nt, from, err := parseNote(sn, sc, now)
		// A note older than this computer keeps notes is never taken: the
		// sender is told to stop offering it.
		if errors.Is(err, errNoteOld) {
			have = append(have, noteKey(sn.Note))
			continue
		}
		if err != nil {
			continue
		}
		// A member pushes what it wrote itself. In a large group, where
		// members are not all connected to each other, it also passes on
		// room notes of others, if their author is in the group now: the
		// author's signature was checked above. A note to one member
		// always comes from its author.
		if from != remote {
			g := n.Groups.Get(gid)
			if nt.To != "" || g == nil || n.Host.AllLinked(g) || !g.IsMember(from) {
				continue
			}
			n.holds(remote, sn)
			// A note that is held here, or was refused here before, is
			// settled without counting it against its author: a member
			// that brings old notes of somebody again and again must not
			// use up what that author may send.
			key := noteKey(sn.Note)
			sk := seenKey(key, sc.gen)
			if n.notes.refused.has(sk) {
				have = append(have, key)
				continue
			}
			// The same note, from another member, is being stored right
			// now. keepNotes would leave it unsettled, so that the sender
			// offers it again if it has to; it is left so here, without
			// the look into the database below. In a large group most
			// copies of a new note arrive in that moment, and each of
			// those looks waited behind the write (docs/PERF-REVIEW.md F2).
			if n.notes.storing.has(sk) {
				continue
			}
			if n.Store.HasNote(key) {
				n.notes.seen.add(sk)
				have = append(have, key)
				continue
			}
			// The author's own rate holds here too, whoever brings the
			// note. It is given back below if the note is not new after all.
			if !n.authorMay(gid, from) {
				continue
			}
			charged = true
		}
		conv := store.RoomConv
		if nt.To != "" {
			if nt.To != n.ID.ID.String() {
				continue
			}
			conv = remote.String()
		}
		pend[gid] = append(pend[gid], keepItem{sn, nt, from, conv, charged})
	}
	// What passed the checks is stored in one write per group.
	for gid, items := range pend {
		sc := scopes[gid]
		settled, isNew := n.keepNotes(sc, items)
		for i, it := range items {
			if settled[i] {
				have = append(have, noteKey(it.sn.Note))
			}
			if isNew[i] && it.nt.To == "" {
				fresh = append(fresh, queuedNote{sn: it.sn, key: string(noteKey(it.sn.Note)), group: gid, gen: sc.gen})
			}
			changed = changed || isNew[i]
			if it.charged && !isNew[i] {
				n.authorBack(gid, it.from)
			}
		}
	}
	if changed {
		n.noteChanged()
	}
	n.passOn(fresh, remote)
	return have, pb.ErrorCode_ERROR_UNSPECIFIED
}

// NotesMissing answers a member that asks for room notes it lacks. Only
// notes written by current members are handed over.
func (s *services) NotesMissing(groupID string, remote peer.ID, have [][]byte, sinceMs int64) ([]*pb.SignedNote, bool, pb.ErrorCode) {
	n := s.node()
	g := n.Groups.Member(groupID, remote)
	if g == nil || n.noteScope(groupID).group == "" {
		return nil, false, pb.ErrorCode_NOT_MEMBER
	}
	np := n.notePeer(remote)
	n.notes.mu.Lock()
	now := time.Now()
	tooSoon := now.Sub(np.lastSync) < noteSyncEvery
	if !tooSoon {
		np.lastSync = now
	}
	n.notes.mu.Unlock()
	if tooSoon {
		return nil, false, pb.ErrorCode_RATE_LIMITED
	}
	if oldest := now.Add(-n.noteKeep()).UnixMilli(); sinceMs < oldest {
		sinceMs = oldest
	}
	out, more, err := n.roomLacking(g, remote, have, sinceMs, store.NotePlace{})
	if err != nil {
		return nil, false, pb.ErrorCode_INTERNAL
	}
	return out, more, pb.ErrorCode_ERROR_UNSPECIFIED
}

// roomLacking reads the room notes sent after sinceMs and behind the place
// after that a member does not list in have: those written by current
// members, up to the size of one answer.
func (n *Node) roomLacking(g *group.Group, remote peer.ID, have [][]byte, sinceMs int64, after store.NotePlace) (out []*pb.SignedNote, more bool, err error) {
	group := g.ID()
	// What the member lists, it holds: that settles delivery of our own notes.
	if changed, _ := n.Store.MarkNotesDelivered(group, have, remote.String()); changed {
		n.noteChanged()
	}
	held := make(map[string]bool, len(have))
	for _, id := range have {
		held[string(id)] = true
	}
	// The member list is read before the database cursor opens: the callback
	// below must not wait for a group lock while it holds the database.
	// Members are compared as IDs: writing a thousand IDs as text for
	// every question was a twentieth of all the work in a large group.
	isMember := map[peer.ID]bool{n.ID.ID: true}
	for _, p := range g.Peers() {
		isMember[p] = true
	}
	member := map[string]bool{}
	bySender := func(sender string) bool {
		ok, seen := member[sender]
		if !seen {
			id, err := peer.Decode(sender)
			ok = err == nil && isMember[id]
			member[sender] = ok
		}
		return ok
	}
	size := 0
	err = n.Store.RoomNotesAfter(group, sinceMs, after, func(id, raw []byte, sender string) bool {
		if held[string(id)] || !bySender(sender) || len(raw) > p2p.MaxNoteBytes+64 {
			return true
		}
		if size+len(raw) > p2p.NoteSyncBytes {
			more = true
			return false
		}
		var sn pb.SignedNote
		if proto.Unmarshal(raw, &sn) != nil {
			return true
		}
		size += len(raw)
		out = append(out, &sn)
		return true
	})
	return out, more, err
}

// ---------- sending and catching up ----------

// flushNotes pushes to one member every note of ours it is not known to
// hold: our room notes and our notes to it, in every group we share.
func (n *Node) flushNotes(ctx context.Context, p peer.ID) {
	np := n.notePeer(p)
	np.work.Lock()
	defer np.work.Unlock()
	for _, g := range n.Groups.Shared(p) {
		// Our room notes go to our links, who pass them on. A member we
		// are connected to for another reason gets what is for it alone.
		n.flushGroupNotes(ctx, g.ID(), p, n.Host.LinkedIn(g, p))
	}
}

func (n *Node) flushGroupNotes(ctx context.Context, group string, p peer.ID, room bool) {
	for round := 0; round < noteSyncRounds; round++ {
		sc := n.noteScope(group)
		if sc.group == "" || n.Groups.Member(group, p) == nil {
			return
		}
		pending, err := n.Store.UndeliveredNotes(group, p.String(), room, time.Now().Add(-n.noteKeep()).UnixMilli(), p2p.MaxNotesPerPush)
		if err != nil || len(pending) == 0 {
			return
		}
		batch := make([]*pb.SignedNote, 0, len(pending))
		sent := map[string]bool{}
		for _, nt := range pending {
			var sn pb.SignedNote
			if proto.Unmarshal(nt.Raw, &sn) == nil {
				batch = append(batch, &sn)
				sent[string(nt.ID)] = true
			}
		}
		// What was read above belongs to that group; if it changed
		// meanwhile, those notes are gone and must not be sent.
		if n.noteScope(group).gen != sc.gen {
			return
		}
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		have, err := n.Host.PushNotes(cctx, p, batch)
		cancel()
		if err != nil {
			n.Log.Debug("messages not delivered yet", "peer", p.String(), "count", len(batch), "err", err)
			return
		}
		var got [][]byte
		for _, id := range have {
			if sent[string(id)] {
				got = append(got, id)
			}
		}
		if changed, _ := n.Store.MarkNotesDelivered(group, got, p.String()); changed {
			n.noteChanged()
		}
		if len(got) == 0 || len(pending) < p2p.MaxNotesPerPush {
			return
		}
	}
}

// syncRoom asks one member for the room notes we lack, in every group we
// share with it.
func (n *Node) syncRoom(ctx context.Context, p peer.ID) {
	np := n.notePeer(p)
	np.work.Lock()
	defer np.work.Unlock()
	// One time limit for the whole sync: a member that answers every
	// request late and says "more" must not keep this node busy with it.
	ctx, cancel := context.WithTimeout(ctx, noteSyncTime)
	defer cancel()
	for i, g := range n.Groups.Shared(p) {
		// A member answers one sync request per interval.
		if i > 0 && !n.notePause(ctx) {
			return
		}
		n.syncGroupRoom(ctx, g, p)
	}
}

func (n *Node) syncGroupRoom(ctx context.Context, g *group.Group, p peer.ID) {
	group := g.ID()
	// after is the place in the room (time, then ID: the order in which a
	// member answers) of the last note of the answers so far; the member
	// is asked on from there. So a note that is not stored here cannot
	// come again and again and keep the notes behind it away, whatever
	// the reason:
	//   - held already, or being stored right now for another member;
	//   - refused before or by the store: deleted by the user, or more
	//     than this node keeps of one author;
	//   - its author is over its rate (it comes with a later sync);
	//   - not valid here: signature, shape, time, group, not the room,
	//     its author not in the group as this node knows it.
	// The place claims nothing: such a note is not named as held, and the
	// next sync starts from the beginning again. The sync ends when the
	// member has no more, when an answer neither brought a new note nor
	// moved the place, or after noteSyncRounds answers.
	var after store.NotePlace
	for round := 0; round < noteSyncRounds; round++ {
		sc := n.noteScope(group)
		if sc.group == "" || !g.IsMember(p) {
			return
		}
		now := time.Now()
		since := now.Add(-sc.keep).UnixMilli()
		if c := n.Store.NotesClearedMs(group, store.RoomConv); c > since {
			since = c
		}
		have, err := n.Store.RoomNoteIDs(group, since)
		if err != nil {
			return
		}
		// In a large group a summary goes first (ADR 0009).
		if round == 0 && n.bySummary(g, p, len(have)) {
			if n.syncBySummary(ctx, g, p, sc, have, since) || !n.notePause(ctx) {
				return
			}
		}
		if len(have) > p2p.MaxNoteHaves {
			have = have[len(have)-p2p.MaxNoteHaves:] // the newest
		}
		cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		resp, err := n.Host.SyncNotesWith(cctx, p, &pb.NoteSyncRequest{GroupId: group, Have: have, SinceUnixMs: since, AfterUnixMs: after.Ms, AfterId: after.ID})
		cancel()
		if errors.Is(err, p2p.ErrRateLimited) && round < 3 {
			if !n.notePause(ctx) {
				return
			}
			continue
		}
		if err != nil {
			n.Log.Debug("room messages not synced", "peer", p.String(), "err", err)
			return
		}
		added, last := n.takeSynced(g, sc, p, resp.Notes, now)
		moved := placeBefore(after, last)
		if moved {
			after = last
		}
		if !resp.More || (added == 0 && !moved) {
			return
		}
		if !n.notePause(ctx) {
			return
		}
	}
}

// notePause waits until a member answers the next sync request (it answers
// one per interval). It reports false if the node is stopping.
func (n *Node) notePause(ctx context.Context) bool {
	select {
	case <-time.After(noteSyncEvery + 200*time.Millisecond):
		return true
	case <-ctx.Done():
		return false
	case <-n.notes.stop:
		return false
	}
}

// onMember runs when a group member connects.
func (n *Node) onMember(p peer.ID) {
	select {
	case <-n.notes.ready:
	case <-n.notes.stop:
		return
	}
	ctx, cancel := n.noteCtx()
	defer cancel()
	n.flushNotes(ctx, p)
	// The room is asked from links. A member that connects for one
	// exchange (in a large group) is not asked for all it has.
	if n.Host.IsLink(p) {
		n.syncRoom(ctx, p)
	}
}

// queueOf returns what waits for one member. The caller holds notes.mu.
func (s *notes) queueOf(p peer.ID) *noteQueueOf {
	q := s.queue[p]
	if q == nil {
		q = &noteQueueOf{holds: map[string]bool{}}
		s.queue[p] = q
	}
	return q
}

// holds records that a member has a note: it just sent it.
func (n *Node) holds(p peer.ID, sn *pb.SignedNote) { n.holdsKey(p, string(noteKey(sn.Note))) }

// holdsKey is holds for a note known by its key: the member offered it.
func (n *Node) holdsKey(p peer.ID, key string) {
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	q := n.notes.queueOf(p)
	if len(q.holds) > noteHoldsPeer {
		n.notes.held -= len(q.holds)
		clear(q.holds)
	}
	if q.holds[key] {
		return
	}
	// The tables only save sending a member what it has: when all of them
	// together grow too large they are emptied, and a note may then go to
	// a member that holds it, which answers that it does.
	if n.notes.held >= noteHoldsAll {
		for _, o := range n.notes.queue {
			clear(o.holds)
		}
		n.notes.held = 0
	}
	q.holds[key] = true
	n.notes.held++
}

// What is remembered about which member holds which note: for one member,
// and for all together (about 20 MB). Members fill these tables with what
// they send, so both are bounded, and a member's table goes when the
// member is no longer connected (dropIdleQueues). Before, a table stayed
// for ever for every member that had ever sent a note: 250 kB for each
// node of a simulated group of 200 after 200 messages, and up to 8,192
// entries for each of up to 4,096 members (docs/PERF-REVIEW.md F10).
const (
	noteHoldsPeer = 8192
	noteHoldsAll  = 1 << 18
)

// dropIdleQueues forgets what waits for, and what is known to be held by,
// members that are not connected any more.
func (n *Node) dropIdleQueues() {
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	for p, q := range n.notes.queue {
		if q.running || len(q.notes) > 0 || n.Host.Connected(p) {
			continue
		}
		n.notes.held -= len(q.holds)
		delete(n.notes.queue, p)
	}
}

// noteAuthor returns who a pushed note says it is from, unchecked.
func noteAuthor(sn *pb.SignedNote) string {
	var nt pb.Note
	if sn == nil || len(sn.Note) > p2p.MaxNoteBytes || proto.Unmarshal(sn.Note, &nt) != nil {
		return ""
	}
	return nt.From
}

// passOn hands room notes that are new here to the connected members of
// their group, except the one they came from. In a small group every
// member gets a room note from its author; in a large one a member is
// connected to a few others, and this is how the room reaches everybody.
// Nothing is kept about it: a member that misses a note here asks for
// what it lacks later (syncRoom).
func (n *Node) passOn(fresh []queuedNote, from peer.ID) {
	if len(fresh) == 0 {
		return
	}
	byGroup := map[string][]queuedNote{}
	for _, q := range fresh {
		byGroup[q.group] = append(byGroup[q.group], q)
	}
	for gid, list := range byGroup {
		g := n.Groups.Get(gid)
		if g == nil || n.Host.AllLinked(g) {
			continue
		}
		// Six links get the notes in full, the others their IDs: a
		// member that lacks one asks for it (ADR 0009).
		conns := n.Host.ConnectedIn(g)
		eager := n.eagerLinks(conns)
		var offers []queuedNote
		if len(eager) < len(conns) {
			offers = make([]queuedNote, len(list))
			for i, q := range list {
				offers[i] = queuedNote{key: q.key, group: q.group, gen: q.gen, offer: true}
			}
		}
		for _, p := range conns {
			if p == from {
				continue
			}
			n.notes.mu.Lock()
			q := n.notes.queueOf(p)
			add := list
			if !eager[p] {
				add = offers
			}
			if room := noteQueue - len(q.notes); room < len(add) {
				add = add[:max(room, 0)]
			}
			q.notes = append(q.notes, add...)
			start := !q.running && len(q.notes) > 0
			q.running = q.running || start
			n.notes.mu.Unlock()
			if start {
				go n.drainQueue(p, q)
			}
		}
	}
}

// noteQueueOf is what waits to be passed on to one member.
type noteQueueOf struct {
	notes   []queuedNote
	running bool
	// holds is notes this member is known to hold already (it sent them),
	// so they are not sent to it. It is emptied when it grows large.
	holds map[string]bool
}

type queuedNote struct {
	sn    *pb.SignedNote
	key   string
	group string
	gen   int64 // of the group's notes when the note was stored here
	offer bool  // only the key is sent (sn is nil)
}

// seenNotes remembers which notes are stored here, so that a note that
// arrives again (in a large group it arrives from several members) is
// recognised without a look into the database. It holds the newest
// 2*seenHalf notes; an older one is looked up in the database as before.
type seenNotes struct {
	mu        sync.Mutex
	cur, prev map[string]struct{}
}

const seenHalf = 16384

// storingNotes is the notes that are being written to the database now.
type storingNotes struct {
	mu sync.Mutex
	m  map[string]struct{}
}

// start reports whether the caller is the one to store the note.
func (s *storingNotes) start(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, busy := s.m[k]; busy {
		return false
	}
	if s.m == nil {
		s.m = map[string]struct{}{}
	}
	s.m[k] = struct{}{}
	return true
}

func (s *storingNotes) has(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, busy := s.m[k]
	return busy
}

func (s *storingNotes) done(k string) {
	s.mu.Lock()
	delete(s.m, k)
	s.mu.Unlock()
}

func seenKey(key []byte, gen int64) string { return string(key) + strconv.FormatInt(gen, 36) }

func (s *seenNotes) has(k string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, a := s.cur[k]
	_, b := s.prev[k]
	return a || b
}

func (s *seenNotes) add(k string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cur == nil || len(s.cur) >= seenHalf {
		s.prev, s.cur = s.cur, map[string]struct{}{}
	}
	s.cur[k] = struct{}{}
}

// authorMay reports whether one more room note of an author may be taken
// from a member that passes it on, and counts it. A member can write to
// its links only so fast (notePerSecond); without this it could hand
// each of them a full burst, and they would all pass it on.
func (n *Node) authorMay(gid string, from peer.ID) bool {
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	k := gid + "/" + string(from)
	b := n.notes.authors[k]
	now := time.Now()
	if b == nil {
		if len(n.notes.authors) > 4*group.MaxMembers {
			clear(n.notes.authors) // members that left; the others start afresh
		}
		b = &notePeer{tokens: noteBurst, refilled: now}
		n.notes.authors[k] = b
	}
	b.tokens = min(b.tokens+now.Sub(b.refilled).Seconds()*notePerSecond, noteBurst)
	b.refilled = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// authorBack undoes authorMay for a note that turned out not to be new.
func (n *Node) authorBack(gid string, from peer.ID) {
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	if b := n.notes.authors[gid+"/"+string(from)]; b != nil {
		b.tokens = min(b.tokens+1, noteBurst)
	}
}

func (n *Node) drainQueue(p peer.ID, q *noteQueueOf) {
	ctx, cancel := n.noteCtx()
	defer cancel()
	for {
		// Notes arrive in bursts; a moment's wait fills the batch.
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
		n.notes.mu.Lock()
		// One push carries up to MaxNotesPerPush notes and MaxNoteOffers IDs.
		cut, full, ids := 0, 0, 0
		for cut < len(q.notes) {
			if q.notes[cut].offer {
				if ids == p2p.MaxNoteOffers {
					break
				}
				ids++
			} else {
				if full == p2p.MaxNotesPerPush {
					break
				}
				full++
			}
			cut++
		}
		take := q.notes[:cut]
		q.notes = q.notes[len(take):]
		if len(take) == 0 || ctx.Err() != nil {
			q.running = false
			q.notes = nil
			n.notes.mu.Unlock()
			return
		}
		holds := make([]bool, len(take))
		for i, qn := range take {
			holds[i] = q.holds[qn.key]
		}
		n.notes.mu.Unlock()
		// The member may have left the group, or this node, or the group's
		// notes were deleted here, while the note waited: all of that is
		// read now, for every note.
		var batch []*pb.SignedNote
		var offers []*pb.NoteOffer
		for i, qn := range take {
			sc := n.noteScope(qn.group)
			if holds[i] || sc.group == "" || sc.gen != qn.gen || n.Groups.Member(qn.group, p) == nil {
				continue
			}
			if !qn.offer {
				batch = append(batch, qn.sn)
				continue
			}
			at := slices.IndexFunc(offers, func(o *pb.NoteOffer) bool { return o.GroupId == qn.group })
			if at < 0 {
				offers = append(offers, &pb.NoteOffer{GroupId: qn.group})
				at = len(offers) - 1
			}
			offers[at].Ids = append(offers[at].Ids, []byte(qn.key))
		}
		if len(batch) == 0 && len(offers) == 0 {
			continue
		}
		// Only over a connection that is there: nobody is dialled for this.
		err := errors.New("not connected")
		if n.Host.Connected(p) {
			cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			_, err = n.Host.PushNotes(cctx, p, batch, offers...)
			cancel()
		}
		if err != nil {
			n.Log.Debug("room messages not passed on", "peer", p.String(), "count", len(batch), "offered", ids, "err", err)
			n.notes.mu.Lock()
			q.notes = nil // it asks for what it lacks later
			n.notes.mu.Unlock()
		}
	}
}

func (n *Node) noteCtx() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-n.notes.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// noteLoop retries delivery, catches up on the room and drops old notes.
func (n *Node) noteLoop() {
	t := time.NewTicker(noteTick)
	defer t.Stop()
	for tick := 1; ; tick++ {
		select {
		case <-n.notes.stop:
			return
		case <-t.C:
		}
		n.noteRound(tick)
	}
}

// noteRound is one round of the timer. It waits for the members it asked,
// but not longer than noteRoundWait: an exchange with a slow member goes
// on by itself (a sync ends after noteSyncTime), and until it has ended
// the following rounds leave that member out, so the others are served
// and there are never two exchanges with one member at once.
func (n *Node) noteRound(tick int) {
	n.notesFollowGroups() // also retries a deletion that failed
	n.dropIdleQueues()
	if tick%noteSyncTicks == 1 {
		n.pruneNotes()
	}
	ctx, cancel := n.noteCtx()
	var wg sync.WaitGroup
	n.reachWaiting(ctx)
	conns := n.Host.ConnectedMembers()
	// Each link is asked for the room in turn. With many links (a
	// node in large groups) asking all of them at once would send
	// the list of what we hold many times over for nothing.
	ask := map[peer.ID]bool{}
	// In a large group a message can pass a node by (a link was busy
	// or over its rate), and with a thousand members some always do:
	// there a node also asks one link every two minutes.
	most, large := noteSyncPeers, false
	for _, g := range n.Groups.All() {
		large = large || !n.Host.AllLinked(g)
	}
	if large && tick%noteSyncTicks != 0 && tick%4 == 0 {
		most = 1
	}
	if tick%noteSyncTicks == 0 || large && tick%4 == 0 {
		var links []peer.ID
		for _, p := range conns {
			if n.Host.IsLink(p) {
				links = append(links, p)
			}
		}
		mrand.Shuffle(len(links), func(i, j int) { links[i], links[j] = links[j], links[i] })
		for i, p := range links {
			if i < most {
				ask[p] = true
			}
		}
	}
	// A member that is not a link gets only what is for it alone.
	// Who has such a message waiting is one question to the database,
	// not one per connected member.
	waiting := map[peer.ID]bool{}
	pairs, werr := n.Store.WaitingNotes(time.Now().Add(-n.noteKeep()).UnixMilli(), 4096)
	for _, gp := range pairs {
		if id, err := peer.Decode(gp[1]); err == nil {
			waiting[id] = true
		}
	}
	for _, p := range conns {
		if werr == nil && len(pairs) < 4096 && !waiting[p] && !ask[p] && !n.Host.IsLink(p) {
			continue
		}
		n.notes.mu.Lock()
		busy := n.notes.roundBusy[p]
		if !busy {
			n.notes.roundBusy[p] = true
		}
		n.notes.mu.Unlock()
		if busy {
			continue // an earlier round is still at it
		}
		wg.Add(1)
		go func(p peer.ID) {
			defer wg.Done()
			defer func() {
				n.notes.mu.Lock()
				delete(n.notes.roundBusy, p)
				n.notes.mu.Unlock()
			}()
			n.flushNotes(ctx, p)
			if ask[p] {
				n.syncRoom(ctx, p)
			}
		}(p)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		cancel()
		close(done)
	}()
	wait := time.NewTimer(noteRoundWait)
	defer wait.Stop()
	select {
	case <-done:
	case <-wait.C:
	case <-n.notes.stop:
	}
}

// ---------- what the user does ----------

// NoteView is one message as the page shows it.
type NoteView struct {
	ID        string `json:"id"`
	From      string `json:"from"`
	Mine      bool   `json:"mine"`
	SentMs    int64  `json:"sent_ms"`
	Text      string `json:"text"`
	Delivered int    `json:"delivered"` // members known to hold a message of ours
	// Kind is empty for a written message. Otherwise: member_added,
	// member_removed, model_shared, model_unshared, sharing_paused,
	// sharing_resumed (lines about the group), question, answer (a model
	// asked from the room), chat_user, chat_model (a shared chat).
	Kind string `json:"kind,omitempty"`
	// About: a model name ("*" for every model), the title of a shared
	// chat, or the name of the member a line is about (then AboutID is
	// that member's peer ID).
	About   string `json:"about,omitempty"`
	AboutID string `json:"about_id,omitempty"`
}

func noteView(nt store.Note) NoteView {
	v := NoteView{ID: hex.EncodeToString(nt.ID), From: nt.Sender, Mine: nt.Mine, SentMs: nt.SentMs, Text: nt.Text, Delivered: nt.Delivered,
		Kind: noteKinds[pb.NoteKind(nt.Kind)], About: nt.About}
	if nt.Kind == int(pb.NoteKind_NOTE_MEMBER_ADDED) || nt.Kind == int(pb.NoteKind_NOTE_MEMBER_REMOVED) {
		if p, name, ok := memberAbout(nt.About); ok {
			v.AboutID, v.About = p.String(), name
		}
	}
	return v
}

// SendNote writes a message to the room (to is empty or "room") or to one
// member of the group ref names, and starts delivering it.
func (n *Node) SendNote(ref, to, text string) (*NoteView, error) {
	return n.SendNoteKind(ref, to, "", text, "")
}

// SendNoteKind is SendNote for the kinds a user can cause from the page:
// a written message (""), a question to a model and the answer received
// ("question", "answer"; about is the model's name; room only). An answer
// that is longer than one message is cut and says so.
func (n *Node) SendNoteKind(ref, to, kind, text, about string) (*NoteView, error) {
	g, sc, err := n.noteGroup(ref)
	if err != nil {
		return nil, err
	}
	target, err := n.noteTarget(g, to)
	if err != nil {
		return nil, err
	}
	var k pb.NoteKind
	switch kind {
	case "":
		about = ""
	case "question":
		k = pb.NoteKind_NOTE_QUESTION
	case "answer":
		k = pb.NoteKind_NOTE_ANSWER
	default:
		return nil, errors.New("unknown kind of message")
	}
	text = CleanNoteText(text)
	if k != pb.NoteKind_NOTE_TEXT {
		if target != "" {
			return nil, errors.New("a model is asked in the group's room, not in a conversation with one member")
		}
		if about = manifest.CleanText(about, NoteMaxAbout); about == "" {
			return nil, errors.New("the model's name is missing")
		}
	}
	if k == pb.NoteKind_NOTE_ANSWER && len(text) > NoteMaxText {
		text = cutText(text, NoteMaxText-len(noteCutMark)) + noteCutMark
	}
	if text == "" {
		return nil, errors.New("the message is empty")
	}
	if len(text) > NoteMaxText {
		return nil, fmt.Errorf("the message is too long: %d bytes, the limit is %d", len(text), NoteMaxText)
	}
	rec, err := n.writeNote(g, sc, target, k, text, about, 0)
	if err != nil {
		return nil, err
	}
	n.deliverNotes(g, target)
	v := noteView(*rec)
	return &v, nil
}

// noteCutMark ends an answer that did not fit into one message.
const noteCutMark = "\n[The answer was longer than one message and is cut here.]"

// cutText shortens s to at most max bytes without splitting a character.
func cutText(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return strings.TrimRight(s[:max], " \n")
}

// noteTarget resolves who a message is for: nobody (the room) or a member.
func (n *Node) noteTarget(g *group.Group, to string) (peer.ID, error) {
	if to == "" || to == store.RoomConv {
		return "", nil
	}
	p, err := peer.Decode(to)
	if err != nil || p == n.ID.ID || !g.IsMember(p) {
		return "", errors.New("that member is not in the group")
	}
	return p, nil
}

// writeNote signs and stores one note of this computer. sentMs is 0 for
// "now"; a caller that writes several notes in a row passes rising times
// so that they keep their order.
func (n *Node) writeNote(g *group.Group, sc noteScope, target peer.ID, kind pb.NoteKind, text, about string, sentMs int64) (*store.Note, error) {
	conv := store.RoomConv
	if target != "" {
		conv = target.String()
	}
	id := make([]byte, p2p.NoteIDLen)
	if _, err := rand.Read(id); err != nil {
		return nil, err
	}
	if sentMs == 0 {
		sentMs = time.Now().UnixMilli()
		// Two messages written within the same millisecond (a question
		// and its answer, two lines about the group) must keep their
		// order everywhere, and order is by time.
		for {
			last := n.notes.lastSent.Load()
			if sentMs <= last {
				sentMs = last + 1
			}
			if n.notes.lastSent.CompareAndSwap(last, sentMs) {
				break
			}
		}
	}
	if sentMs < sc.notBefore {
		sentMs = sc.notBefore // this computer's clock is behind the owner's
	}
	nt := &pb.Note{GroupId: sc.group, Id: id, From: n.ID.ID.String(), SentUnixMs: sentMs, Text: text, Kind: kind, About: about}
	if target != "" {
		nt.To = target.String()
	}
	owner, _ := group.OwnerOf(sc.group)
	if !validNoteShape(nt, n.ID.ID, owner) {
		return nil, errors.New("the message cannot be sent as it is")
	}
	body, err := proto.Marshal(nt)
	if err != nil {
		return nil, err
	}
	sig, err := n.ID.Sign(noteSigDomain, body)
	if err != nil {
		return nil, err
	}
	raw, err := proto.Marshal(&pb.SignedNote{Note: body, Signature: sig})
	if err != nil {
		return nil, err
	}
	if len(body)+len(sig) > p2p.MaxNoteBytes {
		return nil, errors.New("the message is too long")
	}
	rec := store.Note{ID: noteKey(body), Group: sc.group, Conv: conv, Sender: nt.From, SentMs: nt.SentUnixMs, Text: text, Raw: raw, Mine: true,
		Kind: int(kind), About: about}
	stored, err := n.putNote(sc, rec)
	if err != nil {
		return nil, err
	}
	if !stored {
		return nil, errors.New("the message could not be stored; check this computer's clock")
	}
	if kind == pb.NoteKind_NOTE_TEXT || kind > store.NoteLastEvent {
		// The user has seen their own conversation up to here.
		_ = n.Store.MarkNotesRead(sc.group, conv)
	}
	n.noteChanged()
	n.Log.Debug("message written", "to_room", target == "", "kind", int(kind), "bytes", len(text))
	return &rec, nil
}

// deliverNotes starts pushing what is new to the members concerned.
func (n *Node) deliverNotes(g *group.Group, target peer.ID) {
	if target != "" {
		// A note to one member: it is dialled if there is no connection
		// to it (in a large group there usually is none).
		go func() {
			ctx, cancel := n.noteCtx()
			defer cancel()
			rctx, rcancel := context.WithTimeout(ctx, 20*time.Second)
			err := n.Host.Reach(rctx, target)
			rcancel()
			if err == nil {
				n.flushNotes(ctx, target)
			}
		}()
		return
	}
	// A room note goes to this node's links (in a small group: to every
	// member), who pass it on.
	for _, p := range n.Host.ConnectedIn(g) {
		if !n.Host.LinkedIn(g, p) {
			continue
		}
		go func(p peer.ID) {
			ctx, cancel := n.noteCtx()
			defer cancel()
			n.flushNotes(ctx, p)
		}(p)
	}
}

// reachWaiting dials members that a note to exactly them is waiting for
// and that are not connected, a few each round.
func (n *Node) reachWaiting(ctx context.Context) {
	waiting, err := n.Store.WaitingNotes(time.Now().Add(-n.noteKeep()).UnixMilli(), 64)
	if err != nil {
		return
	}
	mrand.Shuffle(len(waiting), func(i, j int) { waiting[i], waiting[j] = waiting[j], waiting[i] })
	var wg sync.WaitGroup
	dials := 0
	for _, w := range waiting {
		p, err := peer.Decode(w[1])
		if err != nil || n.Groups.Member(w[0], p) == nil || n.Host.Connected(p) || dials >= noteDials {
			continue
		}
		dials++
		wg.Add(1)
		go func() {
			defer wg.Done()
			rctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			_ = n.Host.Reach(rctx, p) // connecting starts the delivery (onMember)
		}()
	}
	wg.Wait()
}

// noteEvent writes a line about the group into its room: who was added or
// removed (owner only), what this computer shares, whether it paused. It
// does nothing if messages are off for the group. Failures only lose the line.
func (n *Node) noteEvent(groupID string, kind pb.NoteKind, about string) {
	g := n.Groups.Get(groupID)
	sc := n.noteScope(groupID)
	if g == nil || sc.group == "" || n.notes.noLines.Load() {
		return
	}
	if _, err := n.writeNote(g, sc, "", kind, "", manifest.CleanText(about, NoteMaxAbout), 0); err != nil {
		n.Log.Debug("a line about the group was not written", "kind", int(kind), "err", err)
		return
	}
	// The host may not exist yet when a group is created at start.
	select {
	case <-n.notes.ready:
		n.deliverNotes(g, "")
	default:
	}
}

// noteMembers compares who is in a group this computer owns with who was
// in it at the last look, and writes "added" and "removed" lines.
func (n *Node) noteMembers(groupID string) {
	g := n.Groups.Get(groupID)
	n.notes.membersMu.Lock()
	was, known := n.notes.members[groupID]
	if g == nil || !g.IsOwner() {
		delete(n.notes.members, groupID)
		n.notes.membersMu.Unlock()
		return
	}
	now := map[string]string{}
	for _, m := range g.Roster().GetMembers() {
		now[m.PeerId] = manifest.CleanText(m.Name, 64)
	}
	n.notes.members[groupID] = now
	n.notes.membersMu.Unlock()
	if !known {
		return // first look: nothing to compare with
	}
	self := n.ID.ID.String()
	// In a large group members come and go all the time; only a removal
	// is said in the room there.
	large := !n.Host.AllLinked(g)
	for id, name := range now {
		if _, ok := was[id]; !ok && id != self && !large {
			n.noteEvent(groupID, pb.NoteKind_NOTE_MEMBER_ADDED, strings.TrimSpace(id+" "+name))
		}
	}
	for id, name := range was {
		if _, ok := now[id]; !ok && id != self {
			n.noteEvent(groupID, pb.NoteKind_NOTE_MEMBER_REMOVED, strings.TrimSpace(id+" "+name))
		}
	}
}

// ChatPart is one piece of a saved chat: what the user wrote (Role "user")
// or what a model answered ("model").
type ChatPart struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

// ShareChat sends a saved chat to the room or to one member, as a row of
// notes: each piece of the chat becomes one note, or several if it is
// longer than one message. A chat that needs more than NoteMaxShare notes
// is refused. It returns how many notes were written.
func (n *Node) ShareChat(ref, to, title string, parts []ChatPart) (int, error) {
	g, sc, err := n.noteGroup(ref)
	if err != nil {
		return 0, err
	}
	target, err := n.noteTarget(g, to)
	if err != nil {
		return 0, err
	}
	if title = manifest.CleanText(title, NoteMaxAbout); title == "" {
		title = "Chat"
	}
	type piece struct {
		kind pb.NoteKind
		text string
	}
	var pieces []piece
	for _, p := range parts {
		kind := pb.NoteKind_NOTE_CHAT_USER
		switch p.Role {
		case "user":
		case "model":
			kind = pb.NoteKind_NOTE_CHAT_MODEL
		default:
			return 0, errors.New("a chat has only what the user wrote and what a model answered")
		}
		for text := CleanNoteText(p.Text); text != ""; {
			head := cutText(text, NoteMaxText)
			if head == "" {
				break
			}
			pieces = append(pieces, piece{kind, head})
			text = strings.TrimLeft(text[len(head):], " \n")
			if len(pieces) > NoteMaxShare {
				return 0, fmt.Errorf("this chat is too long to share: it needs more than %d messages", NoteMaxShare)
			}
		}
	}
	if len(pieces) == 0 {
		return 0, errors.New("the chat is empty")
	}
	// Rising times keep the pieces in order on every computer.
	base := time.Now().UnixMilli()
	for i, p := range pieces {
		if _, err := n.writeNote(g, sc, target, p.kind, p.text, title, base+int64(i)); err != nil {
			return i, err
		}
	}
	n.deliverNotes(g, target)
	return len(pieces), nil
}

// ---------- how long notes are kept ----------

// noteKeep is how long this computer keeps notes.
func (n *Node) noteKeep() time.Duration {
	return time.Duration(n.notes.keep.Load()) * 24 * time.Hour
}

// NoteKeepDays returns the user's setting.
func (n *Node) NoteKeepDays() int { return int(n.notes.keep.Load()) }

// SetNoteKeepDays changes how long this computer keeps messages. A shorter
// time deletes the older ones here at once; other members keep their
// copies for as long as their own setting says.
func (n *Node) SetNoteKeepDays(days int) error {
	if days < NoteKeepMinDays || days > NoteKeepMaxDays {
		return fmt.Errorf("messages can be kept for %d to %d days", NoteKeepMinDays, NoteKeepMaxDays)
	}
	if err := n.Store.PutKV(kvNoteKeep, []byte(strconv.Itoa(days))); err != nil {
		return err
	}
	n.notes.keep.Store(int64(days))
	n.pruneNotes()
	n.noteChanged()
	return nil
}

// pruneNotes deletes notes older than they are kept.
func (n *Node) pruneNotes() {
	if gone, err := n.Store.PruneOldNotes(time.Now().Add(-n.noteKeep()).UnixMilli()); err == nil && gone > 0 {
		n.Log.Info("old messages deleted", "count", gone)
		n.noteChanged()
	}
}

// NoteConvView is one conversation in the list.
type NoteConvView struct {
	With    string    `json:"with"` // "room" or a peer ID
	Name    string    `json:"name"`
	Member  bool      `json:"member"` // still in the group, so it can be written to
	Online  bool      `json:"online"`
	Unread  int       `json:"unread"`
	Waiting int       `json:"waiting"` // messages of ours this member has not received yet
	Count   int       `json:"count"`
	Last    *NoteView `json:"last,omitempty"`
}

// NotesOverview is the list of conversations.
type NotesOverview struct {
	Rev      int64          `json:"rev"`
	Group    string         `json:"group_id"`
	Others   int            `json:"others"` // members besides this computer
	KeepDays int            `json:"keep_days"`
	MaxText  int            `json:"max_text"`
	Convs    []NoteConvView `json:"convs"`
}

// NotesOverview lists the conversations of one group. With no group at all
// it returns an empty list.
func (n *Node) NotesOverview(ref string) (*NotesOverview, error) {
	n.notes.mu.Lock()
	rev := n.notes.rev
	n.notes.mu.Unlock()
	out := &NotesOverview{Rev: rev, KeepDays: n.NoteKeepDays(), MaxText: NoteMaxText, Convs: []NoteConvView{}}
	if n.Groups.Len() == 0 {
		return out, nil
	}
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return nil, err
	}
	r := g.Roster()
	if r == nil {
		return out, nil
	}
	out.Group = r.GroupId
	states, err := n.Store.NoteConvs(r.GroupId)
	if err != nil {
		return nil, err
	}
	fill := func(v *NoteConvView) {
		st, ok := states[v.With]
		if !ok {
			return
		}
		delete(states, v.With)
		v.Unread, v.Waiting, v.Count = st.Unread, st.Waiting, st.Count
		last := noteView(store.Note{Sender: st.LastSender, Mine: st.LastSender == n.ID.ID.String(), SentMs: st.LastMs, Text: st.LastText,
			Kind: st.LastKind, About: st.LastAbout})
		last.ID = ""
		v.Last = &last
	}
	room := NoteConvView{With: store.RoomConv, Name: manifest.CleanText(r.Name, 64), Member: true}
	fill(&room)
	connected := map[peer.ID]bool{}
	for _, p := range g.Peers() {
		connected[p] = n.Host.Connected(p)
	}
	var people []NoteConvView
	for _, m := range r.Members {
		id, err := peer.Decode(m.PeerId)
		if err != nil || id == n.ID.ID {
			continue
		}
		out.Others++
		v := NoteConvView{With: m.PeerId, Name: manifest.CleanText(m.Name, 64), Member: true, Online: connected[id]}
		fill(&v)
		people = append(people, v)
	}
	// Conversations with people who are no longer in the group stay readable.
	for conv := range states {
		v := NoteConvView{With: conv}
		fill(&v)
		people = append(people, v)
	}
	sort.SliceStable(people, func(i, j int) bool {
		a, b := people[i], people[j]
		var am, bm int64
		if a.Last != nil {
			am = a.Last.SentMs
		}
		if b.Last != nil {
			bm = b.Last.SentMs
		}
		if am != bm {
			return am > bm
		}
		return strings.ToLower(a.Name)+a.With < strings.ToLower(b.Name)+b.With
	})
	out.Convs = append([]NoteConvView{room}, people...)
	return out, nil
}

// unreadNotes counts unread messages in every conversation of one group.
func (n *Node) unreadNotes(groupID string) int {
	states, _ := n.Store.NoteConvs(groupID)
	total := 0
	for _, st := range states {
		total += st.Unread
	}
	return total
}

// UnreadNotes counts unread messages in every group.
func (n *Node) UnreadNotes() int {
	total := 0
	for _, g := range n.Groups.All() {
		total += n.unreadNotes(g.ID())
	}
	return total
}

func noteConv(with string) (string, error) {
	if with == "" || with == store.RoomConv {
		return store.RoomConv, nil
	}
	p, err := peer.Decode(with)
	if err != nil {
		return "", errors.New("no such conversation")
	}
	return p.String(), nil
}

// NoteThread returns the newest messages of a conversation before beforeMs
// (0 for the end), oldest first.
func (n *Node) NoteThread(ref, with string, beforeMs int64, limit int) ([]NoteView, error) {
	conv, err := noteConv(with)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	out := []NoteView{}
	if n.Groups.Len() == 0 {
		return out, nil
	}
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return nil, err
	}
	recs, err := n.Store.NoteThread(g.ID(), conv, beforeMs, limit)
	if err != nil {
		return nil, err
	}
	for _, r := range recs {
		out = append(out, noteView(r))
	}
	return out, nil
}

// MarkNotesRead records that the user has seen a conversation.
func (n *Node) MarkNotesRead(ref, with string) error {
	conv, err := noteConv(with)
	if err != nil {
		return err
	}
	if n.Groups.Len() == 0 {
		return nil
	}
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	if err := n.Store.MarkNotesRead(g.ID(), conv); err != nil {
		return err
	}
	n.noteChanged()
	return nil
}

// DeleteNotes removes one conversation of a group from this computer, or
// all of that group's conversations when with is "all". Copies on other
// members' computers stay.
func (n *Node) DeleteNotes(ref, with string) error {
	if n.Groups.Len() == 0 {
		_, err := n.Store.PruneNotesNotIn(nil) // not in a group: everything goes
		n.noteChanged()
		return err
	}
	g, err := n.Groups.Resolve(ref)
	if err != nil {
		return err
	}
	group := g.ID()
	now := time.Now().UnixMilli()
	var convs []string
	if with == "all" {
		convs = append(convs, store.RoomConv)
		for _, p := range g.Peers() {
			convs = append(convs, p.String())
		}
		if states, err := n.Store.NoteConvs(group); err == nil {
			for c := range states {
				convs = append(convs, c)
			}
		}
	} else {
		conv, err := noteConv(with)
		if err != nil {
			return err
		}
		convs = []string{conv}
	}
	for _, c := range convs {
		if err := n.Store.ClearNotes(group, c, now); err != nil {
			return err
		}
	}
	n.Log.Info("messages deleted from this computer", "conversations", len(convs))
	n.noteChanged()
	return nil
}
