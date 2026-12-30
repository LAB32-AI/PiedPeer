package node

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"slices"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// Room messages in large groups: offers and summaries (ADR 0009).
const (
	// noteEager is how many connected links get a passed-on room note in
	// full; the others are offered its ID.
	noteEager = 6
	// noteWantAfter is how long an offered note is waited for before it
	// is asked for, and noteWantTick how often that is looked at.
	noteWantAfter = 1500 * time.Millisecond
	noteWantTick  = 500 * time.Millisecond
	// How many offered IDs are remembered: in all, and from one member.
	noteWantedMax  = 16384
	noteWantedPeer = 4096
	// noteWantEvery: a member is answered one request for notes by ID in
	// this time. noteWantPeers: members asked at the same time.
	noteWantEvery = 250 * time.Millisecond
	noteWantPeers = 8
	// noteWantKeep: an offered note that did not arrive after this time
	// is given up (the next room sync brings it). noteWantWait: how long
	// one request for offered notes may take.
	noteWantKeep = 30 * time.Second
	noteWantWait = 5 * time.Second
	// notePrintsFrom: a room sync starts with a summary when this node
	// holds at least so many room notes. noteFullEvery: every so many
	// syncs with a member the full list is sent all the same.
	notePrintsFrom = 128
	noteFullEvery  = 8
)

// ---------- summaries ----------

// noteBuckets is the number of buckets for a summary of n notes: about 16
// notes to a bucket, a power of two.
func noteBuckets(n int) int {
	nb := 16
	for nb < n/16 && nb < p2p.MaxNoteBuckets {
		nb *= 2
	}
	return nb
}

// notePrints sorts note IDs into nb buckets by SHA-256(salt, ID) and
// returns, for each bucket, the number of IDs and the XOR of eight bytes
// of their hashes; of[i] is the bucket of ids[i]. Two sides that hold the
// same notes get the same bytes. It is a summary, not a proof: see ADR 0009.
func notePrints(salt []byte, nb int, ids [][]byte) (prints []byte, of []int) {
	counts := make([]uint32, nb)
	xors := make([]uint64, nb)
	of = make([]int, len(ids))
	buf := make([]byte, 0, len(salt)+p2p.NoteIDLen)
	for i, id := range ids {
		buf = append(append(buf[:0], salt...), id...)
		sum := sha256.Sum256(buf)
		b := int(binary.BigEndian.Uint32(sum[:4])) & (nb - 1)
		of[i] = b
		counts[b]++
		xors[b] ^= binary.BigEndian.Uint64(sum[8:16])
	}
	prints = make([]byte, nb*p2p.NotePrintLen)
	for b := range nb {
		binary.BigEndian.PutUint32(prints[b*p2p.NotePrintLen:], counts[b])
		binary.BigEndian.PutUint64(prints[b*p2p.NotePrintLen+4:], xors[b])
	}
	return prints, of
}

func bitSet(bm []byte, i int) bool { return i/8 < len(bm) && bm[i/8]&(1<<(i%8)) != 0 }

// roomSenders returns a check for "this sender is in the group now". The
// member list is read once, before any database cursor opens.
func (n *Node) roomSenders(g *group.Group) func(sender string) bool {
	isMember := map[peer.ID]bool{n.ID.ID: true}
	for _, p := range g.Peers() {
		isMember[p] = true
	}
	member := map[string]bool{}
	return func(sender string) bool {
		ok, seen := member[sender]
		if !seen {
			id, err := peer.Decode(sender)
			ok = err == nil && isMember[id]
			member[sender] = ok
		}
		return ok
	}
}

// roomNotesByID reads room notes by ID for a member: those written by
// current members, up to the size of one answer.
func (n *Node) roomNotesByID(g *group.Group, sinceMs int64, after store.NotePlace, ids [][]byte) (out []*pb.SignedNote, more bool, err error) {
	bySender := n.roomSenders(g)
	size := 0
	err = n.Store.RoomNotesByID(g.ID(), sinceMs, after, ids, func(raw []byte, sender string) bool {
		if !bySender(sender) || len(raw) > p2p.MaxNoteBytes+64 {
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

// NotesSync answers a summary, the list for the buckets that differ, or a
// request for exactly some notes. What it hands out is what NotesMissing
// hands out: room notes of current members, to a member of the group.
func (s *services) NotesSync(remote peer.ID, req *pb.NoteSyncRequest) *pb.NoteSyncResponse {
	n := s.node()
	fail := func(c pb.ErrorCode) *pb.NoteSyncResponse { return &pb.NoteSyncResponse{Error: c} }
	g := n.Groups.Member(req.GroupId, remote)
	if g == nil || n.noteScope(req.GroupId).group == "" {
		return fail(pb.ErrorCode_NOT_MEMBER)
	}
	np := n.notePeer(remote)
	now := time.Now()
	last, every := &np.lastSync, noteSyncEvery
	if len(req.Want) > 0 {
		last, every = &np.lastWant, noteWantEvery
	}
	n.notes.mu.Lock()
	tooSoon := now.Sub(*last) < every
	if !tooSoon {
		*last = now
	}
	n.notes.mu.Unlock()
	if tooSoon {
		return fail(pb.ErrorCode_RATE_LIMITED)
	}
	since := req.SinceUnixMs
	if oldest := now.Add(-n.noteKeep()).UnixMilli(); since < oldest {
		since = oldest
	}
	if len(req.Want) > 0 {
		notes, _, err := n.roomNotesByID(g, since, store.NotePlace{}, req.Want)
		if err != nil {
			return fail(pb.ErrorCode_INTERNAL)
		}
		return &pb.NoteSyncResponse{Notes: notes}
	}
	after := store.NotePlace{Ms: req.AfterUnixMs, ID: req.AfterId}
	if len(req.Salt) == 0 {
		// The plain list, from a place in the room on.
		notes, more, err := n.roomLacking(g, remote, req.Have, since, after)
		if err != nil {
			return fail(pb.ErrorCode_INTERNAL)
		}
		return &pb.NoteSyncResponse{Notes: notes, More: more}
	}
	ids, err := n.Store.RoomNoteIDs(g.ID(), since)
	if err != nil {
		return fail(pb.ErrorCode_INTERNAL)
	}
	nb := int(req.Buckets)
	mine, of := notePrints(req.Salt, nb, ids)
	if len(req.Prints) > 0 {
		differ := make([]byte, (nb+7)/8)
		for b := range nb {
			if !bytes.Equal(mine[b*p2p.NotePrintLen:(b+1)*p2p.NotePrintLen], req.Prints[b*p2p.NotePrintLen:(b+1)*p2p.NotePrintLen]) {
				differ[b/8] |= 1 << (b % 8)
			}
		}
		// Where the two sides hold the same, the member holds our notes.
		var same [][]byte
		for i, id := range ids {
			if !bitSet(differ, of[i]) {
				same = append(same, id)
			}
		}
		if changed, _ := n.Store.MarkNotesDelivered(g.ID(), same, remote.String()); changed {
			n.noteChanged()
		}
		return &pb.NoteSyncResponse{Compared: true, Differ: differ}
	}
	// The member's list for the buckets that differ.
	if changed, _ := n.Store.MarkNotesDelivered(g.ID(), req.Have, remote.String()); changed {
		n.noteChanged()
	}
	held := make(map[string]bool, len(req.Have))
	for _, id := range req.Have {
		held[string(id)] = true
	}
	var lacks [][]byte
	for i, id := range ids {
		if bitSet(req.Differ, of[i]) && !held[string(id)] {
			lacks = append(lacks, id)
		}
	}
	notes, more, err := n.roomNotesByID(g, since, after, lacks)
	if err != nil {
		return fail(pb.ErrorCode_INTERNAL)
	}
	return &pb.NoteSyncResponse{Notes: notes, More: more}
}

// takeSynced stores room notes a member handed over on request and passes
// the new ones on. It returns how many were new, and the place in the
// room of the last note of the answer (the zero place if the answer held
// no note that can be read).
//
// A note this node does not hold is counted against its author exactly as
// a pushed one is (services.Notes): the member's own notes against what it
// may write, the notes of others against what their author may send,
// whoever brings them. Asking a member for the room must not be a way
// around those limits.
//
// Whatever is not stored here (see the list at syncGroupRoom) is skipped
// and nothing is claimed about it; the caller asks on from the returned
// place, so such notes cannot keep the notes behind them away.
func (n *Node) takeSynced(g *group.Group, sc noteScope, p peer.ID, got []*pb.SignedNote, now time.Time) (added int, last store.NotePlace) {
	var items []keepItem
	for _, sn := range got {
		nt, from, err := parseNote(sn, sc, now)
		// The place of a note counts whether it is taken or not.
		if at, ok := notePlaceOf(sn, nt); ok && placeBefore(last, at) {
			last = at
		}
		// Only the room is passed on, and only from current members.
		if err != nil || nt.To != "" || (from != n.ID.ID && !g.IsMember(from)) {
			continue
		}
		// What is held, was refused or is being stored right now is not new
		// and is not counted.
		key := noteKey(sn.Note)
		sk := seenKey(key, sc.gen)
		if n.notes.seen.has(sk) || n.notes.refused.has(sk) || n.notes.storing.has(sk) {
			continue
		}
		if n.Store.HasNote(key) {
			n.notes.seen.add(sk)
			continue
		}
		charged := false
		switch {
		case from == n.ID.ID: // written here
		case from == p:
			if !n.ownMay(p, now) {
				continue
			}
		default:
			if !n.authorMay(g.ID(), from) {
				continue
			}
			charged = true
		}
		items = append(items, keepItem{sn: sn, nt: nt, from: from, conv: store.RoomConv, charged: charged})
	}
	_, isNew := n.keepNotes(sc, items)
	var fresh []queuedNote
	for i, it := range items {
		if isNew[i] {
			fresh = append(fresh, queuedNote{sn: it.sn, key: string(noteKey(it.sn.Note)), group: g.ID(), gen: sc.gen})
		} else if it.charged {
			n.authorBack(g.ID(), it.from)
		}
	}
	n.passOn(fresh, p)
	if len(fresh) > 0 {
		n.Log.Debug("room messages received from a member", "peer", p.String(), "count", len(fresh))
		n.noteChanged()
	}
	return len(fresh), last
}

// notePlaceOf returns the place of a note in the order in which members
// hand out the room: its time, then its ID (noteKey). nt is the note if it
// was already read. A note that cannot be read has no place.
func notePlaceOf(sn *pb.SignedNote, nt *pb.Note) (store.NotePlace, bool) {
	if sn == nil || len(sn.Note) == 0 {
		return store.NotePlace{}, false
	}
	if nt == nil {
		nt = &pb.Note{}
		if len(sn.Note) > p2p.MaxNoteBytes || proto.Unmarshal(sn.Note, nt) != nil {
			return store.NotePlace{}, false
		}
	}
	return store.NotePlace{Ms: nt.SentUnixMs, ID: noteKey(sn.Note)}, true
}

// placeBefore reports whether place a comes before place b. The zero
// place, the start, comes before every other.
func placeBefore(a, b store.NotePlace) bool {
	switch {
	case len(b.ID) == 0:
		return false
	case len(a.ID) == 0 || a.Ms < b.Ms:
		return true
	}
	return a.Ms == b.Ms && bytes.Compare(a.ID, b.ID) < 0
}

// ownMay reports whether one more note that member p wrote itself may be
// taken from it, and counts it: the allowance a push of its own notes uses.
func (n *Node) ownMay(p peer.ID, now time.Time) bool {
	np := n.notePeer(p)
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	np.refill(now)
	if np.tokens < 1 {
		return false
	}
	np.tokens--
	return true
}

// bySummary reports whether the next room sync with a member starts with
// a summary, and counts the sync.
func (n *Node) bySummary(g *group.Group, p peer.ID, held int) bool {
	np := n.notePeer(p)
	n.notes.mu.Lock()
	defer n.notes.mu.Unlock()
	np.syncs++
	return held >= notePrintsFrom && !np.noPrints && np.syncs%noteFullEvery != 0 && !n.Host.AllLinked(g)
}

// syncBySummary asks a member for the room notes we lack, starting with a
// summary of what we hold (ids). It reports false if the member answered
// nothing useful and the full list should be sent.
func (n *Node) syncBySummary(ctx context.Context, g *group.Group, p peer.ID, sc noteScope, ids [][]byte, since int64) bool {
	salt := make([]byte, p2p.NoteSaltLen)
	if _, err := crand.Read(salt); err != nil {
		return false
	}
	nb := noteBuckets(len(ids))
	prints, of := notePrints(salt, nb, ids)
	// after: the place of the last note of the answers so far. The member
	// is asked on from there, see syncGroupRoom.
	var after store.NotePlace
	ask := func(req *pb.NoteSyncRequest) (*pb.NoteSyncResponse, error) {
		req.GroupId, req.SinceUnixMs, req.Salt, req.Buckets = g.ID(), since, salt, uint32(nb)
		for try := 0; ; try++ {
			cctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			resp, err := n.Host.SyncNotesWith(cctx, p, req)
			cancel()
			if errors.Is(err, p2p.ErrRateLimited) && try < 3 && n.notePause(ctx) {
				continue
			}
			return resp, err
		}
	}
	resp, err := ask(&pb.NoteSyncRequest{Prints: prints})
	if err != nil {
		n.Log.Debug("room messages not synced", "peer", p.String(), "err", err)
		return true
	}
	if !resp.Compared {
		// A node from before ADR 0009: it answered as to an empty list.
		np := n.notePeer(p)
		n.notes.mu.Lock()
		np.noPrints = true
		n.notes.mu.Unlock()
		_, _ = n.takeSynced(g, sc, p, resp.Notes, time.Now())
		return false
	}
	differ := resp.Differ
	if len(differ) != (nb+7)/8 || !slices.ContainsFunc(differ, func(b byte) bool { return b != 0 }) {
		return true // both hold the same
	}
	for round := 0; round < noteSyncRounds; round++ {
		// The member answers one sync request per interval.
		if !n.notePause(ctx) {
			return true
		}
		var have [][]byte
		for i, id := range ids {
			if bitSet(differ, of[i]) {
				have = append(have, id)
			}
		}
		if len(have) > p2p.MaxNoteHaves {
			have = have[len(have)-p2p.MaxNoteHaves:]
		}
		resp, err := ask(&pb.NoteSyncRequest{Have: have, Differ: differ, AfterUnixMs: after.Ms, AfterId: after.ID})
		if err != nil {
			n.Log.Debug("room messages not synced", "peer", p.String(), "err", err)
			return true
		}
		added, last := n.takeSynced(g, sc, p, resp.Notes, time.Now())
		moved := placeBefore(after, last)
		if moved {
			after = last
		}
		if !resp.More || (added == 0 && !moved) {
			return true
		}
		// More is waiting: the list has to name what just arrived.
		if ids, err = n.Store.RoomNoteIDs(g.ID(), since); err != nil {
			return true
		}
		_, of = notePrints(salt, nb, ids)
	}
	return true
}

// ---------- offers ----------

// wantedNote is a room note a member offered and this node does not hold.
type wantedNote struct {
	group string
	gen   int64
	by    peer.ID   // who offered it first; counted in wantOf
	from  []peer.ID // who to ask, in turn
	at    time.Time // not asked for before at + noteWantAfter
	first time.Time // when it was first offered
	again bool      // a member that said "later" was put back once
}

// eagerLinks returns the members, of those connected, that get passed-on
// room notes in full. The order is this node's own (a random number drawn
// at start goes into it), so a member cannot arrange to be among them.
func (n *Node) eagerLinks(conns []peer.ID) map[peer.ID]bool {
	out := make(map[peer.ID]bool, noteEager)
	if len(conns) <= noteEager {
		for _, p := range conns {
			out[p] = true
		}
		return out
	}
	type keyed struct {
		p peer.ID
		k uint64
	}
	ks := make([]keyed, len(conns))
	for i, p := range conns {
		h := fnv.New64a()
		h.Write(n.notes.eagerSalt[:])
		h.Write([]byte(p))
		ks[i] = keyed{p, h.Sum64()}
	}
	slices.SortFunc(ks, func(a, b keyed) int {
		switch {
		case a.k < b.k:
			return -1
		case a.k > b.k:
			return 1
		}
		return 0
	})
	for _, k := range ks[:noteEager] {
		out[k.p] = true
	}
	return out
}

// NotesOffered records the room notes a member says it holds. Those this
// node lacks are asked for a moment later, if they did not arrive by then.
func (s *services) NotesOffered(remote peer.ID, offers []*pb.NoteOffer) {
	n := s.node()
	now := time.Now()
	start := false
	for _, o := range offers {
		g := n.Groups.Member(o.GroupId, remote)
		if g == nil || n.Host.AllLinked(g) {
			continue
		}
		sc := n.noteScope(o.GroupId)
		if sc.group == "" {
			continue
		}
		for _, id := range o.Ids {
			key := string(id)
			n.holdsKey(remote, key)
			if sk := seenKey(id, sc.gen); n.notes.seen.has(sk) || n.notes.refused.has(sk) {
				continue
			}
			n.notes.mu.Lock()
			w := n.notes.wanted[key]
			switch {
			case w != nil:
				if len(w.from) < 3 && !slices.Contains(w.from, remote) {
					w.from = append(w.from, remote)
				}
			case len(n.notes.wanted) < noteWantedMax && n.notes.wantOf[remote] < noteWantedPeer:
				n.notes.wanted[key] = &wantedNote{group: o.GroupId, gen: sc.gen, by: remote, from: []peer.ID{remote}, at: now, first: now}
				n.notes.wantOf[remote]++
				if !n.notes.wantRun {
					n.notes.wantRun, start = true, true
				}
			}
			n.notes.mu.Unlock()
		}
	}
	if start {
		go n.wantLoop()
	}
}

// dropWanted forgets an offered note. The caller holds notes.mu.
func (s *notes) dropWanted(key string, w *wantedNote) {
	delete(s.wanted, key)
	if s.wantOf[w.by]--; s.wantOf[w.by] <= 0 {
		delete(s.wantOf, w.by)
	}
}

// wantLoop asks for offered notes that did not arrive. It runs while
// there are any.
func (n *Node) wantLoop() {
	type ask struct {
		group string
		ids   [][]byte
	}
	for {
		select {
		case <-n.notes.stop:
			return
		case <-time.After(noteWantTick):
		}
		now := time.Now()
		asks := map[peer.ID]*ask{}
		n.notes.mu.Lock()
		for key, w := range n.notes.wanted {
			sk := seenKey([]byte(key), w.gen)
			if len(w.from) == 0 || now.Sub(w.first) > noteWantKeep || n.notes.seen.has(sk) || n.notes.refused.has(sk) || n.notes.gens[w.group] != w.gen {
				n.notes.dropWanted(key, w)
				continue
			}
			if now.Sub(w.at) < noteWantAfter {
				continue
			}
			// One request per member at a time, so a member that is slow
			// to answer holds up only what it offered itself; and a few
			// members at a time.
			p := w.from[0]
			a := asks[p]
			if a == nil {
				if n.notes.wantBusy[p] || len(n.notes.wantBusy)+len(asks) >= noteWantPeers {
					continue
				}
				a = &ask{group: w.group}
				asks[p] = a
			}
			if a.group != w.group || len(a.ids) >= p2p.MaxNoteWants {
				continue
			}
			a.ids = append(a.ids, []byte(key))
			// The next member that offered it is asked if this one
			// does not bring it.
			w.from, w.at = w.from[1:], now.Add(noteWantAfter)
		}
		if len(n.notes.wanted) == 0 {
			n.notes.wantRun = false
			n.notes.mu.Unlock()
			return
		}
		for p := range asks {
			n.notes.wantBusy[p] = true
		}
		n.notes.mu.Unlock()
		for p, a := range asks {
			go func() {
				n.askWanted(p, a.group, a.ids)
				n.notes.mu.Lock()
				delete(n.notes.wantBusy, p)
				n.notes.mu.Unlock()
			}()
		}
	}
}

// askWanted asks one member for notes it offered.
func (n *Node) askWanted(p peer.ID, groupID string, ids [][]byte) {
	g := n.Groups.Member(groupID, p)
	sc := n.noteScope(groupID)
	// Only over a connection that is there: nobody is dialled for this.
	if g == nil || sc.group == "" || !n.Host.Connected(p) {
		return
	}
	// The table of what is stored here holds the newest notes only.
	var want [][]byte
	for _, id := range ids {
		if n.Store.HasNote(id) {
			n.notes.seen.add(seenKey(id, sc.gen))
			continue
		}
		want = append(want, id)
	}
	if len(want) == 0 {
		return
	}
	ctx, cancel := n.noteCtx()
	defer cancel()
	ctx, cancel2 := context.WithTimeout(ctx, noteWantWait)
	defer cancel2()
	now := time.Now()
	resp, err := n.Host.SyncNotesWith(ctx, p, &pb.NoteSyncRequest{GroupId: groupID, Want: want, SinceUnixMs: now.Add(-sc.keep).UnixMilli()})
	if err != nil {
		n.Log.Debug("offered room messages not received", "peer", p.String(), "count", len(want), "err", err)
		if errors.Is(err, p2p.ErrRateLimited) {
			// It is asked once more, after the others that offered the
			// note. Not more often: a member must not keep an offer
			// alive by answering "later".
			n.notes.mu.Lock()
			for _, id := range want {
				if w := n.notes.wanted[string(id)]; w != nil && !w.again {
					w.again = true
					w.from = append(w.from, p)
				}
			}
			n.notes.mu.Unlock()
		}
		return
	}
	// Only what was asked for is taken, and it is taken exactly as if the
	// member had pushed it: counted against what the member may pass on
	// and against what each author may send. An offer must not be a way
	// around those limits.
	asked := make(map[string]bool, len(want))
	for _, id := range want {
		asked[string(id)] = true
	}
	var got []*pb.SignedNote
	for _, sn := range resp.Notes {
		if sn != nil && asked[string(noteKey(sn.Note))] && noteGroupOf(sn) == groupID {
			got = append(got, sn)
		}
	}
	if len(got) > 0 {
		(*services)(n).Notes(p, got)
	}
}
