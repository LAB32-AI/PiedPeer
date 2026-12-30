package p2p

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

// Every message has a maximum size and every read and write has a deadline.
const (
	smallMsg    = 64 << 10
	capsMsg     = 1 << 20
	frameMsg    = 1 << 20
	requestWait = 15 * time.Second
	writeWait   = 30 * time.Second
	idleWait    = 2 * time.Minute // between frames of a running stream
)

// What the requester of an inference waits for before the head (ADR 0012).
// A serving member says "accepted" when the request has a slot, and again
// every 20 seconds while its engine reads the prompt.
const (
	// For the first "accepted", plus the time the request may wait for a
	// slot and the time its body may take to arrive (acceptTransit).
	acceptWait = 5 * time.Second
	aliveWait  = 45 * time.Second // between "accepted" frames, until the head
	// headWait bounds the whole time until the head. A member that goes
	// on saying "accepted" is not waited for longer than a silent one was
	// before these frames existed.
	headWait = 10 * time.Minute
)

// AcceptedEvery is how often a serving member repeats "accepted" while
// its engine has not begun to answer: once when the request has its slot,
// and once more for every AcceptedEvery that pass after that. A requester
// takes no more than that (finding R2-ROUTE-1): its clock for a request
// starts when it writes the request, which is before the member's, so
// frame number n of an honest member cannot come before (n-1) times
// AcceptedEvery have passed. A tenth of AcceptedEvery is allowed for
// clocks that do not run alike. Until headWait ends that is 31 frames at
// most. A frame that comes sooner is a protocol error: the member has
// failed before the first token.
const AcceptedEvery = 20 * time.Second

// inferSendFloor is the slowest a member may take its answer, in bytes a
// second, counted over the whole answer and only while a write waits for
// the member (the time the engine takes is not the member's). Before,
// every frame had writeWait of its own, whatever its size: a member that
// took one small frame every 29 seconds was sent to for hours (finding
// R2-ROUTE-2). A stream's flow control lets a sender go on in steps of
// half a window (128 kB with the library's settings), so a slow honest
// reader is seen to take nothing for a while and then much at once; that
// is why the floor is on the average and not on each frame. An answer is
// text: 4 kB a second is more than a person reads, and less than any
// link a relay passes on.
const inferSendFloor = 4 << 10

// inferSendAllowance is how long writing the first n bytes of an answer
// may take in all.
func inferSendAllowance(n int64) time.Duration {
	return writeWait + time.Duration(n)*time.Second/inferSendFloor
}

// inferSendStall is the longest one write of an answer waits for the
// member, whatever the member took before: without it a member that took
// the first megabyte at once had earned four minutes (an hour, for the
// longest answer) in which it could take nothing while the rest of the
// answer was held for it. A sender goes on when the reader has taken half
// a stream window; the window is 256 kB until a fast reader makes it
// grow. Two minutes are a whole window of 256 kB at 2.1 kB a second, and
// half of one at 1.1 kB a second: a member at the floor is not cut by it.
const inferSendStall = 2 * time.Minute

// inferWriteWait is how long the next write of an answer may take, when
// sent bytes have been handed to writes (this one included) and those
// writes took spent.
func inferWriteWait(sent int64, spent time.Duration) time.Duration {
	return min(inferSendAllowance(sent)-spent, inferSendStall)
}

// acceptFloor is the slowest a request's body is taken to travel, in
// bytes a second, when the wait for the first "accepted" is set. The wait
// began when the request was written, and writing only hands the bytes
// on: a yamux stream takes what fits the receiver's window (256 kB, up
// to 16 MiB once it has grown) into the session's queue and the socket,
// a QUIC stream what fits its window (up to 10 MiB), and Write returns.
// A request of 4 MiB on a slow link was still on its way when the five
// seconds ended; the member counted as failed and the prompt went to the
// next one. At 64 kB a second the largest request (4 MiB) adds 64
// seconds, one of 16 kB a quarter of a second.
const acceptFloor = 64 << 10

// acceptTransit is the time added to the wait for the first "accepted"
// for a request body of n bytes.
func acceptTransit(n int) time.Duration {
	return time.Duration(n) * time.Second / acceptFloor
}

// newReader is the buffered reader of one stream. Most streams carry one
// short message each way. With 32 kB for each, these buffers were 36 % of
// all memory a simulated group of 200 allocated (docs/PERF-REVIEW.md F4).
// A message longer than the buffer is read into memory of its own that
// grows as its bytes arrive (readMsg); a piece of a model file does not
// pass through here. What a message may be at most is checked in readMsg.
func newReader(r io.Reader) *bufio.Reader { return bufio.NewReaderSize(r, 4<<10) }

func writeMsg(w io.Writer, m proto.Message) error {
	_, err := protodelim.MarshalTo(w, m)
	return err
}

// readMsg reads one message: its length, then that many bytes. The length
// is the sender's word. It is refused above max, and below that no memory
// is taken for bytes that have not arrived: a message that fits the
// reader's buffer is decoded from it, a longer one is read into memory
// that starts at the buffer's size and doubles as the bytes come in.
// (protodelim sets the whole stated length aside at once: 768 streams that
// each said "4 MiB follow" and sent 4 kB held 712 MiB,
// docs/SECURITY-REVIEW.md, S4.)
//
// The error is io.EOF only if nothing was read.
func readMsg(r *bufio.Reader, m proto.Message, max int) error {
	return readChecked(r, m, max, nil)
}

// readChecked is readMsg with a look at the message's bytes before they
// are decoded: check walks them and refuses what would become far larger
// decoded than it is on the wire.
func readChecked(r *bufio.Reader, m proto.Message, max int, check func(raw []byte) error) error {
	size, err := binary.ReadUvarint(r)
	if err != nil {
		return err
	}
	if size > uint64(max) {
		return fmt.Errorf("message of %d bytes, the limit is %d", size, max)
	}
	n := int(size)
	if n <= r.Size() {
		b, err := r.Peek(n)
		if err != nil {
			return unexpectedEOF(err)
		}
		defer r.Discard(n)
		if check != nil {
			if err := check(b); err != nil {
				return err
			}
		}
		return proto.Unmarshal(b, m)
	}
	b := make([]byte, r.Size())
	for have := 0; ; {
		if _, err := io.ReadFull(r, b[have:]); err != nil {
			return unexpectedEOF(err)
		}
		if have = len(b); have == n {
			break
		}
		more := make([]byte, min(2*have, n))
		copy(more, b)
		b = more
	}
	if check != nil {
		if err := check(b); err != nil {
			return err
		}
	}
	return proto.Unmarshal(b, m)
}

// How many entries of repeated fields these messages may hold, counted
// before they are decoded (counted). Each is well above what a node of
// ours sends, so that no answer of an honest member is refused.
const (
	// A node that looks for a model names at most 4 (CapsRequest.want);
	// the handler reads the first 4.
	capsWantEntries = 16
	// An answer about what a member offers: its models and their names,
	// the engine's features, and up to 128 members it has heard of with
	// up to 16 models of 2 names each (at most 6,272 entries), all
	// together. That leaves room for 1,900 models and names of the
	// member's own; a member that offers more to one group has its
	// answer refused. Decoded, this many empty entries are at most
	// 1.5 MB (98 MB were measured for an answer of 1 MiB without the
	// count).
	capsEntries = 8192
	// A member sends at most 16 signatures with a manifest.
	manifestSigEntries = 64
)

// counted returns a check for readChecked: the bytes of a message of m's
// type may hold at most max entries of repeated fields, all fields and
// all depths together. An empty entry of a repeated field is two bytes on
// the wire and 24 to 190 bytes once decoded (measured: 40 to 94 times),
// so the entries are counted in the bytes as they arrived and a message
// with too many is not decoded. max is the sum of what the checks after
// decoding allow, so nothing they would accept is refused here.
func counted(m proto.Message, max int) func(raw []byte) error {
	md := m.ProtoReflect().Descriptor()
	return func(raw []byte) error {
		left := max
		return countEntries(md, raw, &left, 0)
	}
}

// packedEntries is how many numbers one packed field holds.
func packedEntries(kind protoreflect.Kind, field []byte) int {
	in, _ := protowire.ConsumeBytes(field)
	switch kind {
	case protoreflect.Fixed32Kind, protoreflect.Sfixed32Kind, protoreflect.FloatKind:
		return len(in) / 4
	case protoreflect.Fixed64Kind, protoreflect.Sfixed64Kind, protoreflect.DoubleKind:
		return len(in) / 8
	}
	n := 0
	for _, b := range in {
		if b < 0x80 { // the last byte of a varint
			n++
		}
	}
	return n
}

// countEntries walks the fields of a serialized message without decoding
// or copying, and takes one from left for every entry of a repeated field.
func countEntries(md protoreflect.MessageDescriptor, raw []byte, left *int, depth int) error {
	if depth > 8 {
		return errors.New("message nested too deep")
	}
	fields := md.Fields()
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return errors.New("bad field tag")
		}
		m := protowire.ConsumeFieldValue(num, typ, raw[n:])
		if m < 0 {
			return errors.New("bad field value")
		}
		val := raw[n : n+m]
		raw = raw[n+m:]
		f := fields.ByNumber(num)
		if f == nil {
			continue // an unknown field is kept as its bytes
		}
		isMsg := f.Kind() == protoreflect.MessageKind
		if f.IsList() || f.IsMap() {
			entries := 1
			if typ == protowire.BytesType && !isMsg && f.Kind() != protoreflect.BytesKind && f.Kind() != protoreflect.StringKind {
				entries = packedEntries(f.Kind(), val)
			}
			if *left -= entries; *left < 0 {
				return errors.New("too many entries")
			}
		}
		if isMsg && typ == protowire.BytesType {
			in, _ := protowire.ConsumeBytes(val)
			if err := countEntries(f.Message(), in, left, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// readSync reads a RosterSync. A delta in it is counted before it is
// decoded (group.CheckSync).
func readSync(r *bufio.Reader, in *pb.RosterSync) error {
	return readChecked(r, in, group.MaxRosterBytes+1024, group.CheckSync)
}

func unexpectedEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// memberOnly refuses a stream unless the authenticated remote peer is in
// one of our groups right now. Each handler then checks the group the
// request names (inGroup).
func (h *Host) memberOnly(next network.StreamHandler) network.StreamHandler {
	return func(s network.Stream) {
		if !h.groups.IsMember(s.Conn().RemotePeer()) {
			_ = s.Reset()
			return
		}
		next(s)
	}
}

// inGroup reports whether the remote peer is, right now, a member of the
// group a request names. A group this node is not in and a group the peer
// is not in give the same answer, so a peer cannot find out which groups
// this node belongs to.
func (h *Host) inGroup(groupID string, remote peer.ID) bool {
	return groupID != "" && h.groups.Member(groupID, remote) != nil
}

// ---------- join and roster ----------

func (h *Host) handleJoin(s network.Stream) {
	defer s.Close()
	remote := s.Conn().RemotePeer()
	now := time.Now()
	// A member that asks to join one more group has the time of a
	// request. A peer in no group has what is left of the time it may
	// stay connected, counted from its connection and not from this
	// stream: a stream opened just before that time was over, with
	// nothing sent on it, bought the time of one more request (second
	// security review, R2-GROUP-2). And one answer is all it gets on one
	// connection: after a refusal its further join streams are not read
	// (878 refusals a second were measured, each a line in the log,
	// R2-GROUP-3).
	deadline := now.Add(requestWait)
	if !h.allowed(remote) {
		h.mu.Lock()
		at, was := h.turned[remote]
		h.mu.Unlock()
		if was && !s.Conn().Stat().Opened.After(at) {
			_ = s.Reset()
			return
		}
		if left := h.strangerTime(remote, now) - h.strangerAge(remote, now); left < requestWait {
			deadline = now.Add(left)
		}
	}
	// While the request is handled, a pass over the connections leaves
	// this peer alone (enforceRoster). That lasts at most requestWait: the
	// request ends with a new member or with a closed connection.
	h.mu.Lock()
	h.joining[remote]++
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		if h.joining[remote]--; h.joining[remote] <= 0 {
			delete(h.joining, remote)
		}
		h.mu.Unlock()
	}()
	_ = s.SetDeadline(deadline)
	var req pb.JoinRequest
	if err := readMsg(newReader(s), &req, smallMsg); err != nil {
		_ = s.Reset()
		// A stranger that opens a join stream and sends no usable request
		// has had its turn: it does not keep the connection, and when it
		// comes back within a minute it has the short time of a peer that
		// did not ask at all.
		if !h.allowed(remote) {
			h.noteTurned(remote, time.Now())
			_ = h.H.Network().ClosePeer(remote)
		}
		return
	}
	// The request is here: what follows is this node's own work.
	_ = s.SetDeadline(time.Now().Add(requestWait))
	addr := s.Conn().RemoteMultiaddr().String()
	sr, err := h.groups.AcceptJoin(remote, &req, []string{addr})
	if err != nil {
		h.logRefused(remote, err.Error())
		// A peer that is in a group already (it asked for one more) keeps
		// its connection. Any other is closed once the answer has had
		// half a second to arrive, and is remembered: somebody who tries
		// again with a good invite connects again and has strangerAgain
		// for the request.
		stranger := !h.allowed(remote)
		if stranger {
			h.noteTurned(remote, time.Now())
		}
		_ = writeMsg(s, &pb.JoinResponse{Error: err.Error()})
		if stranger {
			go func() {
				time.Sleep(500 * time.Millisecond)
				if !h.allowed(remote) {
					_ = h.H.Network().ClosePeer(remote)
				}
			}()
		}
		return
	}
	h.log.Info("a peer joined the group", "peer", remote.String())
	_ = writeMsg(s, &pb.JoinResponse{Ok: true, Roster: sr})
}

// logRefused writes the warning for a refused join: one line a minute for
// one peer. The others are counted, and the count is in that peer's next
// line. Every refusal was a line before, and a peer with no invite could
// ask as fast as the node answered. The reason is the node's own text;
// the token is never logged.
func (h *Host) logRefused(p peer.ID, reason string) {
	now := time.Now()
	h.mu.Lock()
	e, seen := h.refused[p]
	if seen && now.Sub(e.at) < time.Minute {
		e.more++
		h.refused[p] = e
		h.mu.Unlock()
		return
	}
	if len(h.refused) >= 1024 {
		// Peer IDs cost nothing to make: what is remembered is bounded.
		for q, x := range h.refused {
			if now.Sub(x.at) >= time.Minute {
				delete(h.refused, q)
			}
		}
		if len(h.refused) >= 1024 {
			clear(h.refused)
		}
	}
	h.refused[p] = refusedJoin{at: now}
	h.mu.Unlock()
	h.log.Warn("join refused", "peer", p.String(), "reason", reason, "refused_since_last_line", e.more)
}

// refusedJoin is when a peer's refused join was last written to the log,
// and how many more were refused since.
type refusedJoin struct {
	at   time.Time
	more int
}

// handleRoster accepts a roster from a member of any of this node's groups
// (rosterPeer; it is verified by the owner's signature) and answers with
// ours for the same group, only if the remote peer is a member of that
// group.
func (h *Host) handleRoster(s network.Stream) {
	defer s.Close()
	remote := s.Conn().RemotePeer()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	var in pb.RosterSync
	if err := readSync(newReader(s), &in); err != nil {
		_ = s.Reset()
		return
	}
	out := &pb.RosterSync{}
	behind := false // the sender will send its roster next
	if in.Roster == nil && in.GroupId != "" {
		// The usual exchange: the sender holds this version.
		g := h.groups.Member(in.GroupId, remote)
		if g != nil {
			h.noteStamp(g.ID(), remote, in.Version, in.ListExpires)
			v, exp := g.Stamp()
			switch {
			case v > in.Version || v == in.Version && exp > in.ListExpires:
				h.rosterFor(g, out, in.DeltaOk, in.Version)
			default:
				out.GroupId, out.Version, out.ListExpires, out.DeltaOk = in.GroupId, v, exp, true
				behind = v < in.Version || exp < in.ListExpires
			}
		} else if g := h.groups.ClosingGroup(in.GroupId); g != nil && slices.Contains(g.Untold(), remote) {
			out.Roster = g.Outgoing()
		}
		if err := writeMsg(s, out); err != nil {
			return
		}
		// What the sender sends next, checked: a delta that gives no
		// valid roster is answered with a request for the whole roster.
		var r *pb.Roster
		var sr *pb.SignedRoster
		if behind {
			rd := newReader(s)
			for tries := 0; ; tries++ {
				in.Reset()
				if err := readSync(rd, &in); err != nil {
					_ = s.Reset()
					return
				}
				sr = in.Roster
				if in.Delta == nil {
					break // the whole roster, or nothing more
				}
				var err error
				if sr, err = g.FromDelta(in.Delta); err == nil {
					if r, err = g.VerifyRoster(sr); err == nil {
						break
					}
				}
				r, sr = nil, nil
				// Another link was faster and the delta no longer fits:
				// say what is held now. Anything else: the whole roster.
				again := &pb.RosterSync{NeedFull: true}
				stale := errors.Is(err, group.ErrDeltaStale)
				if !stale {
					h.rosterStats.deltaFailed.Add(1)
				}
				if tries >= 2 {
					// Three deltas on one stream gave no roster. If they
					// no longer fitted, the roster here changes faster
					// than deltas for it arrive, and others bring it up
					// to date: asking for the whole roster would not be
					// faster (at 1,000 nodes joining, 12,118 whole
					// rosters were sent for this reason alone). If they
					// were wrong, the sender is not asked for more: each
					// one costs a check of up to 2 MiB
					// (docs/SECURITY-REVIEW.md, S3).
					_ = s.Reset()
					return
				}
				if stale {
					v, exp := g.Stamp()
					again = &pb.RosterSync{GroupId: g.ID(), Version: v, ListExpires: exp, DeltaOk: true}
				}
				if writeMsg(s, again) != nil {
					_ = s.Reset()
					return
				}
			}
			_ = writeMsg(s, &pb.RosterSync{}) // received
		}
		_ = s.CloseWrite()
		_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
		_, _ = io.Copy(io.Discard, io.LimitReader(s, smallMsg))
		if r != nil {
			h.applied(h.take(r, sr, remote))(remote)
		} else {
			h.applyRoster(sr, remote)
		}
		// What the sender holds was noted from what it said above. A
		// roster sent to it here is not noted: nothing says it arrived.
		return
	}
	// A pushed roster is checked once, here; what was checked is applied
	// below.
	var r *pb.Roster
	if in.Roster != nil {
		var err error
		if r, err = h.groups.VerifyRoster(in.Roster); err != nil {
			h.log.Debug("ignored a roster", "from", remote.String(), "err", err)
		} else {
			if g := h.groups.Member(r.GroupId, remote); g != nil {
				out.Roster = g.Signed()
			} else if g := h.groups.ClosingGroup(r.GroupId); g != nil && slices.Contains(g.Untold(), remote) {
				// A member of a group this node closed learns it here; it
				// counts as told only once a roster sent to it arrived.
				out.Roster = g.Outgoing()
			}
		}
	}
	_ = writeMsg(s, out)
	// Applying the roster can end the connection (this node was removed,
	// or the group was closed). The sender counts the roster as delivered
	// only when our answer reaches it, so wait until it has read the
	// answer and closed its side, for a moment at most.
	_ = s.CloseWrite()
	_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.Copy(io.Discard, io.LimitReader(s, smallMsg))
	if r != nil {
		h.applied(h.take(r, in.Roster, remote))(remote)
	}
}

// rosterStats counts how rosters were sent, for the simulation's report.
type rosterStats struct {
	whole, deltas, wholeBytes, deltaBytes, deltaFailed atomic.Int64
	asked                                              atomic.Int64 // exchanges outside the links (askOutside)
}

// RosterAsks returns how many times this node asked for a roster outside
// its links.
func (h *Host) RosterAsks() int64 { return h.rosterStats.asked.Load() }

// RosterStats returns how many rosters this node sent whole and as a
// delta, the bytes of each kind, and how many deltas it received that gave
// no valid roster.
func (h *Host) RosterStats() (whole, deltas, wholeBytes, deltaBytes, deltaFailed int64) {
	st := &h.rosterStats
	return st.whole.Load(), st.deltas.Load(), st.wholeBytes.Load(), st.deltaBytes.Load(), st.deltaFailed.Load()
}

// rosterFor puts this node's roster of a group into a message for a
// member that holds version has: as a delta if the member takes deltas and
// this node can make one, whole otherwise (ADR 0010).
func (h *Host) rosterFor(g *group.Group, out *pb.RosterSync, deltaOK bool, has uint64) {
	if deltaOK && !h.opts.NoRosterDeltas {
		if out.Delta = g.DeltaFrom(has); out.Delta != nil {
			h.rosterStats.deltas.Add(1)
			h.rosterStats.deltaBytes.Add(int64(proto.Size(out.Delta)))
			return
		}
	}
	out.Roster = g.Signed()
	h.rosterStats.whole.Add(1)
	h.rosterStats.wholeBytes.Add(int64(proto.Size(out.Roster)))
}

func (h *Host) applyRoster(sr *pb.SignedRoster, from peer.ID) {
	if sr == nil {
		return
	}
	r, err := h.groups.VerifyRoster(sr)
	if err != nil {
		h.applied(group.Ignored, fmt.Errorf("roster rejected: %w", err))(from)
		return
	}
	h.applied(h.take(r, sr, from))(from)
}

// take applies a roster that was just verified (r is what VerifyRoster
// returned for sr). If it ends the group for this node, the peer it came
// from is remembered first, so that its other streams are still answered
// (rosterPeer).
//
// "Ends the group" is asked of the group as it is held now: this node is
// in it, the roster is newer than the one held, and it is closed or does
// not name this node. A roster that does not name this node was not
// enough: every roster from before this node joined is one, any member
// that joined earlier holds it, and by sending it, again and again, a
// member kept its roster streams answered after it was removed, and 64
// of them filled the table so that the owner's last roster of a closed
// group was not noted (second security review, "to check").
func (h *Host) take(r *pb.Roster, sr *pb.SignedRoster, from peer.ID) (group.ApplyResult, error) {
	self := h.self.String()
	if g := h.groups.Get(r.GroupId); g != nil && r.Version > g.Version() &&
		(r.Closed || !slices.ContainsFunc(r.Members, func(m *pb.Member) bool { return m.PeerId == self })) {
		h.noteToldBy(from)
	}
	return h.groups.ApplyVerified(r, sr, "")
}

// applied logs what taking a roster did.
func (h *Host) applied(res group.ApplyResult, err error) func(from peer.ID) {
	return func(from peer.ID) {
		switch {
		case err != nil:
			h.log.Debug("ignored a roster", "from", from.String(), "err", err)
		case res == group.Updated:
			h.log.Info("group roster updated", "from", from.String())
		case res == group.RemovedSelf:
			h.log.Warn("this node was removed from a group by its owner")
		case res == group.Closed:
			h.log.Warn("a group was closed by its owner")
		}
	}
}

// SyncRoster exchanges, with a peer, the roster of every group we share
// with it; the newer valid one wins on both sides.
func (h *Host) SyncRoster(ctx context.Context, p peer.ID) error {
	var first error
	for _, g := range h.groups.Shared(p) {
		if err := h.syncRoster(ctx, p, g); err != nil && first == nil {
			first = err
		}
	}
	for _, g := range h.groups.Closing() {
		h.tellClosed(g, p)
	}
	return first
}

// syncRoster brings our roster of one group and a member's in line. Only
// the side that is behind is sent a roster, and of that only what changed
// if the other side can say (ADR 0010); if both hold the same, a few
// bytes go each way.
func (h *Host) syncRoster(ctx context.Context, p peer.ID, g *group.Group) error {
	again, err := h.syncRosterOnce(ctx, p, g, !h.opts.NoRosterDeltas)
	for tries := 0; errors.Is(err, errRosterMoved) && tries < 2; tries++ {
		again, err = h.syncRosterOnce(ctx, p, g, true)
	}
	if again {
		// The delta we were sent gave no valid roster: the whole one.
		_, err = h.syncRosterOnce(ctx, p, g, false)
	}
	if errors.Is(err, errRosterMoved) {
		err = nil // a later exchange brings the rest
	}
	return err
}

// errRosterMoved: a delta arrived for a version this node no longer holds.
var errRosterMoved = errors.New("the roster changed while a delta for it was on its way")

func (h *Host) syncRosterOnce(ctx context.Context, p peer.ID, g *group.Group, deltaOK bool) (again bool, err error) {
	v, exp := g.Stamp()
	if v == 0 {
		return false, nil
	}
	s, err := h.H.NewStream(network.WithAllowLimitedConn(ctx, "roster"), p, h.pid("roster"))
	if err != nil {
		return false, err
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	if err := writeMsg(s, &pb.RosterSync{GroupId: g.ID(), Version: v, ListExpires: exp, DeltaOk: deltaOK}); err != nil {
		return false, err
	}
	var in pb.RosterSync
	rd := newReader(s)
	if err := readSync(rd, &in); err != nil {
		return false, err
	}
	if in.Roster == nil && in.Delta == nil && in.GroupId == g.ID() {
		h.noteStamp(g.ID(), p, in.Version, in.ListExpires)
	}
	if in.Roster == nil && in.Delta == nil && in.GroupId == g.ID() && (in.Version < v || in.Version == v && in.ListExpires < exp) {
		// The member is behind: it waits for our roster. sentV and
		// sentExp are read before the roster is: what is sent is that
		// version or a newer one, never an older.
		sentV, sentExp := v, exp
		out := &pb.RosterSync{}
		h.rosterFor(g, out, in.DeltaOk, in.Version)
		if err := writeMsg(s, out); err != nil {
			return false, err
		}
		var ack pb.RosterSync
		if err := readChecked(rd, &ack, smallMsg, group.CheckSync); err != nil {
			return false, err
		}
		// After a delta the member may ask for more: the whole roster,
		// or, if its roster moved on meanwhile (another link was
		// faster), what changed from the version it holds now.
		for tries := 0; out.Delta != nil && (ack.NeedFull || ack.GroupId != "") && tries < 4; tries++ {
			out = &pb.RosterSync{}
			nv, nexp := g.Stamp()
			sentV, sentExp = nv, nexp
			switch {
			case ack.NeedFull:
				h.rosterFor(g, out, false, 0)
			case ack.GroupId == g.ID() && (ack.Version < nv || ack.Version == nv && ack.ListExpires < nexp):
				h.rosterFor(g, out, ack.DeltaOk, ack.Version)
			}
			if err := writeMsg(s, out); err != nil {
				return false, err
			}
			ack.Reset()
			if err := readChecked(rd, &ack, smallMsg, group.CheckSync); err != nil {
				return false, err
			}
		}
		if !ack.NeedFull && ack.GroupId == "" && (out.Roster != nil || out.Delta != nil) {
			// The member said that it took what was sent. Only that is
			// noted, not what this node holds by now: a change that
			// arrived here meanwhile (a removal, say) was not in it, and
			// the member must still be told.
			h.noteStamp(g.ID(), p, sentV, sentExp)
		}
	}
	_ = s.Close() // the other side waits for this before it acts on the roster
	if in.Delta != nil {
		sr, err := g.FromDelta(in.Delta)
		if err == nil {
			var r *pb.Roster
			if r, err = g.VerifyRoster(sr); err == nil {
				_, err = h.take(r, sr, p)
			}
		}
		if errors.Is(err, group.ErrDeltaStale) {
			// Another link was faster. If that left this node behind
			// still, the next exchange says so.
			return false, errRosterMoved
		}
		if err != nil {
			h.rosterStats.deltaFailed.Add(1)
			h.log.Debug("a roster delta gave no valid roster", "from", p.String(), "err", err)
			return deltaOK, nil
		}
		h.log.Info("group roster updated", "from", p.String())
		return false, nil
	}
	h.applyRoster(in.Roster, p)
	return false, nil
}

// pushRoster sends a roster as it is and takes the receiver's in return.
// It is for a peer that is no longer in the group, which must still learn
// that from the roster that leaves it out, and for a closed group.
func (h *Host) pushRoster(ctx context.Context, p peer.ID, sr *pb.SignedRoster) error {
	if sr == nil {
		return nil
	}
	s, err := h.H.NewStream(network.WithAllowLimitedConn(ctx, "roster"), p, h.pid("roster"))
	if err != nil {
		return err
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	if err := writeMsg(s, &pb.RosterSync{Roster: sr}); err != nil {
		return err
	}
	var in pb.RosterSync
	if err := readSync(newReader(s), &in); err != nil {
		return err
	}
	_ = s.Close() // the other side waits for this before it acts on the roster
	h.applyRoster(in.Roster, p)
	return nil
}

// ---------- capabilities ----------

func (h *Host) handleCaps(s network.Stream) {
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	var req pb.CapsRequest
	if err := readChecked(newReader(s), &req, smallMsg, counted(&req, capsWantEntries)); err != nil || !h.inGroup(req.GroupId, s.Conn().RemotePeer()) {
		_ = s.Reset()
		return
	}
	var want []string
	for _, w := range req.Want {
		if len(want) < 4 && w != "" && len(w) <= 128 {
			want = append(want, w)
		}
	}
	_ = writeMsg(s, h.svc.Caps(req.GroupId, s.Conn().RemotePeer(), req.Known, req.Known && req.Again, want))
}

// QueryCaps asks a peer what it offers to a group now. The answer is an unverified claim.
// With known set the peer also says what it has heard about other members.
func (h *Host) QueryCaps(ctx context.Context, groupID string, p peer.ID, known bool) (*pb.CapsResponse, time.Duration, error) {
	return h.queryCaps(ctx, &pb.CapsRequest{GroupId: groupID, Known: known}, p)
}

// QueryKnown is QueryCaps with known set. With again the peer leaves out
// what it told this node before and what has not changed since.
func (h *Host) QueryKnown(ctx context.Context, groupID string, p peer.ID, again bool) (*pb.CapsResponse, time.Duration, error) {
	return h.queryCaps(ctx, &pb.CapsRequest{GroupId: groupID, Known: true, Again: again}, p)
}

// QueryCapsFor is QueryCaps by a node that looks for a model: the peer
// also names members it has heard to have it.
func (h *Host) QueryCapsFor(ctx context.Context, groupID string, p peer.ID, want []string) (*pb.CapsResponse, time.Duration, error) {
	return h.queryCaps(ctx, &pb.CapsRequest{GroupId: groupID, Want: want}, p)
}

func (h *Host) queryCaps(ctx context.Context, req *pb.CapsRequest, p peer.ID) (*pb.CapsResponse, time.Duration, error) {
	start := time.Now()
	s, err := h.open(ctx, p, "caps")
	if err != nil {
		return nil, 0, err
	}
	defer s.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = s.SetDeadline(dl)
	} else {
		_ = s.SetDeadline(time.Now().Add(requestWait))
	}
	if err := writeMsg(s, req); err != nil {
		return nil, 0, err
	}
	var resp pb.CapsResponse
	if err := readChecked(newReader(s), &resp, capsMsg, counted(&resp, capsEntries)); err != nil {
		return nil, 0, err
	}
	return &resp, time.Since(start), nil
}

// ---------- inference ----------

func (h *Host) handleInfer(s network.Stream) {
	remote := s.Conn().RemotePeer()
	r := newReader(s)
	_ = s.SetReadDeadline(time.Now().Add(requestWait))
	var req pb.InferRequest
	if err := readMsg(r, &req, h.opts.MaxRequestBytes+smallMsg); err != nil {
		_ = s.Reset()
		return
	}
	_ = s.SetReadDeadline(time.Time{})
	if !h.inGroup(req.GroupId, remote) {
		_ = s.SetWriteDeadline(time.Now().Add(writeWait))
		_ = writeMsg(s, &pb.InferFrame{Kind: &pb.InferFrame_Error{Error: &pb.InferError{Code: pb.ErrorCode_NOT_MEMBER, Message: "not a member of that group"}}})
		_ = s.Close()
		return
	}
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	// If the requester leaves the group while this runs, it is cancelled.
	defer h.track(req.GroupId, remote, cancel)()
	// A write that waits for the requester does not see the cancellation:
	// the stream is reset, which ends it at once. (Deferred after cancel,
	// so a request that ends in order is not reset by its own cancel.)
	stopReset := context.AfterFunc(ctx, func() { _ = s.Reset() })
	defer stopReset()
	if !h.inGroup(req.GroupId, remote) { // removed between the check and the registration
		_ = s.Reset()
		return
	}
	// The requester keeps its write side open and sends nothing more. Any
	// read result therefore means it went away or reset the stream: cancel
	// generation at once so the slot is freed.
	finished := make(chan struct{})
	go func() {
		var b [1]byte
		_, _ = r.Read(b[:])
		select {
		case <-finished:
		default:
			cancel()
		}
	}()
	var finishOnce sync.Once
	finish := func() { finishOnce.Do(func() { close(finished) }) }
	// The frames of one answer are written by one goroutine at a time.
	// Together their writes may take writeWait and the time their bytes
	// take at inferSendFloor: the deadline moves on with what was written.
	var sent int64
	var spent time.Duration
	send := func(f *pb.InferFrame) error {
		// After the last frame the requester closes its side; that is the
		// normal end of the stream, not a cancellation.
		if f.GetDone() != nil || f.GetError() != nil {
			finish()
		}
		began := time.Now()
		sent += int64(proto.Size(f))
		_ = s.SetWriteDeadline(began.Add(inferWriteWait(sent, spent)))
		err := writeMsg(s, f)
		spent += time.Since(began)
		if err != nil {
			cancel()
			return err
		}
		return nil
	}
	h.svc.Infer(ctx, remote, &req, send)
	finish()
	if ctx.Err() != nil {
		_ = s.Reset()
		return
	}
	_ = s.Close()
}

// InferStream is the requester's side of a running inference stream.
type InferStream struct {
	s network.Stream
	r *bufio.Reader
	// Before the head: how long to wait for the first "accepted" frame
	// and for each one after it, and when the head must have come.
	accept, alive time.Duration
	transit       time.Duration // added to accept: for the request's body to arrive
	headBy        time.Time
	accepted      bool
	head          bool
	begun         bool // the first bytes of the answer have come
	// For the count of "accepted" frames: when the request was written,
	// how often an honest member repeats the frame, how many came.
	sent       time.Time
	every      time.Duration
	accepts    int
	onAccepted func()
}

// Infer opens a stream to a peer and sends the request.
func (h *Host) Infer(ctx context.Context, p peer.ID, req *pb.InferRequest) (*InferStream, error) {
	s, err := h.open(ctx, p, "infer")
	if err != nil {
		return nil, err
	}
	_ = s.SetWriteDeadline(time.Now().Add(writeWait))
	if err := writeMsg(s, req); err != nil {
		_ = s.Reset()
		return nil, err
	}
	_ = s.SetWriteDeadline(time.Time{})
	is := &InferStream{s: s, r: newReader(s), accept: acceptWait + time.Duration(req.WaitMs)*time.Millisecond,
		alive: aliveWait, transit: acceptTransit(len(req.Body)), headBy: time.Now().Add(headWait),
		sent: time.Now(), every: AcceptedEvery}
	// Reset the stream when the caller's context ends: that is the cancel signal.
	go func() {
		<-ctx.Done()
		_ = s.Reset()
	}()
	return is, nil
}

// Waits replaces how long Recv waits for the first "accepted" frame and
// between such frames. Tests shorten them; call it before the first Recv.
// How often the member is taken to repeat the frame follows from alive,
// in the proportion of AcceptedEvery to aliveWait (20 to 45, 4 to 9).
func (is *InferStream) Waits(accept, alive time.Duration) {
	is.accept, is.alive = accept, alive
	is.every = alive / 9 * 4
}

// OnAccepted sets a function that Recv calls when the member's first
// "accepted" frame has come. Call it before the first Recv.
func (is *InferStream) OnAccepted(f func()) { is.onAccepted = f }

// Recv returns the next frame that is not "accepted": the head, data, the
// end or an error. Before the head the serving member must have said
// "accepted" in time and must go on saying it; a member that does not is
// given up (the error is returned and the caller tries another member).
//
// The answer has begun with its first data frame, and a data frame holds
// at least one byte: a serving node sends no empty one (services.Infer
// cuts what its engine wrote into frames of 1 to 32 kB). An empty data
// frame is a protocol error. Until the answer has begun the time bound
// to the head (headWait) stays in force, so a head with nothing after it
// buys no more time than no head.
func (is *InferStream) Recv() (*pb.InferFrame, error) {
	for {
		wait := idleWait
		if !is.begun {
			if !is.head {
				wait = is.alive
				if !is.accepted {
					wait = is.accept + is.transit
				}
			}
			left := time.Until(is.headBy)
			if left <= 0 {
				// Said here and not left to the read deadline: a read
				// of frames that have already arrived may succeed
				// after its deadline.
				return nil, errors.New("the member did not begin its answer in time")
			}
			if left < wait {
				wait = left
			}
		}
		_ = is.s.SetReadDeadline(time.Now().Add(wait))
		var f pb.InferFrame
		if err := readMsg(is.r, &f, frameMsg); err != nil {
			var timeout net.Error
			if !is.head && errors.As(err, &timeout) && timeout.Timeout() {
				if !is.accepted {
					return nil, errors.New("the member did not accept the request in time")
				}
				return nil, errors.New("the member accepted the request and then gave no sign of life")
			}
			return nil, err
		}
		switch {
		case f.GetAccepted() != nil:
			if is.head {
				return nil, errors.New("protocol error: \"accepted\" after the head")
			}
			is.accepts++
			if time.Since(is.sent) < time.Duration(is.accepts-1)*is.every-is.every/10 {
				return nil, errors.New("protocol error: more \"accepted\" frames than a member sends")
			}
			if !is.accepted && is.onAccepted != nil {
				is.onAccepted()
			}
			is.accepted = true
			continue
		case f.GetError() != nil:
			// A refusal may come first, without "accepted".
		case !is.accepted:
			return nil, errors.New("protocol error: the member did not accept the request before answering it")
		case f.GetHead() != nil:
			is.head = true
		default:
			if d, ok := f.Kind.(*pb.InferFrame_Data); ok {
				if len(d.Data) == 0 {
					return nil, errors.New("protocol error: a data frame without data")
				}
				is.begun = true
			}
		}
		return &f, nil
	}
}

// Cancel aborts the request; the serving node stops generating.
func (is *InferStream) Cancel() { _ = is.s.Reset() }

// Close ends a finished stream.
func (is *InferStream) Close() { _ = is.s.Close() }

// ---------- manifests and weights ----------

func (h *Host) handleManifest(s network.Stream) {
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	var req pb.ManifestRequest
	if err := readMsg(newReader(s), &req, smallMsg); err != nil || !manifest.ValidID(req.ModelId) {
		_ = s.Reset()
		return
	}
	if !h.inGroup(req.GroupId, s.Conn().RemotePeer()) {
		_ = writeMsg(s, &pb.ManifestResponse{Error: pb.ErrorCode_NOT_MEMBER})
		return
	}
	_ = writeMsg(s, h.svc.Manifest(req.GroupId, req.ModelId))
}

// FetchManifest gets a manifest from a peer and verifies that it hashes to id.
func (h *Host) FetchManifest(ctx context.Context, groupID string, p peer.ID, id manifest.ID) (*manifest.Manifest, []byte, []*pb.Signature, error) {
	// A manifest is small, so it may travel through a relay. Weights may not.
	s, err := h.open(ctx, p, "manifest")
	if err != nil {
		return nil, nil, nil, err
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	if err := writeMsg(s, &pb.ManifestRequest{ModelId: string(id), GroupId: groupID}); err != nil {
		return nil, nil, nil, err
	}
	var resp pb.ManifestResponse
	if err := readChecked(newReader(s), &resp, manifest.MaxManifestBytes+smallMsg, counted(&resp, manifestSigEntries)); err != nil {
		return nil, nil, nil, err
	}
	if resp.Error != pb.ErrorCode_ERROR_UNSPECIFIED {
		return nil, nil, nil, fmt.Errorf("peer answered %s", resp.Error)
	}
	m, err := manifest.DecodeExpect(resp.Manifest, id)
	if err != nil {
		return nil, nil, nil, err
	}
	return m, resp.Manifest, resp.Signatures, nil
}

func (h *Host) handleWeights(s network.Stream) {
	defer s.Close()
	if isCircuit(s.Conn()) && !h.opts.AllowRelayWeights {
		// This node's user chose not to send weights through a relay,
		// where the relay's operator pays for the bandwidth.
		_ = writeMsg(s, &pb.WeightsResponse{Error: pb.ErrorCode_BAD_REQUEST})
		return
	}
	remote := s.Conn().RemotePeer()
	r := newReader(s)
	// One stream serves many piece requests, one after another.
	for {
		_ = s.SetReadDeadline(time.Now().Add(idleWait))
		var req pb.WeightsRequest
		if err := readMsg(r, &req, smallMsg); err != nil {
			return
		}
		if !manifest.ValidID(req.ModelId) {
			_ = s.Reset()
			return
		}
		_ = s.SetWriteDeadline(time.Now().Add(h.up.deadline()))
		// Checked for every piece: a download stops as soon as the peer
		// is no longer in the group it asks in.
		if !h.inGroup(req.GroupId, s.Conn().RemotePeer()) {
			_ = writeMsg(s, &pb.WeightsResponse{Error: pb.ErrorCode_NOT_MEMBER})
			return
		}
		switch w := req.What.(type) {
		case *pb.WeightsRequest_PieceTable:
			t, code := h.svc.PieceTable(req.GroupId, req.ModelId, int(req.FileIndex))
			if err := writeMsg(s, &pb.WeightsResponse{Error: code, PieceTable: t}); err != nil {
				return
			}
		case *pb.WeightsRequest_Have:
			bm, complete, code := h.svc.Have(req.GroupId, req.ModelId, int(req.FileIndex))
			if err := writeMsg(s, &pb.WeightsResponse{Error: code, Complete: complete, Have: bm}); err != nil {
				return
			}
		case *pb.WeightsRequest_Piece:
			// A piece is sent only while an upload slot is free. A member
			// who finds none is told so and asks again later; that keeps
			// a node with a wanted model from being overrun.
			// Which pieces this node holds goes out with every answer:
			// a downloader that has to ask for it, asks every holder
			// every few seconds (docs/RESEARCH.md, section 1).
			resp := &pb.WeightsResponse{}
			// What is asked for must exist, before a slot is taken and
			// before anything is read: a piece of this file, and an
			// offset inside it.
			pieceLen, code := h.svc.PieceLen(req.GroupId, req.ModelId, int(req.FileIndex), int(w.Piece))
			if code == pb.ErrorCode_ERROR_UNSPECIFIED && uint64(req.Offset) >= uint64(pieceLen) {
				code = pb.ErrorCode_BAD_REQUEST
			}
			if code != pb.ErrorCode_ERROR_UNSPECIFIED {
				resp.Error = code
				if err := writeMsg(s, resp); err != nil {
					return
				}
				continue
			}
			if bm, complete, code := h.svc.Have(req.GroupId, req.ModelId, int(req.FileIndex)); code == pb.ErrorCode_ERROR_UNSPECIFIED && len(bm) <= smallMsg/2 {
				resp.Have, resp.Complete = bm, complete
			}
			relayed := isCircuit(s.Conn())
			if wait, ok := h.up.take(remote, relayed); !ok {
				resp.Error, resp.RetryMs = pb.ErrorCode_BUSY, uint32(wait.Milliseconds())
				if err := writeMsg(s, resp); err != nil {
					return
				}
				continue
			}
			began := time.Now()
			// From here another member that finds no slot may take this
			// one, if this member takes the piece too slowly (uploads.slowest).
			up := h.up.begin(remote, relayed, func() { _ = s.Reset() })
			// With an offset: the rest of a piece, for a downloader that
			// holds its start. Only that part is read.
			data, code := h.svc.Piece(req.GroupId, req.ModelId, int(req.FileIndex), int(w.Piece), int(req.Offset))
			if req.Offset > 0 && code == pb.ErrorCode_ERROR_UNSPECIFIED {
				h.resumed.Add(1)
			}
			resp.Error, resp.PieceLen = code, uint32(len(data))
			// From here the time to write moves with what is written
			// (uploads.write): a member that does not read loses its
			// slot after one such wait, not after the time for a piece.
			_ = s.SetWriteDeadline(time.Now().Add(h.up.chunkWait()))
			err := writeMsg(s, resp)
			if err == nil {
				var sent int
				sent, err = h.up.send(up, s, data)
				if sent > 0 && h.opts.OnPieceSent != nil {
					h.opts.OnPieceSent(req.GroupId, sent)
				}
			}
			// Written or not, the stream does not keep the bytes (an
			// io.Writer must not): their memory serves the next piece.
			weights.PutPiece(data)
			// A member that took nothing for the time of a chunk, or that
			// keeps ending its uploads unfinished, waits before its next
			// slot, like one whose slot was taken.
			h.up.end(up, time.Since(began), err == nil && len(data) > 0, err)
			if err != nil {
				return
			}
		default:
			_ = s.Reset()
			return
		}
	}
}

// PiecesResumed is how many times this node sent the rest of a piece to a
// member that held its start.
func (h *Host) PiecesResumed() int64 { return h.resumed.Load() }

// Source returns a weights.Source backed by one peer.
func (h *Host) Source(groupID string, p peer.ID) *PeerSource {
	return &PeerSource{h: h, p: p, group: groupID}
}

// PeerSource downloads pieces from one peer over a single reused stream.
type PeerSource struct {
	h     *Host
	p     peer.ID
	group string // the group the download is made in
	s     network.Stream
	r     *bufio.Reader

	// What the peer last said it holds, per file. It comes with every
	// piece and with BUSY. Asked for on its own, an answer that did not
	// change is believed for a growing time (haveWait), so that a member
	// that holds nothing new is not asked every few seconds.
	haveMu sync.Mutex
	have   map[int]*peerHave

	// part is the start of a piece whose connection broke (see Piece).
	part *pieceStart
}

// pieceStart is the first bytes of a piece that did not arrive whole.
type pieceStart struct {
	id          manifest.ID
	file, piece int
	buf         []byte // of the piece's full length
	got         int
}

// maxPieceStarts bounds the piece starts kept by all downloads of a node
// together: each holds the memory of a whole piece (4 MB), and a download
// in a large group meets many members.
const maxPieceStarts = 16

// keepStart keeps the start of a piece for the next request to this peer,
// or gives its memory back if too many are kept already.
func (ps *PeerSource) keepStart(p *pieceStart) {
	if p.got == 0 || ps.h.pieceStarts.Add(1) > maxPieceStarts {
		if p.got > 0 {
			ps.h.pieceStarts.Add(-1)
		}
		weights.PutPiece(p.buf)
		return
	}
	ps.part = p
}

// takeStart returns the kept start of this piece, if there is one. The
// start of any other piece is thrown away.
func (ps *PeerSource) takeStart(id manifest.ID, file, piece, wantLen int) *pieceStart {
	p := ps.part
	if p == nil {
		return nil
	}
	ps.part = nil
	ps.h.pieceStarts.Add(-1)
	if p.id != id || p.file != file || p.piece != piece || len(p.buf) != wantLen {
		weights.PutPiece(p.buf)
		return nil
	}
	return p
}

type peerHave struct {
	bm       []byte
	complete bool
	at       time.Time     // when it was heard
	wait     time.Duration // how long it is believed without asking
}

// haveWaitMax is the longest a peer's unchanged piece list is believed.
const haveWaitMax = 16 * time.Second

// noteHave records what the peer said it holds. asked: the peer was asked
// for exactly this, so an unchanged answer doubles the time until it is
// asked again.
func (ps *PeerSource) noteHave(file int, bm []byte, complete, asked bool) {
	ps.haveMu.Lock()
	defer ps.haveMu.Unlock()
	if ps.have == nil {
		ps.have = map[int]*peerHave{}
	}
	old := ps.have[file]
	ph := &peerHave{bm: bm, complete: complete, at: time.Now()}
	if old != nil && old.complete == complete && bytes.Equal(old.bm, bm) {
		ph.wait = old.wait
		if asked {
			ph.wait = min(max(2*old.wait, time.Second), haveWaitMax)
		}
	}
	ps.have[file] = ph
}

func (ps *PeerSource) Name() string { return ps.p.String() }

// Peer and Group say whom the pieces are asked from, and in which group.
func (ps *PeerSource) Peer() peer.ID { return ps.p }
func (ps *PeerSource) Group() string { return ps.group }

// Relayed reports whether pieces from this peer come through a relay.
func (ps *PeerSource) Relayed() bool { return ps.h.BehindRelay(ps.p) }

func (ps *PeerSource) open(ctx context.Context) error {
	relayed := ps.h.IsRelayed(ps.p)
	if ps.s != nil {
		// A direct connection that came up after the stream was opened
		// (hole punching takes a moment) takes the relay out of the path.
		if relayed || !isCircuit(ps.s.Conn()) {
			return nil
		}
		ps.drop()
	}
	if relayed && !ps.h.opts.AllowRelayWeights {
		return errors.New("peer is only reachable through a relay, and this node is set not to move weights through relays (weights.allow_relay_fetch)")
	}
	// Opening a stream may have to connect first, and after a relay cut
	// the connection that comes back is a relayed one again. Without the
	// permission below libp2p would wait, for as long as ctx lasts, for a
	// direct connection that may never come. It still takes a direct
	// connection when there is one.
	ctx, cancel := context.WithTimeout(ctx, requestWait)
	defer cancel()
	if ps.h.opts.AllowRelayWeights {
		ctx = network.WithAllowLimitedConn(ctx, "weights")
	}
	// In a large group the member may be one this node is not connected to.
	if err := ps.h.Reach(ctx, ps.p); err != nil {
		return err
	}
	if !ps.h.opts.AllowRelayWeights && ps.h.IsRelayed(ps.p) {
		return errors.New("peer is only reachable through a relay, and this node is set not to move weights through relays (weights.allow_relay_fetch)")
	}
	s, err := ps.h.H.NewStream(ctx, ps.p, ps.h.pid("weights"))
	if err != nil {
		return err
	}
	ps.s, ps.r = s, newReader(s)
	return nil
}

func (ps *PeerSource) drop() {
	if ps.s != nil {
		_ = ps.s.Reset()
		ps.s, ps.r = nil, nil
	}
}

// Close releases the stream.
func (ps *PeerSource) Close() {
	if ps.part != nil {
		ps.h.pieceStarts.Add(-1)
		weights.PutPiece(ps.part.buf)
		ps.part = nil
	}
	if ps.s != nil {
		_ = ps.s.Close()
		ps.s = nil
	}
}

func (ps *PeerSource) ask(ctx context.Context, req *pb.WeightsRequest, max int) (*pb.WeightsResponse, error) {
	if err := ps.open(ctx); err != nil {
		return nil, err
	}
	_ = ps.s.SetDeadline(time.Now().Add(2 * time.Minute))
	req.GroupId = ps.group
	if err := writeMsg(ps.s, req); err != nil {
		ps.drop()
		return nil, err
	}
	var resp pb.WeightsResponse
	if err := readMsg(ps.r, &resp, max); err != nil {
		ps.drop()
		return nil, err
	}
	if resp.Error == pb.ErrorCode_BUSY {
		if len(resp.Have) > 0 || resp.Complete {
			ps.noteHave(int(req.FileIndex), resp.Have, resp.Complete, false)
		}
		return nil, &weights.Busy{After: time.Duration(resp.RetryMs) * time.Millisecond}
	}
	if resp.Error != pb.ErrorCode_ERROR_UNSPECIFIED {
		return nil, fmt.Errorf("peer answered %s", resp.Error)
	}
	return &resp, nil
}

// Have asks which pieces the peer holds. The answer is a claim: a piece
// the peer says it has and then does not send only costs a request.
func (ps *PeerSource) Have(ctx context.Context, id manifest.ID, file int) ([]byte, bool, error) {
	ps.haveMu.Lock()
	if ph := ps.have[file]; ph != nil && time.Since(ph.at) < ph.wait {
		bm, complete := append([]byte(nil), ph.bm...), ph.complete
		ps.haveMu.Unlock()
		return bm, complete, nil
	}
	ps.haveMu.Unlock()
	resp, err := ps.ask(ctx, &pb.WeightsRequest{ModelId: string(id), FileIndex: uint32(file),
		What: &pb.WeightsRequest_Have{Have: true}}, manifest.MaxPieceTable/256+smallMsg)
	if err != nil {
		return nil, false, err
	}
	ps.noteHave(file, resp.Have, resp.Complete, true)
	return resp.Have, resp.Complete, nil
}

func (ps *PeerSource) PieceTable(ctx context.Context, id manifest.ID, file int) ([]byte, error) {
	resp, err := ps.ask(ctx, &pb.WeightsRequest{ModelId: string(id), FileIndex: uint32(file),
		What: &pb.WeightsRequest_PieceTable{PieceTable: true}}, manifest.MaxPieceTable+smallMsg)
	if err != nil {
		return nil, err
	}
	return resp.PieceTable, nil
}

// Piece asks the peer for one piece. If the connection breaks while the
// piece arrives, what arrived is kept, and the next request for the same
// piece asks this peer for the rest only (WeightsRequest.offset). Before,
// a broken connection cost the whole piece, up to 4 MB: in a simulation
// whose connections kept breaking the nodes sent 35.8 GB to deliver 12 GB
// (docs/PERF-REVIEW.md, section 10). All of a piece still comes from one
// peer, so a piece that does not match its hash is that peer's.
func (ps *PeerSource) Piece(ctx context.Context, id manifest.ID, file, piece, wantLen int) ([]byte, error) {
	// Never allocate what the peer says; allocate what the manifest says.
	if wantLen <= 0 || wantLen > manifest.PieceSize {
		return nil, errors.New("piece of an impossible length")
	}
	st := ps.takeStart(id, file, piece, wantLen)
	if st == nil {
		st = &pieceStart{id: id, file: file, piece: piece}
	}
	resp, err := ps.ask(ctx, &pb.WeightsRequest{ModelId: string(id), FileIndex: uint32(file),
		What: &pb.WeightsRequest_Piece{Piece: uint32(piece)}, Offset: uint32(st.got)}, smallMsg)
	if err != nil {
		if st.buf != nil {
			ps.keepStart(st)
		}
		return nil, err
	}
	if len(resp.Have) > 0 || resp.Complete {
		ps.noteHave(file, resp.Have, resp.Complete, false)
	}
	switch {
	case int(resp.PieceLen) == wantLen:
		st.got = 0 // the whole piece: the peer does not send parts
	case st.got > 0 && int(resp.PieceLen) == wantLen-st.got:
	default:
		ps.drop()
		weights.PutPiece(st.buf)
		return nil, errors.New("peer sent a piece of the wrong length")
	}
	// The sender may be slow on purpose (its user capped the upload
	// speed), so the deadline moves on with every part that arrives; a
	// peer that sends nothing for a minute is given up.
	// Reused memory, not cleared: it is returned only when the peer's
	// bytes filled all of it, and they are hashed before they are used.
	if st.buf == nil {
		st.buf = weights.PieceBuf(wantLen)
	}
	for st.got < wantLen {
		_ = ps.s.SetReadDeadline(time.Now().Add(time.Minute))
		n, err := io.ReadFull(ps.r, st.buf[st.got:min(st.got+256<<10, wantLen)])
		st.got += n
		if err != nil {
			ps.drop()
			ps.keepStart(st)
			return nil, err
		}
	}
	return st.buf, nil
}

// uploads bounds how fast and to how many members at once this node sends
// pieces.
type uploads struct {
	mu      sync.Mutex
	slots   int
	used    int
	relayed int // of used: pieces going out through a relay
	perPeer map[peer.ID]int
	// refused is when each member was last told BUSY, and took is how long
	// sending one piece takes (a moving average): from both, a member that
	// is told BUSY is told how long to wait.
	refused map[peer.ID]time.Time
	took    time.Duration
	rate    int64     // bytes per second, 0 = no cap
	next    time.Time // when the next chunk may go out
	// active are the pieces going out now, and slow the members whose
	// upload was cut because they took it too slowly or not at all: such
	// a member waits before it gets a slot again.
	active map[*upload]struct{}
	slow   map[peer.ID]slowMember
}

// upload is one piece going out to one member.
type upload struct {
	p       peer.ID
	relayed bool
	began   time.Time
	cut     func() // ends the stream
	// since and carried: when the member's first upload began of those
	// that ended unfinished just before this one, and how many chunks they
	// wrote. An upload after none such has since == began.
	since   time.Time
	carried int
	// done is when each of the last chunks was written, n how many were.
	done [slowChunks]time.Time
	n    int
	// taken: the slot was given to another member; it is not given back
	// a second time.
	taken bool
	// size is how many bytes were read from the disk for this upload.
	size int
}

type slowMember struct {
	until time.Time // no slot before
	n     int       // how often in a row
	// The member's uploads that ended unfinished: when the last one ended,
	// when the first of them began, how many chunks they wrote together.
	last    time.Time
	since   time.Time
	carried int
	// Over the member's unfinished uploads that followed each other
	// within slowCarry, and the uploads between them: how many were
	// unfinished, the bytes read from the disk for the member, and the
	// bytes it took (whole chunks).
	unfin      int
	read, took int64
}

// A piece is read from the disk whole before its first byte goes out, so a
// member that takes a little of each piece and ends the stream makes this
// node read far more than it sends: 4 MiB for three chunks is 20 times.
// From its wasteAfter-th unfinished upload in a row on (each within
// slowCarry of the one before), a member waits when it took less than one
// part in wasteShare of what was read for it since the first of them, the
// uploads it took whole included. So nobody makes this node read more than
// wasteShare times what they take, after the first 3 pieces.
//
// A line or a relay that breaks uploads stays clear of it: a piece that
// breaks is continued from the byte it reached, so what was read and not
// taken is at most one piece for each break, and what is read for the
// rest is taken. A relay that cuts after 9 MB (as in
// TestModelFilesGoThroughARelayThatCutsConnections): 12 MB read for
// every 9 MB taken, 75 %. Every piece broken in its middle: 67 %. It
// would take a relay that cuts every connection after less than about
// 500 kB to come under 25 %; the default is 1 GB.
const (
	wasteAfter = 3
	wasteShare = 4
)

// A member that takes a piece slowly keeps its slot while nobody else needs
// it. When a member finds no free slot, the slot of the slowest upload is
// taken for it, if that upload is at least slowWindow old and fewer than
// slowChunks chunks of it were written in the last slowWindow: less than
// 640 kB in 15 s, 43 kB/s. Chunks are counted when they are written whole
// and a stream takes data in steps, so an upload is safe from this at about
// 55 kB/s; below it, it may lose its slot, but only while every slot is in
// use and another member waits. The member whose slot was taken continues
// the piece from the byte it reached (WeightsRequest.offset), after a wait.
//
// Before (finding R2-FILES-2), four members with two streams each that read
// 20 kB/s kept all 8 slots for as long as they liked: 64 kB in 15 s was
// enough to keep a slot.
const (
	slowWindow = 15 * time.Second
	slowChunks = 10
	// slowWaitMin is how long a member waits after its upload was cut the
	// first time; the wait doubles with every further cut up to
	// slowWaitMax, and starts again at slowWaitMin when the member was not
	// cut for slowForget.
	slowWaitMin = 5 * time.Second
	slowWaitMax = time.Minute
	slowForget  = 10 * time.Minute
	// A member cannot get a new slowWindow by ending its upload and asking
	// again: for slowCarry after an upload of a member ended unfinished
	// (whoever ended it), its next upload counts as begun when that one
	// began, and what matters is what all of them took since then, on
	// average. Such an upload has slowStreamGrace of its own, so that
	// every try brings some bytes. And the second upload of a member that
	// ends unfinished within slowCarry makes the member wait, as a cut
	// does, if the member took its uploads since the first of them more
	// slowly than an upload must be taken to keep its slot (belowFloor).
	// One broken connection costs nothing; breaking again and again costs
	// nothing either while the bytes are taken fast: who ended a stream
	// cannot be told (the member, its line, or a relay that cuts every
	// connection after so many megabytes), and a member that takes the
	// data fast holds no slot longer than a download does. Until
	// 2026-12-29 every second unfinished upload in a minute made the
	// member wait 5 s, doubling to 60 s: a download through a relay that
	// cut the connection twice in a minute was told to wait for it
	// (measured in TestModelFilesGoThroughARelayThatCutsConnections).
	slowCarry       = time.Minute
	slowStreamGrace = 2 * time.Second
)

// slowSlotRate is what each upload slot should get of a speed cap, in
// bytes per second: four chunks in slowWindow, 17,476. A node whose cap
// is lower than that for each of its slots uses fewer slots (cappedSlots),
// so that a quarter of what one upload gets when every slot is in use is
// one chunk in slowWindow or more.
const slowSlotRate = 4 * uploadChunk / int64(slowWindow/time.Second)

// cappedMinSlots: a speed cap never leaves a node fewer slots than this
// (or than it is set to use). With three, and two for one member at most
// (perMember), two members are always sent pieces at the same time,
// whatever the cap; with one, a member at an honest speed would have kept
// the node to itself for a whole model.
const cappedMinSlots = 3

// cappedSlots is how many upload slots a node with a speed cap uses: no
// more than the cap gives slowSlotRate each, but at least cappedMinSlots.
// With the default of 8 slots: 8 from 140 kB/s, 5 at 100, 3 at 64 kB/s
// and below. Before, such a node used all its slots and no upload on it
// was ever too slow to keep its slot (the limit left under finding S16).
func cappedSlots(slots int, rate int64) int {
	if rate <= 0 {
		return slots
	}
	return int(min(int64(slots), max(rate/slowSlotRate, cappedMinSlots)))
}

// perMember is how many pieces one member can be sent at the same time:
// uploadsPerPeer, and never every slot of a node that has more than one.
func (u *uploads) perMember() int {
	return min(uploadsPerPeer, max(u.slots-1, 1))
}

// slowNeed is how many chunks of an upload must have been written in the
// last slowTime for it to keep its slot when another member needs one. It
// is never 0. Under a speed cap this node itself sends slowly: only a
// quarter of what one upload gets when every slot is in use is asked for,
// so the cap never costs a member its slot.
func (u *uploads) slowNeed() int {
	if u.rate <= 0 {
		return slowChunks
	}
	share := u.rate * int64(slowWindow/time.Second) / (int64(u.slots) * uploadChunk * 4)
	return int(max(min(share, slowChunks), 1))
}

// slowTime is the time slowNeed is counted over: slowWindow, and longer on
// a node whose cap is below slowSlotRate for each slot it uses (below 52
// kB/s with three slots): there it is the time in which a quarter of what
// one upload gets is one chunk (39 s at 20 kB/s, 13 minutes at 1 kB/s).
func (u *uploads) slowTime() time.Duration {
	if u.rate <= 0 {
		return slowWindow
	}
	return max(slowWindow, time.Duration(4*int64(u.slots)*uploadChunk*int64(time.Second)/u.rate))
}

// slowest returns the upload whose slot may be taken for another member,
// or nil. Called with u.mu held.
func (u *uploads) slowest(relayedOnly bool, now time.Time) *upload {
	need, window := u.slowNeed(), u.slowTime()
	var worst *upload
	var worstAt time.Time
	for up := range u.active {
		if relayedOnly && !up.relayed || now.Sub(up.since) < window || now.Sub(up.began) < slowStreamGrace {
			continue
		}
		slow, at := u.tooSlow(up, now, need, window)
		if !slow {
			continue
		}
		if worst == nil || at.Before(worstAt) {
			worst, worstAt = up, at
		}
	}
	return worst
}

// tooSlow says whether an upload is taken more slowly than `need` chunks
// in `window`, and when the chunk was written that is `need` chunks back
// (the zero time if it is not known). An upload that is a window old
// itself is judged by its own last chunks. A younger one that follows
// unfinished uploads of the member is judged over all of them since the
// first, on average; what it carries of them is bounded (unfinished), so
// that uploads taken fast and broken do not pay for a slow one for longer
// than about a window. Called with u.mu held.
func (u *uploads) tooSlow(up *upload, now time.Time, need int, window time.Duration) (slow bool, at time.Time) {
	if up.since.Equal(up.began) || now.Sub(up.began) >= window {
		if up.n >= need {
			at = up.done[(up.n-need)%slowChunks]
		}
		return now.Sub(at) >= window, at
	}
	return int64(up.carried+up.n)*int64(window) < int64(need)*int64(now.Sub(up.since)), at
}

// belowFloor is tooSlow for an upload that has ended, whatever its age: an
// upload that ended in its first window with no unfinished one before it
// is measured from its start. Called with u.mu held.
func (u *uploads) belowFloor(up *upload, now time.Time) bool {
	need, window := u.slowNeed(), u.slowTime()
	if now.Sub(up.began) >= window {
		slow, _ := u.tooSlow(up, now, need, window)
		return slow
	}
	return int64(up.carried+up.n)*int64(window) < int64(need)*int64(now.Sub(up.since))
}

// unfinished notes that an upload of a member ended before the piece was
// sent, and says whether another one did within slowCarry before. Called
// with u.mu held.
func (u *uploads) unfinished(up *upload, now time.Time) (again bool) {
	u.slowRoom(now)
	s := u.slow[up.p]
	again = !s.last.IsZero() && now.Sub(s.last) < slowCarry
	if !again {
		s.unfin, s.read, s.took = 0, 0, 0
	}
	s.unfin++
	s.read += int64(up.size)
	s.took += min(int64(up.n)*uploadChunk, int64(up.size))
	// What the next upload carries: the chunks of the last window at the
	// speed they were taken on average, and no more than twice what a
	// window asks for. Without the bound, a member that took many uploads
	// fast and broke them had chunks enough to hold a slot for a long
	// time while taking next to nothing.
	need, window := u.slowNeed(), u.slowTime()
	since, carried := up.since, int64(up.carried+up.n)
	if spent := now.Sub(since); spent > window {
		carried = carried * int64(window) / int64(spent)
		since = now.Add(-window)
	}
	s.last, s.since, s.carried = now, since, int(min(carried, int64(2*need)))
	u.slow[up.p] = s
	return again
}

// slowRoom keeps the table of members bounded. Called with u.mu held.
func (u *uploads) slowRoom(now time.Time) {
	if len(u.slow) >= 2*group.MaxMembers { // members only; bounded all the same
		for q, s := range u.slow {
			if now.Sub(s.until) > slowForget && now.Sub(s.last) > slowCarry {
				delete(u.slow, q)
			}
		}
		if len(u.slow) >= 2*group.MaxMembers {
			clear(u.slow)
		}
	}
}

// rest makes a member wait before its next slot. Called with u.mu held.
func (u *uploads) rest(p peer.ID, now time.Time) {
	u.slowRoom(now)
	s := u.slow[p]
	if now.Sub(s.until) > slowForget {
		s.n = 0
	}
	s.until = now.Add(min(slowWaitMin<<min(s.n, 8), slowWaitMax))
	s.n++
	u.slow[p] = s
}

// begin notes an upload that got a slot (take). cut must end its stream.
func (u *uploads) begin(p peer.ID, relayed bool, cut func()) *upload {
	now := time.Now()
	up := &upload{p: p, relayed: relayed, began: now, since: now, cut: cut}
	u.mu.Lock()
	// What the member carries from its unfinished uploads. Chunks that
	// are more than the time since then asks for are a credit, and a
	// credit goes to one upload: with two at the same time, each used to
	// count all of it, and the two together could be taken half as fast
	// as one. Fewer chunks than that are slowness, and that stays with
	// the member for every upload within slowCarry, whatever went out
	// whole in between.
	if s := u.slow[p]; !s.last.IsZero() && now.Sub(s.last) < slowCarry && !s.since.IsZero() {
		up.since, up.carried = s.since, s.carried
		if int64(s.carried)*int64(u.slowTime()) >= int64(u.slowNeed())*int64(now.Sub(s.since)) {
			s.since, s.carried = time.Time{}, 0
			u.slow[p] = s
		}
	}
	u.active[up] = struct{}{}
	u.mu.Unlock()
	return up
}

// end gives the slot of an upload back, unless it was taken for another
// member already. err is what ended the writing, nil if the piece went out.
// The member waits before its next slot if it took nothing for the time of
// a chunk (a timeout), or if this is its second unfinished upload within
// slowCarry, whoever ended it, and it took them too slowly (belowFloor) or
// took too little of what was read for it (wasteAfter).
func (u *uploads) end(up *upload, took time.Duration, sent bool, err error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if up.taken {
		return
	}
	delete(u.active, up)
	if err != nil {
		now := time.Now()
		var timeout interface{ Timeout() bool }
		silent := errors.As(err, &timeout) && timeout.Timeout()
		slow := u.belowFloor(up, now)
		again := u.unfinished(up, now)
		s := u.slow[up.p]
		waste := s.unfin >= wasteAfter && s.took*wasteShare < s.read
		if again && (slow || waste) || silent {
			u.rest(up.p, now)
		}
	} else if s, ok := u.slow[up.p]; ok && s.unfin > 0 && time.Since(s.last) < slowCarry {
		s.read += int64(up.size)
		s.took += int64(up.size)
		u.slow[up.p] = s
	}
	u.free(up.p, up.relayed, took, sent)
}

// deadline is how long sending one piece may take: two minutes, and
// longer where the speed cap itself makes a piece slower than that.
func (u *uploads) deadline() time.Duration {
	d := 2 * time.Minute
	if u.rate > 0 {
		d += time.Duration(int64(u.slots) * manifest.PieceSize * int64(time.Second) / u.rate)
	}
	return d
}

// uploadChunk is how much of a piece is written at a time, and
// uploadChunkWait how long writing it may take when no speed cap is set.
// The slowest member that is still served takes 64 kB in 15 s, 4.4 kB/s;
// before, a whole piece had two minutes, 35 kB/s on average. A member
// that takes nothing gives its slot back after 15 s (finding S16). That is
// while no other member waits for a slot; when one does, see slowWindow.
const (
	uploadChunk     = 64 << 10
	uploadChunkWait = 15 * time.Second
)

// chunkWait is how long one write of uploadChunk bytes may take. Under a
// speed cap a member is sent no more than the cap however fast its line
// is, and its line may be as slow as the cap: twice the time a chunk
// takes at the cap is added, so the cap itself never cuts a member off.
func (u *uploads) chunkWait() time.Duration {
	d := uploadChunkWait
	if u.rate > 0 {
		d += time.Duration(2 * uploadChunk * int64(time.Second) / u.rate)
	}
	return d
}

// uploadsPerPeer is how many pieces one member can be sent at the same
// time, on a node with three slots or more (perMember).
const uploadsPerPeer = 2

func newUploads(slots, kbps int) *uploads {
	if slots <= 0 {
		slots = 8
	}
	slots = cappedSlots(slots, int64(kbps)*1000)
	return &uploads{slots: slots, perPeer: map[peer.ID]int{}, refused: map[peer.ID]time.Time{}, rate: int64(kbps) * 1000,
		active: map[*upload]struct{}{}, slow: map[peer.ID]slowMember{}}
}

// relaySlots is how many of the upload slots may send through a relay at
// the same time: a quarter, at least one. A piece through a relay is slow
// and costs the relay's operator bandwidth; while 999 simulated nodes
// copied one model, such uploads held every slot of the few nodes that had
// data (docs/PERF-REVIEW.md, 2026-12-27).
func (u *uploads) relaySlots() int { return max(u.slots/4, 1) }

// How long a member that was told BUSY counts as waiting, and the bounds
// of the wait it is told.
const (
	busyMemory  = 10 * time.Second
	busyWaitMin = 500 * time.Millisecond
	busyWaitMax = 10 * time.Second
)

// take takes an upload slot for a member. Without one, it returns how long
// the member should wait before it asks again: about the time until the
// members that wait have been served once.
func (u *uploads) take(p peer.ID, relayed bool) (wait time.Duration, ok bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	now := time.Now()
	// A member whose upload was cut for being slow or silent waits.
	if s, ok := u.slow[p]; ok && now.Before(s.until) {
		return min(max(s.until.Sub(now), busyWaitMin), busyWaitMax), false
	}
	// Through a relay one member gets one piece at a time: with two, one
	// member could hold every slot there is for relayed uploads.
	own := u.perPeer[p] >= u.perMember() || relayed && u.perPeer[p] >= 1
	if relayFull := relayed && u.relayed >= u.relaySlots(); !own && (relayFull || u.used >= u.slots) {
		// No slot is free: the slowest upload gives its slot, if it is
		// too slow to keep it (see slowWindow).
		if up := u.slowest(relayFull, now); up != nil {
			up.taken = true
			delete(u.active, up)
			u.free(up.p, up.relayed, 0, false)
			u.unfinished(up, now)
			u.rest(up.p, now)
			go up.cut()
		}
	}
	if u.used >= u.slots || own || relayed && u.relayed >= u.relaySlots() {
		if len(u.refused) >= 2*group.MaxMembers { // members only, so it stays small; bounded all the same
			clear(u.refused)
		}
		u.refused[p] = now
		waiting := 0
		for q, at := range u.refused {
			if now.Sub(at) > busyMemory {
				delete(u.refused, q)
				continue
			}
			waiting++
		}
		took := u.took
		if took <= 0 {
			took = busyWaitMin
		}
		wait = took * time.Duration(waiting) / time.Duration(u.slots)
		return min(max(wait, busyWaitMin), busyWaitMax), false
	}
	u.used++
	u.perPeer[p]++
	if relayed {
		u.relayed++
	}
	delete(u.refused, p)
	return 0, true
}

func (u *uploads) release(p peer.ID, relayed bool, took time.Duration, sent bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.free(p, relayed, took, sent)
}

// free is release with u.mu held.
func (u *uploads) free(p peer.ID, relayed bool, took time.Duration, sent bool) {
	u.used--
	if relayed {
		u.relayed--
	}
	if u.perPeer[p]--; u.perPeer[p] <= 0 {
		delete(u.perPeer, p)
	}
	if sent {
		if u.took == 0 {
			u.took = took
		} else {
			u.took += (took - u.took) / 8
		}
	}
}

// write sends data, in chunks spaced out so that all uploads together stay
// under the speed cap. Each chunk gets its own time to be written, counted
// from when it may go out; the wait for the speed cap is not part of it.
func (u *uploads) write(w io.Writer, data []byte) (sent int, err error) {
	return u.send(nil, w, data)
}

// send is write for an upload that holds a slot: it notes when each chunk
// was written, and stops when the slot was taken for another member.
func (u *uploads) send(up *upload, w io.Writer, data []byte) (sent int, err error) {
	dl, _ := w.(interface{ SetWriteDeadline(time.Time) error })
	if up != nil {
		u.mu.Lock()
		up.size = len(data)
		u.mu.Unlock()
	}
	for len(data) > 0 {
		n := min(len(data), uploadChunk)
		if up != nil && sent > 0 {
			u.mu.Lock()
			up.done[up.n%slowChunks] = time.Now()
			up.n++
			taken := up.taken
			u.mu.Unlock()
			if taken {
				return sent, errors.New("the upload slot was given to another member")
			}
		}
		if u.rate > 0 {
			u.mu.Lock()
			now := time.Now()
			if u.next.Before(now) {
				u.next = now
			}
			wait := u.next.Sub(now)
			u.next = u.next.Add(time.Duration(int64(n) * int64(time.Second) / u.rate))
			u.mu.Unlock()
			time.Sleep(wait)
		}
		if dl != nil {
			_ = dl.SetWriteDeadline(time.Now().Add(u.chunkWait()))
		}
		k, err := w.Write(data[:n])
		sent += k
		if err != nil {
			return sent, err
		}
		data = data[n:]
	}
	return sent, nil
}
