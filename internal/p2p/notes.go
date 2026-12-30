package p2p

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Limits for the messages members write to each other. They are small, so
// they may travel through a relay; the relay sees their size, not their text.
const (
	MaxNoteBytes    = 4 << 10 // one signed note on the wire, at most
	MaxNotesPerPush = 64
	MaxNoteHaves    = 60000 // IDs in one sync request
	NoteIDLen       = 16
	notePushMsg     = MaxNotesPerPush*(MaxNoteBytes+64) + MaxNoteOffers*(NoteIDLen+2) + 4096
	noteSyncReqMsg  = MaxNoteHaves*(NoteIDLen+2) + 1024
	NoteSyncBytes   = 512 << 10 // notes in one sync answer, at most
	noteSyncRespMsg = NoteSyncBytes + MaxNoteBytes + 64<<10
	// ADR 0009.
	MaxNoteOffers  = 1024 // IDs offered in one push, all groups together
	MaxNoteWants   = 256  // notes asked for by ID in one request
	MaxNoteBuckets = 1024 // buckets of a summary
	NotePrintLen   = 12   // bytes of a summary per bucket
	NoteSaltLen    = 16
)

// How many entries of repeated fields a message about notes may hold: the
// sum of what the checks after decoding allow (validNotes, validOffers),
// so that a message they would accept is never refused. The
// bytes are counted against it before the message is decoded (counted).
// A sync request has a check of its own, checkNoteSync.
const (
	notePushEntries     = MaxNotesPerPush + group.MaxGroups + MaxNoteOffers // notes, offers, offered IDs
	noteAckEntries      = MaxNotesPerPush                                   // IDs held, one for each note sent at most
	noteSyncRespEntries = NoteSyncBytes / 64                                // notes, as in validNotes below
)

// checkNoteSync is the check of a sync request before it is decoded: the
// IDs held and the IDs wanted are counted, each list against its own
// limit, and every ID has its length. 60,000 empty IDs are 120 kB on the
// wire and 8 MB once decoded (measured); 60,000 IDs of 16 bytes are the
// whole message. validSync says the same once more after decoding.
func checkNoteSync(raw []byte) error {
	have, want := 0, 0
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return errors.New("bad field tag")
		}
		m := protowire.ConsumeFieldValue(num, typ, raw[n:])
		if m < 0 {
			return errors.New("bad field value")
		}
		if typ == protowire.BytesType && (num == noteSyncHaveField || num == noteSyncWantField) {
			if id, _ := protowire.ConsumeBytes(raw[n:]); len(id) != NoteIDLen {
				return errors.New("an ID of the wrong length")
			}
			if num == noteSyncHaveField {
				have++
			} else {
				want++
			}
			if have > MaxNoteHaves || want > MaxNoteWants {
				return errors.New("too many IDs")
			}
		}
		raw = raw[n+m:]
	}
	return nil
}

// Field numbers of NoteSyncRequest in internal/proto/piedpeer.proto.
const (
	noteSyncHaveField = 1
	noteSyncWantField = 8
)

// ErrRateLimited means the member asked us to come back a little later.
var ErrRateLimited = errors.New("peer answered RATE_LIMITED")

func noteErr(code pb.ErrorCode) error {
	if code == pb.ErrorCode_RATE_LIMITED {
		return ErrRateLimited
	}
	return fmt.Errorf("peer answered %s", code)
}

func validNotes(notes []*pb.SignedNote, max int) bool {
	if len(notes) > max {
		return false
	}
	for _, sn := range notes {
		if sn == nil || len(sn.Note) == 0 || len(sn.Note)+len(sn.Signature) > MaxNoteBytes {
			return false
		}
	}
	return true
}

func (h *Host) handleNotePush(s network.Stream) {
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	var req pb.NotePush
	if err := readChecked(newReader(s), &req, notePushMsg, counted(&req, notePushEntries)); err != nil || !validNotes(req.Notes, MaxNotesPerPush) || !validOffers(req.Offers) {
		_ = s.Reset()
		return
	}
	var have [][]byte
	code := pb.ErrorCode_ERROR_UNSPECIFIED
	if len(req.Notes) > 0 {
		have, code = h.svc.Notes(s.Conn().RemotePeer(), req.Notes)
	}
	if len(req.Offers) > 0 && code == pb.ErrorCode_ERROR_UNSPECIFIED {
		h.svc.NotesOffered(s.Conn().RemotePeer(), req.Offers)
	}
	_ = writeMsg(s, &pb.NoteAck{Have: have, Error: code})
}

func validIDs(ids [][]byte) bool {
	for _, id := range ids {
		if len(id) != NoteIDLen {
			return false
		}
	}
	return true
}

// validOffers: at most MaxNoteOffers IDs, in at most as many groups as a
// node can be in.
func validOffers(offers []*pb.NoteOffer) bool {
	if len(offers) > group.MaxGroups {
		return false
	}
	total := 0
	for _, o := range offers {
		if o == nil || len(o.GroupId) > 128 || !validIDs(o.Ids) {
			return false
		}
		if total += len(o.Ids); total > MaxNoteOffers {
			return false
		}
	}
	return true
}

// validSync checks the sizes of a sync request's summary fields.
func validSync(req *pb.NoteSyncRequest) bool {
	if len(req.Have) > MaxNoteHaves || !validIDs(req.Have) || len(req.Want) > MaxNoteWants || !validIDs(req.Want) {
		return false
	}
	// A place in the room: a time and a note ID, or neither; only with
	// the list.
	if len(req.AfterId) == 0 {
		if req.AfterUnixMs != 0 {
			return false
		}
	} else if len(req.AfterId) != NoteIDLen || len(req.Want) > 0 || len(req.Prints) > 0 {
		return false
	}
	if len(req.Salt) == 0 && req.Buckets == 0 && len(req.Prints) == 0 && len(req.Differ) == 0 {
		return true
	}
	nb := int(req.Buckets)
	if len(req.Salt) != NoteSaltLen || nb < 1 || nb > MaxNoteBuckets || nb&(nb-1) != 0 {
		return false
	}
	switch {
	case len(req.Prints) > 0:
		return len(req.Prints) == nb*NotePrintLen && len(req.Differ) == 0 && len(req.Have) == 0
	default:
		return len(req.Differ) == (nb+7)/8
	}
}

// PushNotes sends notes to a member and returns the IDs it says it holds.
func (h *Host) PushNotes(ctx context.Context, p peer.ID, notes []*pb.SignedNote, offers ...*pb.NoteOffer) ([][]byte, error) {
	s, err := h.open(ctx, p, "notes")
	if err != nil {
		return nil, err
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	if err := writeMsg(s, &pb.NotePush{Notes: notes, Offers: offers}); err != nil {
		return nil, err
	}
	var ack pb.NoteAck
	if err := readChecked(newReader(s), &ack, MaxNotesPerPush*(NoteIDLen+2)+1024, counted(&ack, noteAckEntries)); err != nil {
		return nil, err
	}
	if ack.Error != pb.ErrorCode_ERROR_UNSPECIFIED {
		return nil, noteErr(ack.Error)
	}
	if len(ack.Have) > len(notes) {
		return nil, errors.New("peer acknowledged more notes than were sent")
	}
	return ack.Have, nil
}

func (h *Host) handleNoteSync(s network.Stream) {
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	var req pb.NoteSyncRequest
	if err := readChecked(newReader(s), &req, noteSyncReqMsg, checkNoteSync); err != nil || !validSync(&req) {
		_ = s.Reset()
		return
	}
	if !h.inGroup(req.GroupId, s.Conn().RemotePeer()) {
		_ = writeMsg(s, &pb.NoteSyncResponse{Error: pb.ErrorCode_NOT_MEMBER})
		return
	}
	if len(req.Salt) > 0 || len(req.Want) > 0 || len(req.AfterId) > 0 {
		_ = writeMsg(s, h.svc.NotesSync(s.Conn().RemotePeer(), &req))
		return
	}
	notes, more, code := h.svc.NotesMissing(req.GroupId, s.Conn().RemotePeer(), req.Have, req.SinceUnixMs)
	_ = writeMsg(s, &pb.NoteSyncResponse{Notes: notes, More: more, Error: code})
}

// SyncNotesWith sends one of the other forms of a room sync (ADR 0009)
// and returns the checked answer.
func (h *Host) SyncNotesWith(ctx context.Context, p peer.ID, req *pb.NoteSyncRequest) (*pb.NoteSyncResponse, error) {
	s, err := h.open(ctx, p, "notes-sync")
	if err != nil {
		return nil, err
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	if err := writeMsg(s, req); err != nil {
		return nil, err
	}
	var resp pb.NoteSyncResponse
	if err := readChecked(newReader(s), &resp, noteSyncRespMsg, counted(&resp, noteSyncRespEntries)); err != nil {
		return nil, err
	}
	if resp.Error != pb.ErrorCode_ERROR_UNSPECIFIED {
		return nil, noteErr(resp.Error)
	}
	if !validNotes(resp.Notes, NoteSyncBytes/64) || len(resp.Differ) > MaxNoteBuckets/8 {
		return nil, errors.New("peer sent a malformed answer")
	}
	return &resp, nil
}

// SyncNotes asks a member for notes of a group's room that we lack. have
// lists what we hold.
func (h *Host) SyncNotes(ctx context.Context, groupID string, p peer.ID, have [][]byte, sinceMs int64) ([]*pb.SignedNote, bool, error) {
	s, err := h.open(ctx, p, "notes-sync")
	if err != nil {
		return nil, false, err
	}
	defer s.Close()
	_ = s.SetDeadline(time.Now().Add(requestWait))
	if err := writeMsg(s, &pb.NoteSyncRequest{Have: have, SinceUnixMs: sinceMs, GroupId: groupID}); err != nil {
		return nil, false, err
	}
	var resp pb.NoteSyncResponse
	if err := readChecked(newReader(s), &resp, noteSyncRespMsg, counted(&resp, noteSyncRespEntries)); err != nil {
		return nil, false, err
	}
	if resp.Error != pb.ErrorCode_ERROR_UNSPECIFIED {
		return nil, false, noteErr(resp.Error)
	}
	if !validNotes(resp.Notes, NoteSyncBytes/64) {
		return nil, false, errors.New("peer sent a malformed answer")
	}
	return resp.Notes, resp.More, nil
}
