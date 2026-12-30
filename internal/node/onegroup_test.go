package node

import (
	"context"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// The tests written before a node could be in several groups use one group
// that shares every model, which is what a node did then. The methods here
// give testNode that older, group-less interface, so those tests still say
// what they said and now also prove that a node with one group behaves as
// before. Tests about several groups call the Node methods directly
// (n.Node.GroupCreate and so on).

func (t *testNode) GroupCreate(name string) error {
	_, err := t.Node.GroupCreate(name, true)
	return err
}

func (t *testNode) GroupInvite(ttl time.Duration, uses int) (string, string, error) {
	return t.Node.GroupInvite("", ttl, uses)
}

func (t *testNode) GroupJoin(ctx context.Context, token string) error {
	_, err := t.Node.GroupJoin(ctx, token, true)
	return err
}

func (t *testNode) GroupRemove(peerID string) error        { return t.Node.GroupRemove("", peerID) }
func (t *testNode) GroupRelayAdd(addrs []string) error     { return t.Node.GroupRelayAdd("", addrs) }
func (t *testNode) GroupRelayRemove(which string) error    { return t.Node.GroupRelayRemove("", which) }
func (t *testNode) MarkNotesRead(with string) error        { return t.Node.MarkNotesRead("", with) }
func (t *testNode) DeleteNotes(with string) error          { return t.Node.DeleteNotes("", with) }
func (t *testNode) NotesOverview() (*NotesOverview, error) { return t.Node.NotesOverview("") }
func (t *testNode) groupID() string                        { return t.Groups.First().ID() }
func (t *testNode) noteScope() noteScope                   { return t.Node.noteScope(t.groupID()) }

func (t *testNode) SendNote(to, text string) (*NoteView, error) {
	return t.Node.SendNote("", to, text)
}

func (t *testNode) NoteThread(with string, beforeMs int64, limit int) ([]NoteView, error) {
	return t.Node.NoteThread("", with, beforeMs, limit)
}

func (t *testNode) Pull(ctx context.Context, name string, report func(PullProgress)) error {
	return t.Node.Pull(ctx, name, "", report)
}

// oneGroup is the node's only group, as the older tests see it.
type oneGroup struct{ n *testNode }

func (g oneGroup) Exists() bool                 { return g.n.Groups.Len() > 0 }
func (g oneGroup) IsMember(p peer.ID) bool      { return g.n.Groups.First().IsMember(p) }
func (g oneGroup) Signed() *pb.SignedRoster     { return g.n.Groups.First().Signed() }
func (g oneGroup) Roster() *pb.Roster           { return g.n.Groups.First().Roster() }
func (g oneGroup) Relays() []string             { return g.n.Groups.First().Relays() }
func (g oneGroup) RevokeInvite(id string) error { return g.n.Groups.First().RevokeInvite(id) }
func (g oneGroup) Leave() error                 { return g.n.Node.GroupLeave("", false) }

func (g oneGroup) MemberListForRelays() *pb.SignedMemberList {
	return g.n.Groups.First().MemberListForRelays()
}

func (g oneGroup) Apply(sr *pb.SignedRoster, expect string) (group.ApplyResult, error) {
	return g.n.Groups.Apply(sr, expect)
}
