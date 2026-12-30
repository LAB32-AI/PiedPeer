package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/app"
	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/p2p"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// Tests for a node that is in several groups at once. They use the Node
// methods directly; see onegroup_test.go for why older tests do not.

// newGroup makes a group owned by n. With shareAll the group may use every
// model on n; otherwise nothing.
func newGroup(t *testing.T, n *testNode, name string, shareAll bool) *group.Group {
	t.Helper()
	g, err := n.Node.GroupCreate(name, shareAll)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// joinGroup makes member a member of owner's group g.
func joinGroup(t *testing.T, owner *testNode, g *group.Group, member *testNode, shareAll bool) {
	t.Helper()
	tok, _, err := owner.Node.GroupInvite(g.ID(), time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := member.Node.GroupJoin(ctxT(t), tok, shareAll); err != nil {
		t.Fatalf("join %s: %v", g.Name(), err)
	}
}

func chatIn(t *testing.T, n *testNode, groupRef, model string) (*RouteResult, string, error) {
	t.Helper()
	res, err := n.Route(ctxT(t), RouteRequest{Model: model, Group: groupRef, Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"x","max_tokens":3,"messages":[{"role":"user","content":"hi"}]}`)})
	if err != nil {
		return nil, "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return res, string(b), err
}

// inferCode sends one inference request straight to a peer, naming a group,
// and returns the error code of the first frame (0 if it is not an error).
func inferCode(t *testing.T, from *testNode, to peer.ID, groupID, modelID string) (pb.ErrorCode, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := from.Host.Infer(ctx, to, &pb.InferRequest{ModelId: modelID, Endpoint: pb.Endpoint_CHAT_COMPLETIONS,
		Body: []byte(`{"max_tokens":1,"messages":[]}`), GroupId: groupID})
	if err != nil {
		t.Fatalf("could not open the stream: %v", err)
	}
	defer st.Cancel()
	f, err := st.Recv()
	if err != nil {
		t.Fatalf("no answer: %v", err)
	}
	if e := f.GetError(); e != nil {
		return e.Code, e.Message
	}
	// Read the short answer to its end, so the request is over.
	for {
		if _, err := st.Recv(); err != nil {
			break
		}
	}
	return 0, ""
}

func routeCode(err error) string {
	var re *RouteError
	if errors.As(err, &re) {
		return re.Code
	}
	return ""
}

// One node owns two groups. Each group gets only what the owner shares
// with it, and a member of one cannot reach what the other is given.
func TestSharingIsChosenPerGroup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", false)
	work := newGroup(t, a, "work", false)
	joinGroup(t, a, family, b, false)
	joinGroup(t, a, work, c, false)
	if family.ID() == work.ID() || a.Groups.Len() != 2 {
		t.Fatal("alice should own two different groups")
	}

	// A new group gets nothing until the owner says so.
	for _, n := range []*testNode{b, c} {
		if _, _, err := chatIn(t, n, "", "tiny"); routeCode(err) != "model_not_found" {
			t.Fatalf("%s reached a model that was not shared: %v", n.Cfg.NodeName, err)
		}
	}
	// Shared with family for use, not for download.
	if err := a.SetGroupModel(family.ID(), "tiny", true, false); err != nil {
		t.Fatal(err)
	}
	res, out, err := chatIn(t, b, "", "tiny")
	if err != nil || !strings.Contains(out, "tok0") {
		t.Fatalf("bob cannot use the model shared with his group: %v", err)
	}
	if res.Group != family.ID() || res.GroupName != "family" || res.ServedBy != a.ID.ID.String() {
		t.Fatalf("answer says it came from group %q (%q), peer %q", res.Group, res.GroupName, res.ServedBy)
	}
	if err := b.Node.Pull(ctxT(t), "tiny", "", nil); err == nil {
		t.Fatal("bob downloaded a model that is shared for use only")
	}
	// Carol's group still has nothing: not by name, not by ModelID, not by
	// asking directly, and her capability answer does not list the model.
	if _, _, err := chatIn(t, c, "", "tiny"); routeCode(err) != "model_not_found" {
		t.Fatalf("carol reached a model shared with another group: %v", err)
	}
	if _, _, err := chatIn(t, c, "", id); err == nil {
		t.Fatal("carol reached the model by its ID")
	}
	caps, _, err := c.Host.QueryCaps(ctxT(t), work.ID(), a.ID.ID, false)
	if err != nil || len(caps.Models) != 0 {
		t.Fatalf("alice told carol about %d models: %v", len(caps.Models), err)
	}
	// The answer for "not shared with your group" is the answer for "not here".
	notShared, msg1 := inferCode(t, c, a.ID.ID, work.ID(), id)
	notHere, msg2 := inferCode(t, c, a.ID.ID, work.ID(), strings.Repeat("0", 64))
	if notShared != pb.ErrorCode_MODEL_NOT_SERVED || notHere != notShared || msg1 != msg2 {
		t.Fatalf("not shared: %s %q; not here: %s %q", notShared, msg1, notHere, msg2)
	}
	if _, _, _, err := c.Host.FetchManifest(ctxT(t), work.ID(), a.ID.ID, manifest.ID(id)); err == nil {
		t.Fatal("carol got the manifest of a model that is not shared with her group")
	}

	// Download for family; then use for work.
	if err := a.SetGroupModel(family.ID(), "tiny", true, true); err != nil {
		t.Fatal(err)
	}
	if err := b.Node.Pull(ctxT(t), "tiny", "", nil); err != nil {
		t.Fatalf("bob cannot download a model shared for download: %v", err)
	}
	if err := a.SetGroupSettings(work.ID(), GroupSettings{ShareAll: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := chatIn(t, c, "", "tiny"); err != nil {
		t.Fatalf("carol cannot use a model after her group was given everything: %v", err)
	}
	// Usage is kept per group.
	rows, _ := a.Store.UsageTotals()
	seen := map[string]string{}
	for _, u := range rows {
		seen[u.Group] = u.PeerID
	}
	if seen[family.ID()] != b.ID.ID.String() || seen[work.ID()] != c.ID.ID.String() || len(rows) != 2 {
		t.Fatalf("usage rows: %+v", rows)
	}
}

// A peer cannot make requests in a group it is not in, and cannot tell a
// group this node is not in from a group it is itself not in.
func TestRequestsAreCheckedAgainstTheGroupTheyName(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", true)
	work := newGroup(t, a, "work", true)
	joinGroup(t, a, family, b, true)
	joinGroup(t, a, work, c, true)
	unknown, err := group.NewID(c.ID.ID) // a well-formed ID of a group that does not exist
	if err != nil {
		t.Fatal(err)
	}
	var codes, msgs []string
	for _, g := range []string{family.ID(), unknown, ""} {
		code, msg := inferCode(t, c, a.ID.ID, g, id)
		codes, msgs = append(codes, code.String()), append(msgs, msg)
		if _, _, err := c.Host.QueryCaps(ctxT(t), g, a.ID.ID, false); err == nil {
			t.Fatalf("carol got capabilities for group %q", g)
		}
		if _, _, err := c.Host.SyncNotes(ctxT(t), g, a.ID.ID, nil, 0); err == nil {
			t.Fatalf("carol got an answer about the room of group %q", g)
		}
		if _, _, _, err := c.Host.FetchManifest(ctxT(t), g, a.ID.ID, manifest.ID(id)); err == nil {
			t.Fatalf("carol got a manifest in group %q", g)
		}
		src := c.Host.Source(g, a.ID.ID)
		if _, err := src.PieceTable(ctxT(t), manifest.ID(id), 0); err == nil {
			t.Fatalf("carol got model data in group %q", g)
		}
		src.Close()
	}
	for i := range codes {
		if codes[i] != pb.ErrorCode_NOT_MEMBER.String() || msgs[i] != msgs[0] {
			t.Fatalf("answers differ, so a peer can tell which groups exist here: %v %q", codes, msgs)
		}
	}
	// In her own group everything works.
	if code, msg := inferCode(t, c, a.ID.ID, work.ID(), id); code != 0 {
		t.Fatalf("carol was refused in her own group: %s %s", code, msg)
	}
}

// A peer in two of our groups is removed from one. Its rights there end at
// once, a request running there is stopped, and the other group goes on.
func TestRemovalFromOneGroupLeavesTheOther(t *testing.T) {
	a := newNode(t, "alice", 40*time.Millisecond)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", true)
	work := newGroup(t, a, "work", true)
	joinGroup(t, a, family, b, true)
	joinGroup(t, a, work, b, true)
	if b.Groups.Len() != 2 {
		t.Fatal("bob should be in two groups")
	}
	// A long answer for bob, asked in family.
	res, err := b.Route(ctxT(t), RouteRequest{Model: id, Group: family.ID(), Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"x","stream":true,"max_tokens":400,"messages":[]}`)})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	done := make(chan string, 1)
	go func() {
		out, _ := io.ReadAll(res.Body)
		done <- string(out)
	}()
	waitFor(t, "the request to run on alice", func() bool { return a.Limits.GroupActive(family.ID()) == 1 })
	if err := a.Node.GroupRemove(family.ID(), b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-done:
		if strings.Contains(out, "[DONE]") {
			t.Fatal("the request ran to its end although bob was removed from the group")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the running request was not stopped when bob was removed from the group")
	}
	waitFor(t, "alice's slot to be free", func() bool { return a.Limits.GroupActive(family.ID()) == 0 })
	waitFor(t, "bob to learn he is out of family", func() bool { return b.Groups.Get(family.ID()) == nil })
	if b.Groups.Get(work.ID()) == nil || !a.Groups.Get(work.ID()).IsMember(b.ID.ID) {
		t.Fatal("removal from one group touched the other")
	}
	if !a.Host.Connected(b.ID.ID) {
		t.Fatal("the connection was closed although bob is still in another group")
	}
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code != pb.ErrorCode_NOT_MEMBER {
		t.Fatalf("bob can still ask in the group he was removed from: %s", code)
	}
	if _, out, err := chatIn(t, b, work.ID(), id); err != nil || !strings.Contains(out, "tok0") {
		t.Fatalf("bob lost the other group too: %v", err)
	}
	// Removed from the last shared group: now the connection goes.
	if err := a.Node.GroupRemove(work.ID(), b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "alice to drop bob", func() bool { return !a.Host.Connected(b.ID.ID) })
}

// Pause, limits and the slot cap are per group.
func TestPauseAndLimitsArePerGroup(t *testing.T) {
	a := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.Limits.PerPeerRPM = 100 })
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", true)
	work := newGroup(t, a, "work", true)
	joinGroup(t, a, family, b, true)
	joinGroup(t, a, work, c, true)
	joinGroup(t, a, work, b, true) // bob is in both

	if err := a.SetGroupSettings(family.ID(), GroupSettings{ShareAll: true, Paused: true}); err != nil {
		t.Fatal(err)
	}
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code != pb.ErrorCode_PAUSED {
		t.Fatalf("a paused group was served: %s", code)
	}
	if code, _ := inferCode(t, c, a.ID.ID, work.ID(), id); code != 0 {
		t.Fatalf("pausing one group stopped another: %s", code)
	}
	caps, _, _ := b.Host.QueryCaps(ctxT(t), family.ID(), a.ID.ID, false)
	if caps == nil || !caps.Paused {
		t.Fatal("members of a paused group are not told it is paused")
	}
	if src := b.Host.Source(family.ID(), a.ID.ID); true {
		if _, err := src.PieceTable(ctxT(t), manifest.ID(id), 0); err == nil {
			t.Fatal("a paused group could still download")
		}
		src.Close()
	}
	// The same person is counted separately in each group: two requests
	// per minute in family, the node's default in work.
	if err := a.SetGroupSettings(family.ID(), GroupSettings{ShareAll: true, PerPeerRPM: 2}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if code, msg := inferCode(t, b, a.ID.ID, family.ID(), id); code != 0 {
			t.Fatalf("request %d in family refused: %s %s", i, code, msg)
		}
		waitFor(t, "alice to free the slot", func() bool { return a.Limits.GroupActive(family.ID()) == 0 })
	}
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code != pb.ErrorCode_RATE_LIMITED {
		t.Fatalf("the group's own limit was not applied: %s", code)
	}
	if code, msg := inferCode(t, b, a.ID.ID, work.ID(), id); code != 0 {
		t.Fatalf("bob's use of one group counted against him in another: %s %s", code, msg)
	}
	// Bad settings are refused; a refused change leaves the old ones.
	if err := a.SetGroupSettings(family.ID(), GroupSettings{MaxConcurrent: -3}); err == nil {
		t.Fatal("accepted a negative slot count")
	}
	if !a.groupSettings(family.ID()).ShareAll {
		t.Fatal("a refused change altered the settings")
	}
}

// The user's own requests: any group by default, one group when named,
// never a group the user excluded. The same name for different models in
// two groups is an error until the group is named.
func TestOwnRequestsAcrossGroups(t *testing.T) {
	a := newNode(t, "alice", 0)
	d := newNode(t, "dave", 0)
	b := newNode(t, "bob", 0)
	idA := importModel(t, a, "tiny", 64<<10, true)
	p := filepath.Join(t.TempDir(), "other.gguf")
	if err := testutil.WriteGGUF(p, 64<<10, 43); err != nil {
		t.Fatal(err)
	}
	v, err := d.Import(ctxT(t), ImportRequest{Path: p, Alias: "tiny", Serve: true})
	if err != nil {
		t.Fatal(err)
	}
	idD := v.ID
	if idA == idD {
		t.Fatal("the two test models are the same")
	}
	family := newGroup(t, a, "family", true)
	work := newGroup(t, d, "work", true)
	joinGroup(t, a, family, b, false)
	joinGroup(t, d, work, b, false)

	if _, _, err := chatIn(t, b, "", "tiny"); routeCode(err) != "ambiguous_model" {
		t.Fatalf("two different models share a name across groups, want an error: %v", err)
	}
	res, _, err := chatIn(t, b, "family", "tiny")
	if err != nil || res.ServedBy != a.ID.ID.String() || string(res.ModelID) != idA {
		t.Fatalf("named family: %v %+v", err, res)
	}
	res, _, err = chatIn(t, b, group.ShortID(work.ID()), "tiny")
	if err != nil || res.ServedBy != d.ID.ID.String() || string(res.ModelID) != idD || res.Group != work.ID() {
		t.Fatalf("named work by the end of its ID: %v %+v", err, res)
	}
	// A request kept inside family never reaches dave, also by ModelID.
	if _, _, err := chatIn(t, b, family.ID(), idD); err == nil {
		t.Fatal("a request limited to one group was served by a member of another")
	}
	if _, _, err := chatIn(t, b, "no-such-group", "tiny"); routeCode(err) != "group_not_found" {
		t.Fatalf("unknown group: %v", err)
	}
	// Excluding work: its member is never asked, and naming it is refused.
	if err := b.SetGroupSettings(work.ID(), GroupSettings{NoRequests: true}); err != nil {
		t.Fatal(err)
	}
	served := d.Status().Totals[StatServedRequests]
	res, _, err = chatIn(t, b, "", "tiny")
	if err != nil || res.ServedBy != a.ID.ID.String() {
		t.Fatalf("with work excluded the name is not ambiguous any more: %v", err)
	}
	if _, _, err := chatIn(t, b, "", idD); err == nil {
		t.Fatal("a request went to a group the user excluded")
	}
	if _, _, err := chatIn(t, b, work.ID(), "tiny"); routeCode(err) != "group_excluded" {
		t.Fatalf("naming an excluded group: %v", err)
	}
	if d.Status().Totals[StatServedRequests] != served {
		t.Fatal("dave served a request although bob excluded his group")
	}
	// Bob's own counters are kept per group.
	st := b.Status()
	var fam, wrk int64
	for _, g := range st.Groups {
		switch g.ID {
		case family.ID():
			fam = g.Totals[StatUsedRequests]
		case work.ID():
			wrk = g.Totals[StatUsedRequests]
		}
	}
	if fam != 2 || wrk != 1 || st.Totals[StatUsedRequests] != 3 {
		t.Fatalf("used requests: family %d, work %d, node %d", fam, wrk, st.Totals[StatUsedRequests])
	}
}

// Messages belong to a group: a room per group, direct messages per group,
// and nothing crosses from one to the other.
func TestMessagesArePerGroup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	family := newGroup(t, a, "family", false)
	work := newGroup(t, a, "work", false)
	joinGroup(t, a, family, b, false)
	joinGroup(t, a, work, b, false)
	joinGroup(t, a, work, c, false)
	bID := b.ID.ID.String()

	send := func(g *group.Group, to, text string) {
		t.Helper()
		if _, err := a.Node.SendNote(g.ID(), to, text); err != nil {
			t.Fatal(err)
		}
	}
	thread := func(n *testNode, g *group.Group, with string) []string {
		t.Helper()
		th, err := n.Node.NoteThread(g.ID(), with, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, v := range th {
			out = append(out, v.Text)
		}
		return out
	}
	send(family, "", "family room")
	send(work, "", "work room")
	send(family, bID, "to bob, in family")
	send(work, bID, "to bob, in work")
	waitFor(t, "bob to have all four", func() bool {
		return len(thread(b, family, "room")) == 1 && len(thread(b, work, "room")) == 1 &&
			len(thread(b, family, a.ID.ID.String())) == 1 && len(thread(b, work, a.ID.ID.String())) == 1
	})
	if got := thread(b, family, a.ID.ID.String()); got[0] != "to bob, in family" {
		t.Fatalf("direct messages of two groups are mixed: %v", got)
	}
	waitFor(t, "carol to have the work room", func() bool { return len(thread(c, work, "room")) == 1 })
	if _, err := c.Node.NoteThread(family.ID(), "room", 0, 0); err == nil {
		t.Fatal("carol can read a group she is not in")
	}
	// Carol asks alice for the family room, and pushes a note into it.
	time.Sleep(noteSyncEvery + 100*time.Millisecond)
	if _, _, err := c.Host.SyncNotes(ctxT(t), family.ID(), a.ID.ID, nil, 0); err == nil {
		t.Fatal("alice gave the room of one group to a member of another")
	}
	forged := signedNote(t, c.ID, &pb.Note{GroupId: family.ID(), From: c.ID.ID.String(), Text: "carol was here"})
	have, err := c.Host.PushNotes(ctxT(t), a.ID.ID, []*pb.SignedNote{forged})
	if err != nil || len(have) != 0 || len(thread(a, family, "room")) != 1 {
		t.Fatalf("a member of one group left a message in another: %v, acknowledged %d", err, len(have))
	}
	// A valid work note with the group swapped to family has a broken
	// signature; a work note stays in work.
	own := signedNote(t, c.ID, &pb.Note{GroupId: work.ID(), From: c.ID.ID.String(), Text: "carol in work"})
	if have, err := c.Host.PushNotes(ctxT(t), a.ID.ID, []*pb.SignedNote{own}); err != nil || len(have) != 1 {
		t.Fatalf("carol's own note in her group was refused: %v", err)
	}
	if len(thread(a, work, "room")) != 2 || len(thread(a, family, "room")) != 1 {
		t.Fatal("a note landed in the wrong room")
	}
	// Unread counts are per group and add up.
	st := b.Status()
	if st.UnreadNotes != 4 {
		t.Fatalf("bob has %d unread messages, want 4", st.UnreadNotes)
	}
	for _, g := range st.Groups {
		if g.Unread != 2 {
			t.Fatalf("group %s shows %d unread, want 2", g.Name, g.Unread)
		}
	}

	// Bob leaves family: only family's messages and settings go.
	if err := b.Node.GroupLeave(family.ID(), false); err != nil {
		t.Fatal(err)
	}
	if b.Groups.Len() != 1 || b.Groups.Get(work.ID()) == nil {
		t.Fatal("leaving one group changed the other")
	}
	kept, _ := b.Store.NoteThread(work.ID(), store.RoomConv, 0, 100)
	gone, _ := b.Store.NoteThread(family.ID(), store.RoomConv, 0, 100)
	goneDirect, _ := b.Store.NoteThread(family.ID(), a.ID.ID.String(), 0, 100)
	if len(kept) != 1 || len(gone) != 0 || len(goneDirect) != 0 {
		t.Fatalf("after leaving: work room %d, family room %d, family direct %d", len(kept), len(gone), len(goneDirect))
	}
	if len(thread(b, work, a.ID.ID.String())) != 1 {
		t.Fatal("the direct messages of the group bob stayed in are gone")
	}
	// Alice closes work: carol and bob are not told (known gap), but on
	// alice's computer everything of work is gone and family is intact.
	if err := a.Node.GroupLeave(work.ID(), false); err != nil {
		t.Fatal(err)
	}
	if rows, _ := a.Store.NoteThread(work.ID(), store.RoomConv, 0, 100); len(rows) != 0 {
		t.Fatal("messages of a closed group are still stored")
	}
	if len(thread(a, family, "room")) != 1 {
		t.Fatal("closing one group deleted another group's messages")
	}
	if inv, _ := a.Store.ListInvites(work.ID()); len(inv) != 0 {
		t.Fatal("invites of a closed group are still stored")
	}
}

// Statistics of a group that ended stay in the totals as "left".
func TestCountersOfAGroupThatEnded(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", true)
	joinGroup(t, a, family, b, true)
	if _, _, err := chatIn(t, b, "", "tiny"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "alice to count the request", func() bool { return a.Status().Totals[StatServedRequests] == 1 })
	if got := a.Status().Groups[0].Totals[StatServedRequests]; got != 1 {
		t.Fatalf("the group's own counter is %d", got)
	}
	if err := a.Node.GroupLeave(family.ID(), false); err != nil {
		t.Fatal(err)
	}
	st := a.Status()
	if len(st.Groups) != 0 || st.LeftTotals[StatServedRequests] != 1 || st.Totals[StatServedRequests] != 1 {
		t.Fatalf("after closing: groups %d, left %v, node %v", len(st.Groups), st.LeftTotals, st.Totals)
	}
	if len(st.Usage) != 0 {
		t.Fatalf("per-member rows of a closed group are kept: %+v", st.Usage)
	}
}

// Group limits: at most MaxGroups, never the same group twice, never a
// group of one's own through an invite.
func TestGroupCountAndJoinRules(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	family := newGroup(t, a, "family", false)
	tok, _, err := a.Node.GroupInvite(family.ID(), time.Hour, 5)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Node.GroupJoin(ctxT(t), tok, false); err == nil {
		t.Fatal("a node joined its own group with an invite")
	}
	if _, err := b.Node.GroupJoin(ctxT(t), tok, false); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Node.GroupJoin(ctxT(t), tok, false); err == nil || !strings.Contains(err.Error(), "already in that group") {
		t.Fatalf("joined the same group twice: %v", err)
	}
	// An invite is for one group: it gives nothing in another.
	work := newGroup(t, a, "work", false)
	if b.Groups.Get(work.ID()) != nil || a.Groups.Get(work.ID()).IsMember(b.ID.ID) {
		t.Fatal("an invite for one group gave access to another")
	}
	// Two groups may have the same name; they are told apart by ID.
	twin := newGroup(t, a, "work", false)
	if _, err := a.Groups.Resolve("work"); err == nil {
		t.Fatal("a name two groups share picked one of them")
	}
	if g, err := a.Groups.Resolve(group.ShortID(twin.ID())); err != nil || g.ID() != twin.ID() {
		t.Fatalf("the end of an ID did not find its group: %v", err)
	}
	// A name is never taken for an ID. A group named like another group's
	// full ID is not found by that ID once the real one is gone, and a name
	// equal to the end of another group's ID is refused as unclear.
	gone := newGroup(t, a, "short-lived", false)
	goneID := gone.ID()
	imp := newGroup(t, a, goneID, false)
	if g, err := a.Groups.Resolve(goneID); err != nil || g.ID() != goneID {
		t.Fatalf("a full ID did not find its own group: %v", err)
	}
	if err := a.Node.GroupLeave(goneID, false); err != nil {
		t.Fatal(err)
	}
	if g, err := a.Groups.Resolve(goneID); err == nil {
		t.Fatalf("the ID of a closed group found the group named after it (%s)", group.ShortID(g.ID()))
	}
	tailNamed := newGroup(t, a, group.ShortID(twin.ID()), false)
	if _, err := a.Groups.Resolve(group.ShortID(twin.ID())); err == nil {
		t.Fatal("a reference that is one group's ID ending and another group's name picked a group")
	}
	for _, g := range []*group.Group{imp, tailNamed} {
		if err := a.Node.GroupLeave(g.ID(), false); err != nil {
			t.Fatal(err)
		}
	}
	for i := a.Groups.Len(); i < group.MaxGroups; i++ {
		newGroup(t, a, "g", false)
	}
	if _, err := a.Node.GroupCreate("one too many", false); err == nil {
		t.Fatalf("created group number %d", group.MaxGroups+1)
	}
	c := newNode(t, "carol", 0)
	other := newGroup(t, c, "other", false)
	tok2, _, _ := c.Node.GroupInvite(other.ID(), time.Hour, 1)
	if _, err := a.Node.GroupJoin(ctxT(t), tok2, false); err == nil {
		t.Fatalf("joined group number %d", group.MaxGroups+1)
	}
}

// A relay belongs to the groups that list it. A member of another group is
// not accepted through it, and it is not shown another group's members.
func TestRelayOfOneGroupIsNotUsedForAnother(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	family := newGroup(t, alice, "family", true)
	work := newGroup(t, alice, "work", true)
	// relay1 serves every group alice owns; relay2 serves the group
	// "work" only (until 2026-12-29 it was an "open" relay).
	relay1, addrs1 := startRelayIn(t, t.TempDir(), alice.ID.ID.String())
	relay2, addrs2 := startRelay(t, work.ID())
	if err := alice.Node.GroupRelayAdd(family.ID(), addrs1); err != nil {
		t.Fatal(err)
	}
	if err := alice.Node.GroupRelayAdd(work.ID(), addrs2); err != nil {
		t.Fatal(err)
	}
	tokF, _, _ := alice.Node.GroupInvite(family.ID(), time.Hour, 1)
	tokW, _, _ := alice.Node.GroupInvite(work.ID(), time.Hour, 1)
	bob := newNode(t, "bob", 0, natted)
	carol := newNode(t, "carol", 0, natted)
	joinRetry(t, bob, tokF)
	joinRetry(t, carol, tokW)
	waitLong(t, "relay 1 to serve bob", func() bool { return relay1.Serves(bob.ID.ID) })
	waitLong(t, "alice to reach both", func() bool { return reachable(alice, bob) && reachable(alice, carol) })

	r1, r2 := relay1.H.ID(), relay2.H.ID()
	for _, c := range []struct {
		relay, p peer.ID
		want     bool
		what     string
	}{
		{r1, bob.ID.ID, true, "a family member through family's relay"},
		{r2, carol.ID.ID, true, "a work member through work's relay"},
		{r1, carol.ID.ID, false, "a work member through family's relay"},
		{r2, bob.ID.ID, false, "a family member through work's relay"},
	} {
		if got := alice.Host.RelayOK(c.relay, c.p); got != c.want {
			t.Errorf("%s: accepted=%v, want %v", c.what, got, c.want)
		}
	}
	// Relay 1 would serve any group of alice's whose member list it is
	// shown. It was never shown work's list, so it does not know carol.
	time.Sleep(2 * time.Second)
	if relay1.Serves(carol.ID.ID) {
		t.Fatal("the relay of one group was shown the member list of another")
	}
}

// A database written by a build that knew one group is moved over: the
// group, its invites and its messages survive, it keeps sharing every
// model, and a copy of the old database is kept.
func TestUpgradeFromOneGroup(t *testing.T) {
	dir := t.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	// The old layout: a group named by its owner's peer ID, under fixed keys.
	oldID := id.ID.String()
	r := &pb.Roster{GroupId: oldID, Name: "friends", Version: 3, CreatedUnixMs: 1700000000000,
		Members: []*pb.Member{{PeerId: oldID, Name: "alice"}}}
	raw, _ := proto.Marshal(r)
	sig, _ := id.Sign(app.Name+"/roster/v1\n", raw)
	sr, _ := proto.Marshal(&pb.SignedRoster{Roster: raw, Signature: sig})
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(st.PutKV(store.LegacyRosterKey, sr))
	must(st.PutKV("group.max_version", []byte("3")))
	must(st.PutKV("notes.group", []byte(oldID+"/1700000000000")))
	must(st.PutInvite("", "00112233445566778899aabbccddeeff", time.Now().Add(time.Hour), 3))
	must(st.Count(map[string]int64{StatServedRequests: 7, StatLocalRequests: 2}))
	if _, err := st.PutNote(store.Note{ID: []byte("0123456789abcdef"), Group: oldID, Conv: store.RoomConv, Sender: oldID,
		SentMs: time.Now().UnixMilli(), Text: "kept", Raw: []byte("x"), Mine: true}, 10); err != nil {
		t.Fatal(err)
	}
	must(st.Close())

	n := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.DataDir = dir })
	if n.Groups.Len() != 1 || n.groupID() != oldID || !n.Groups.First().IsOwner() {
		t.Fatalf("the old group was not carried over: %d groups, id %q", n.Groups.Len(), n.groupID())
	}
	if !n.groupSettings(oldID).ShareAll {
		t.Fatal("the old group stopped sharing every model")
	}
	if inv, _ := n.Node.GroupInvites(""); len(inv) != 1 {
		t.Fatalf("invites after the upgrade: %d", len(inv))
	}
	if th, _ := n.Node.NoteThread("", "room", 0, 0); len(th) != 1 || th[0].Text != "kept" {
		t.Fatalf("messages after the upgrade: %+v", th)
	}
	s := n.Status()
	if s.Groups[0].Totals[StatServedRequests] != 7 || s.Groups[0].Totals[StatLocalRequests] != 0 || s.Totals[StatLocalRequests] != 2 {
		t.Fatalf("counters after the upgrade: group %v, node %v", s.Groups[0].Totals, s.Totals)
	}
	if fi, err := os.Stat(filepath.Join(dir, "node.db.before-multigroup")); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("no private backup of the old database: %v", err)
	}
	// The next roster version is above the old one, and a new group gets
	// an ID of the new kind.
	tok, _, err := n.Node.GroupInvite("", time.Hour, 1)
	if err != nil || tok == "" {
		t.Fatal(err)
	}
	b := newNode(t, "bob", 0)
	if _, err := b.Node.GroupJoin(ctxT(t), tok, false); err != nil {
		t.Fatal(err)
	}
	if v := n.Groups.First().Roster().Version; v != 4 {
		t.Fatalf("roster version after a join is %d, want 4", v)
	}
	g2 := newGroup(t, n, "second", false)
	if owner, err := group.OwnerOf(g2.ID()); err != nil || owner != id.ID || g2.ID() == oldID {
		t.Fatalf("second group id %q: %v", g2.ID(), err)
	}
	// A second start does nothing more.
	n.Close()
	n2 := newNode(t, "alice", 0, func(c *config.Config, _ *Options) { c.DataDir = dir })
	if n2.Groups.Len() != 2 {
		t.Fatalf("after a restart: %d groups", n2.Groups.Len())
	}
}

// Settings that cannot be read stop sharing with that group instead of
// falling back to "not paused".
func TestUnreadableGroupSettingsPauseTheGroup(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	family := newGroup(t, a, "family", true)
	joinGroup(t, a, family, b, false)
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code != 0 {
		t.Fatalf("refused before the settings were damaged: %s", code)
	}
	for _, bad := range []string{`{"share_all":tr`, `{"max_concurrent":-9}`} {
		if err := a.Store.PutKV(store.GroupKey(family.ID(), kvGroupSettings), []byte(bad)); err != nil {
			t.Fatal(err)
		}
		a.gsMu.Lock()
		delete(a.gs, family.ID())
		a.gsMu.Unlock()
		if s := a.groupSettings(family.ID()); !s.Paused || !s.NoRequests || s.ShareAll {
			t.Fatalf("settings %q read as %+v", bad, s)
		}
		if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code == 0 {
			t.Fatalf("a group with unreadable settings (%q) was served", bad)
		}
	}
	// Saving new settings repairs it.
	if err := a.SetGroupSettings(family.ID(), GroupSettings{ShareAll: true}); err != nil {
		t.Fatal(err)
	}
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), id); code != 0 {
		t.Fatalf("still refused after the settings were saved again: %s", code)
	}
}

func fakeRelays(t *testing.T, n int) []string {
	t.Helper()
	var out []string
	for i := 0; i < n; i++ {
		id, err := identity.LoadOrCreate(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, "/ip4/127.0.0.1/tcp/1/p2p/"+id.ID.String())
	}
	return out
}

// The limit on relay addresses is per group: two groups with long lists do
// not push each other's relays out.
func TestRelayListsOfGroupsDoNotSpoilEachOther(t *testing.T) {
	a := newNode(t, "alice", 0)
	one := newGroup(t, a, "one", false)
	two := newGroup(t, a, "two", false)
	if err := a.Node.GroupRelayAdd(one.ID(), fakeRelays(t, 10)); err != nil {
		t.Fatal(err)
	}
	if err := a.Node.GroupRelayAdd(two.ID(), fakeRelays(t, 10)); err != nil {
		t.Fatal(err)
	}
	if got := len(a.Host.RelayStates()); got != 20 {
		t.Fatalf("the node uses %d relays, want the 20 its two groups list", got)
	}
}

// A relay limited to an owner's groups: it stops serving the members of a
// group the owner closes, keeps a bounded number of groups, and accepts a
// group's ID as well as an owner's ID in its configuration.
func TestRelayForgetsClosedGroupsAndBoundsThem(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	relay, addrs := startRelayIn(t, t.TempDir(), alice.ID.ID.String())
	family := newGroup(t, alice, "family", true)
	if err := alice.Node.GroupRelayAdd(family.ID(), addrs); err != nil {
		t.Fatal(err)
	}
	tok, _, _ := alice.Node.GroupInvite(family.ID(), time.Hour, 1)
	bob := newNode(t, "bob", 0, natted)
	joinRetry(t, bob, tok)
	waitLong(t, "the relay to serve bob", func() bool { return relay.Serves(bob.ID.ID) })
	old := alice.Groups.Get(family.ID()).MemberListForRelays()
	if err := alice.Node.GroupLeave(family.ID(), false); err != nil {
		t.Fatal(err)
	}
	if relay.Serves(bob.ID.ID) {
		t.Fatal("the relay still serves a member of a group its owner closed")
	}
	// Bob was connected, so he was told: his computer dropped the group
	// and says why. Alice has nobody left to tell and forgot the group.
	if bob.Groups.Get(family.ID()) != nil {
		t.Fatal("bob still has a group its owner closed")
	}
	if e := bob.Node.EndedGroups(); len(e) != 1 || !e[0].Closed || e[0].Name != "family" || e[0].ID != family.ID() {
		t.Fatalf("bob's notice about the closed group: %+v", e)
	}
	if len(alice.Groups.Closing()) != 0 {
		t.Fatal("alice still keeps the closed group although everyone was told")
	}
	// The list from before the group was closed does not bring bob back.
	if err := relay.Present(bob.ID.ID, old); err == nil || relay.Serves(bob.ID.ID) {
		t.Fatal("an old member list was accepted after the group was closed")
	}

	// Many groups of one owner: only as many open ones as a node can be in.
	// (A list must carry an expiry time since lists expire; see below.)
	version := uint64(1)
	expires := time.Now().Add(group.MemberListValid)
	list := func(groupID string, members ...string) *pb.SignedMemberList {
		raw, _ := proto.Marshal(&pb.MemberList{GroupId: groupID, Version: version, MemberIds: members, ExpiresUnix: expires.Unix()})
		sig, err := alice.ID.Sign(app.Name+"/member-list/v1\n", raw)
		if err != nil {
			t.Fatal(err)
		}
		return &pb.SignedMemberList{List: raw, Signature: sig}
	}
	accepted, openID := 0, ""
	for i := 0; i < group.MaxGroups+4; i++ {
		id, _ := group.NewID(alice.ID.ID)
		if relay.Present(alice.ID.ID, list(id, alice.ID.ID.String(), bob.ID.ID.String())) == nil {
			accepted++
			openID = id
		}
	}
	if accepted != group.MaxGroups {
		t.Fatalf("the relay stored %d open groups of one owner, want %d", accepted, group.MaxGroups)
	}
	// A group stored without members cannot be filled later to get past
	// that number; a list that closes a group is always taken.
	empty, _ := group.NewID(alice.ID.ID)
	if err := relay.Present(alice.ID.ID, list(empty, alice.ID.ID.String())); err != nil {
		t.Fatalf("a group without members was refused: %v", err)
	}
	version = 2
	if relay.Present(alice.ID.ID, list(empty, alice.ID.ID.String(), bob.ID.ID.String())) == nil {
		t.Fatal("a stored group was given members although the owner's open groups are at the limit")
	}
	// At the limit, a newer list of a group that is already open is still
	// taken: it may be the one that removes a member.
	carolID, _ := identity.LoadOrCreate(t.TempDir())
	if err := relay.Present(alice.ID.ID, list(openID, alice.ID.ID.String(), carolID.ID.String())); err != nil {
		t.Fatalf("a newer list of an open group was refused at the limit: %v", err)
	}
	if !relay.Serves(carolID.ID) {
		t.Fatal("the newer list was not applied")
	}
	// A list must name its owner, so a list with one name is the owner alone.
	lone, _ := group.NewID(alice.ID.ID)
	if relay.Present(alice.ID.ID, list(lone, bob.ID.ID.String())) == nil {
		t.Fatal("a member list without the group's owner was accepted")
	}
	if relay.Serves(bob.ID.ID) != true {
		t.Fatal("bob is in sixteen open groups and should be served")
	}
	// Lists expire. One without an expiry time, one that has expired and
	// one that claims to last far too long are refused.
	fresh, _ := group.NewID(alice.ID.ID)
	for name, exp := range map[string]time.Time{"no expiry": time.Unix(0, 0), "expired": time.Now().Add(-time.Hour), "too long": time.Now().Add(100 * 24 * time.Hour)} {
		expires = exp
		if relay.Present(alice.ID.ID, list(fresh, alice.ID.ID.String())) == nil {
			t.Fatalf("the relay took a member list with %s", name)
		}
	}
	expires = time.Now().Add(group.MemberListValid)
	// Configuration: one group's ID is accepted, nonsense is not.
	gid, _ := group.NewID(alice.ID.ID)
	only, _ := startRelay(t, gid)
	if only.Present(alice.ID.ID, list(gid, alice.ID.ID.String())) != nil {
		t.Fatal("a relay configured with a group's ID refused that group")
	}
	other, _ := group.NewID(alice.ID.ID)
	if only.Present(alice.ID.ID, list(other, alice.ID.ID.String())) == nil {
		t.Fatal("a relay configured with one group's ID served another group of the same owner")
	}
	id, _ := identity.LoadOrCreate(t.TempDir())
	if _, err := p2p.NewRelay(id, p2p.RelayOptions{Groups: []string{"not-a-group"}}, slog.New(slog.NewTextHandler(io.Discard, nil))); err == nil {
		t.Fatal("a relay accepted a group ID that is not one")
	}
}

// A settings change names only what it changes, so a page or command that
// holds an old copy cannot switch a pause back off.
func TestSettingsChangesDoNotUndoEachOther(t *testing.T) {
	a := newNode(t, "alice", 0)
	g := newGroup(t, a, "family", true)
	patch := func(js string) error {
		var p map[string]json.RawMessage
		if err := json.Unmarshal([]byte(js), &p); err != nil {
			t.Fatal(err)
		}
		_, err := a.PatchGroupSettings(g.ID(), p)
		return err
	}
	if err := patch(`{"paused":true}`); err != nil {
		t.Fatal(err)
	}
	// Another page, opened before the pause, saves a limit.
	if err := patch(`{"per_peer_requests_per_minute":5}`); err != nil {
		t.Fatal(err)
	}
	s := a.groupSettings(g.ID())
	if !s.Paused || !s.ShareAll || s.PerPeerRPM != 5 {
		t.Fatalf("after two separate changes: %+v", s)
	}
	for _, bad := range []string{`{"paused":"yes"}`, `{"max_concurrent":-1}`, `{"nonsense":1}`} {
		if patch(bad) == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	if got := a.groupSettings(g.ID()); got != s {
		t.Fatalf("a refused change altered the settings: %+v", got)
	}
	// A damaged record: changing a limit does not switch sharing back on.
	if err := a.Store.PutKV(store.GroupKey(g.ID(), kvGroupSettings), []byte(`{"paused":tr`)); err != nil {
		t.Fatal(err)
	}
	if err := patch(`{"per_peer_requests_per_minute":7}`); err != nil {
		t.Fatal(err)
	}
	if s := a.groupSettings(g.ID()); !s.Paused || !s.NoRequests || s.ShareAll || s.PerPeerRPM != 7 {
		t.Fatalf("a change on top of a damaged record: %+v", s)
	}
	if err := patch(`{"paused":false}`); err != nil || a.groupSettings(g.ID()).Paused || !a.groupSettings(g.ID()).NoRequests {
		t.Fatalf("lifting the pause by name: %v %+v", err, a.groupSettings(g.ID()))
	}
}

// A member list for relays lasts 30 days. A relay stops serving a group
// whose list has expired, takes the owner's fresh list of the same
// version, and forgets the group some time after its list expired.
func TestMemberListsExpireAtRelays(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	now := time.Now()
	clock := func() time.Time { return now }
	id, _ := identity.LoadOrCreate(t.TempDir())
	relay, err := p2p.NewRelay(id, p2p.RelayOptions{Prefix: config.Default().ProtocolPrefix, Listen: []string{"/ip4/127.0.0.1/tcp/0"},
		Groups: []string{alice.ID.ID.String()}, Now: clock, MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 8,
		ConnDuration: time.Hour, ConnData: 16 << 20}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { relay.Close() })
	g := newGroup(t, alice, "family", true)
	first := g.MemberListForRelays()
	if err := relay.Present(alice.ID.ID, first); err != nil || !relay.Serves(alice.ID.ID) {
		t.Fatalf("a fresh list was refused: %v", err)
	}
	// A list younger than a week is not signed again.
	if g.RefreshMemberList() {
		t.Fatal("a list signed a moment ago was signed again")
	}
	// 31 days later the list has expired: nobody in it is served, and it
	// is not taken again.
	now = now.Add(31 * 24 * time.Hour)
	if relay.Serves(alice.ID.ID) {
		t.Fatal("the relay serves a member of a list that has expired")
	}
	if relay.Present(alice.ID.ID, first) == nil {
		t.Fatal("the relay took a list that has expired")
	}
	// By then the owner has signed a fresh one of the same version (here
	// by hand, since the test's clock is not the owner's): it is taken.
	if !g.SignMemberList(62 * 24 * time.Hour) {
		t.Fatal("the owner could not sign a new list")
	}
	if err := relay.Present(alice.ID.ID, g.MemberListForRelays()); err != nil || !relay.Serves(alice.ID.ID) {
		t.Fatalf("the owner's fresh list of the same version was refused: %v", err)
	}
	// Long after that one expired too, the relay has forgotten the group
	// and an even older list does not come back.
	now = now.Add(40 * 24 * time.Hour)
	if relay.Present(alice.ID.ID, first) == nil || relay.Serves(alice.ID.ID) {
		t.Fatal("an expired list was taken after the relay forgot the group")
	}
}

// The owner signs a fresh list for relays when the current one is old, and
// members take it although the roster itself is the same.
func TestOwnerRefreshesTheMemberList(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	g := newGroup(t, a, "family", true)
	joinGroup(t, a, g, b, false)
	// Make alice's list old: sign one that expires in ten days.
	if !g.SignMemberList(10 * 24 * time.Hour) {
		t.Fatal("could not sign a list")
	}
	old := g.MemberListForRelays()
	if !g.RefreshMemberList() {
		t.Fatal("an old list was not signed again")
	}
	fresh := g.MemberListForRelays()
	if bytes.Equal(fresh.List, old.List) {
		t.Fatal("the list did not change")
	}
	waitFor(t, "bob to hold the fresh list", func() bool {
		l := b.Groups.Get(g.ID()).MemberListForRelays()
		return l != nil && bytes.Equal(l.List, fresh.List)
	})
}

// An owner that closes a group tells its members: those connected at once,
// the others when they are next reachable. A told member's computer drops
// the group and keeps a notice. The owner forgets the group when all know.
func TestClosedGroupIsToldToMembers(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	dir := t.TempDir()
	in := func(c *config.Config, _ *Options) { c.DataDir = dir }
	c := newNode(t, "carol", 0, in)
	family := newGroup(t, a, "family", true)
	joinGroup(t, a, family, b, false)
	joinGroup(t, a, family, c, false)
	work := newGroup(t, a, "work", true)
	joinGroup(t, a, work, b, false)
	hasty := newGroup(t, a, "hasty", true)
	joinGroup(t, a, hasty, c, false)

	// Carol's computer is off when alice closes two of the groups.
	c.Node.Close()
	waitFor(t, "alice to lose carol", func() bool { return !a.Host.Connected(c.ID.ID) })
	if err := a.Node.GroupLeave(family.ID(), false); err != nil {
		t.Fatal(err)
	}
	if err := a.Node.GroupLeave(hasty.ID(), true); err != nil {
		t.Fatal(err)
	}
	// For alice both groups are gone at once; "family" is kept aside
	// because carol does not know yet, "hasty" was closed without waiting.
	if a.Groups.Get(family.ID()) != nil || a.Groups.Len() != 1 {
		t.Fatalf("alice is in %d groups after closing two of three", a.Groups.Len())
	}
	st := a.Node.Status()
	if len(st.Closing) != 1 || st.Closing[0].ID != family.ID() || st.Closing[0].Waiting != 1 || len(st.Groups) != 1 {
		t.Fatalf("alice's closed groups: %+v", st.Closing)
	}
	// Bob was connected: told at once. He stays in "work".
	waitFor(t, "bob to drop the closed group", func() bool { return b.Groups.Get(family.ID()) == nil })
	if e := b.Node.EndedGroups(); len(e) != 1 || !e[0].Closed || e[0].Name != "family" {
		t.Fatalf("bob's notice: %+v", e)
	}
	if b.Groups.Get(work.ID()) == nil {
		t.Fatal("bob lost a group that was not closed")
	}
	// A closed group serves nobody and takes no new member.
	if code, _ := inferCode(t, b, a.ID.ID, family.ID(), "tiny"); code != pb.ErrorCode_NOT_MEMBER {
		t.Fatalf("a request naming the closed group got %v", code)
	}

	// Carol's computer comes back, still believing in both groups. It
	// reaches alice and learns that "family" is closed.
	c2 := newNode(t, "carol", 0, in)
	if c2.Groups.Get(family.ID()) == nil || c2.Groups.Get(hasty.ID()) == nil {
		t.Fatal("carol's groups were not stored")
	}
	waitLong(t, "carol to learn that the group is closed", func() bool { return c2.Groups.Get(family.ID()) == nil })
	if e := c2.Node.EndedGroups(); len(e) != 1 || !e[0].Closed || e[0].ID != family.ID() {
		t.Fatalf("carol's notice: %+v", e)
	}
	waitFor(t, "alice to note that carol was told", func() bool {
		g := a.Groups.ClosingGroup(family.ID())
		return g == nil || len(g.Untold()) == 0
	})
	if g := a.Groups.ClosingGroup(family.ID()); g != nil {
		a.Node.finishClose(g, false) // what the loop does every minute
	}
	if len(a.Groups.Closing()) != 0 {
		t.Fatal("alice still keeps the closed group although every member was told")
	}
	// The group closed without waiting: carol was never told and keeps it;
	// alice does not connect to her for it any more.
	if c2.Groups.Get(hasty.ID()) == nil {
		t.Fatal("carol dropped a group nobody told her about")
	}
	if a.Groups.NetPeer(c2.ID.ID) {
		t.Fatal("alice still accepts carol although they share no group")
	}

	// Removal leaves a notice too, and notices can be dismissed.
	if err := a.Node.GroupRemove(work.ID(), b.ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "bob to learn of his removal", func() bool { return len(b.Node.EndedGroups()) == 2 })
	if e := b.Node.EndedGroups()[1]; e.Closed || e.Name != "work" {
		t.Fatalf("bob's notice about the removal: %+v", e)
	}
	if err := b.Node.DismissEnded(family.ID()); err != nil || len(b.Node.EndedGroups()) != 1 {
		t.Fatalf("dismissing one notice: %v, %d left", err, len(b.Node.EndedGroups()))
	}
}

// A change of the group reaches members as what changed (ADR 0010), and a
// member that takes whole rosters only is still served.
func TestRosterChangesTravelAsDeltas(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	old := newNode(t, "old", 0, func(_ *config.Config, o *Options) { o.NoRosterDeltas = true })
	g, err := a.Node.GroupCreate("g", true)
	if err != nil {
		t.Fatal(err)
	}
	tok, _, err := a.Node.GroupInvite(g.ID(), time.Hour, 10)
	if err != nil {
		t.Fatal(err)
	}
	all := []*testNode{a, b, old}
	for _, nd := range all[1:] {
		if _, err := nd.Node.GroupJoin(ctxT(t), tok, true); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		nd := newNode(t, "late"+string(rune(0x30+i)), 0)
		if _, err := nd.Node.GroupJoin(ctxT(t), tok, true); err != nil {
			t.Fatal(err)
		}
		all = append(all, nd)
	}
	if err := a.Node.GroupRemove(g.ID(), all[3].ID.ID.String()); err != nil {
		t.Fatal(err)
	}
	want := a.Groups.Get(g.ID())
	waitFor(t, "every member holds the owner's roster", func() bool {
		for i, nd := range all {
			if i == 3 {
				continue // removed
			}
			gg := nd.Groups.Get(g.ID())
			if gg == nil || gg.Version() != want.Version() || gg.Size() != want.Size() || gg.MemberListForRelays() == nil {
				return false
			}
		}
		return true
	})
	var deltas, failed int64
	for _, nd := range all {
		_, d, _, _, bad := nd.Host.RosterStats()
		deltas, failed = deltas+d, failed+bad
	}
	if deltas == 0 {
		t.Fatal("no roster went out as a delta")
	}
	if failed != 0 {
		t.Fatalf("%d deltas gave no valid roster", failed)
	}
	if _, d, _, _, _ := old.Host.RosterStats(); d != 0 {
		t.Fatalf("the node that sends whole rosters only sent %d deltas", d)
	}
}
