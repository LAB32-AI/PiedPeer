package node

import (
	"bufio"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"google.golang.org/protobuf/encoding/protodelim"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fixMsgHandle replaces the handler of one protocol ("notes", "notes-sync")
// on a test node.
func fixMsgHandle(t *testing.T, n *testNode, name string, h network.StreamHandler) {
	t.Helper()
	for _, pid := range n.Host.H.Mux().Protocols() {
		if strings.Contains(string(pid), "/"+name+"/") {
			n.Host.H.SetStreamHandler(pid, h)
			return
		}
	}
	t.Fatalf("no protocol %q", name)
}

// Finding S15 of the security review. A member answers every request for
// the room late and with "more". The timer's round does not wait for it:
// the round ends after noteRoundWait, the next rounds serve the other
// members (a message that waits for one of them is delivered) and leave
// the slow member out while the sync with it goes on, so there are never
// two at once; and that sync ends after noteSyncTime.
func TestSlowSyncDoesNotStopTheTimer(t *testing.T) {
	// The limits are shortened before any node starts and put back after
	// all of them have stopped.
	oldSync, oldRound := noteSyncTime, noteRoundWait
	noteSyncTime, noteRoundWait = 4*time.Second, time.Second
	t.Cleanup(func() { noteSyncTime, noteRoundWait = oldSync, oldRound })
	const late = 1500 * time.Millisecond

	a := newNode(t, "alice", 0)
	slow := newNode(t, "mallory", 0)
	c := newNode(t, "carol", 0)
	join(t, a, slow)
	join(t, a, c)
	gid := a.groupID()
	waitFor(t, "connected", func() bool { return a.Host.Connected(slow.ID.ID) && a.Host.Connected(c.ID.ID) })
	// What a connection starts by itself (onMember) is over before the test begins.
	time.Sleep(noteSyncEvery + 500*time.Millisecond)

	// Mallory: every answer comes late, brings one new note and says "more".
	var mu sync.Mutex
	var asked []time.Time
	var active, most atomic.Int32
	fixMsgHandle(t, slow, "notes-sync", func(s network.Stream) {
		defer s.Close()
		var req pb.NoteSyncRequest
		if (protodelim.UnmarshalOptions{MaxSize: 4 << 20}).UnmarshalFrom(bufio.NewReader(s), &req) != nil {
			return
		}
		// Only alice's requests are counted. Carol asks mallory for the
		// room too, when the two connect, and that is another node's sync:
		// counted together with alice's it looked like two at once.
		if s.Conn().RemotePeer() == a.ID.ID {
			mu.Lock()
			asked = append(asked, time.Now())
			mu.Unlock()
			if now := active.Add(1); now > most.Load() {
				most.Store(now)
			}
			defer active.Add(-1)
		}
		time.Sleep(late)
		note := signedNote(t, slow.ID, &pb.Note{GroupId: gid, From: slow.ID.ID.String(), Text: "one more"})
		_, _ = protodelim.MarshalTo(s, &pb.NoteSyncResponse{Notes: []*pb.SignedNote{note}, More: true})
	})
	requests := func() (n int, first, last time.Time) {
		mu.Lock()
		defer mu.Unlock()
		if len(asked) == 0 {
			return 0, time.Time{}, time.Time{}
		}
		return len(asked), asked[0], asked[len(asked)-1]
	}

	// Carol does not take messages for now, so one of alice's waits for it.
	var down atomic.Bool
	down.Store(true)
	fixMsgHandle(t, c, "notes", func(s network.Stream) {
		defer s.Close()
		var req pb.NotePush
		if down.Load() || (protodelim.UnmarshalOptions{MaxSize: 1 << 20}).UnmarshalFrom(bufio.NewReader(s), &req) != nil {
			_ = s.Reset()
			return
		}
		have, code := (*services)(c.Node).Notes(s.Conn().RemotePeer(), req.Notes)
		_, _ = protodelim.MarshalTo(s, &pb.NoteAck{Have: have, Error: code})
	})
	if _, err := a.SendNote(c.ID.ID.String(), "for carol"); err != nil {
		t.Fatal(err)
	}
	waits := func() bool {
		pairs, err := a.Store.WaitingNotes(0, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, gp := range pairs {
			if gp[1] == c.ID.ID.String() {
				return true
			}
		}
		return false
	}
	time.Sleep(300 * time.Millisecond) // the attempt that follows the writing
	if !waits() {
		t.Fatal("the message to carol does not wait: the test does not reach the code")
	}

	// A round in which the room is asked from every link.
	start := time.Now()
	a.Node.noteRound(noteSyncTicks)
	if took := time.Since(start); took > noteRoundWait+500*time.Millisecond {
		t.Errorf("the round waited %v for a slow member, the limit is %v", took.Round(time.Millisecond), noteRoundWait)
	}
	if n, _, _ := requests(); n == 0 || active.Load() == 0 {
		t.Fatalf("the slow member is not being asked (%d requests): the test does not reach the code", n)
	}
	// The next rounds: carol takes messages again and gets the one that
	// waits, while the sync with the slow member is still going on. A
	// round that asks for the room again does not start a second one.
	down.Store(false)
	a.Node.noteRound(noteSyncTicks + 1)
	waitFor(t, "the message to carol is delivered", func() bool { return !waits() })
	if active.Load() == 0 {
		t.Fatal("the slow sync ended early: the test does not reach the code")
	}
	a.Node.noteRound(2 * noteSyncTicks)
	// The slow sync ends by its time limit.
	waitFor(t, "the slow sync ends", func() bool {
		a.Node.notes.mu.Lock()
		defer a.Node.notes.mu.Unlock()
		return !a.Node.notes.roundBusy[slow.ID.ID]
	})
	n, first, last := requests()
	if span := last.Sub(first); span > noteSyncTime {
		t.Errorf("one sync with a member went on for %v (%d requests), the limit is %v", span.Round(time.Millisecond), n, noteSyncTime)
	}
	if took := time.Since(start); took > noteSyncTime+noteRoundWait+2*time.Second {
		t.Errorf("the sync with the slow member ended after %v, the limit is %v", took.Round(time.Millisecond), noteSyncTime)
	}
	// (Counted before the member is asked again: its last answer, which
	// nobody waits for any more, may still be on its way then.)
	if most.Load() > 1 {
		t.Errorf("%d syncs of one node with one member at the same time", most.Load())
	}
	// After that the member is asked again.
	a.Node.noteRound(3 * noteSyncTicks)
	if after, _, _ := requests(); after <= n {
		t.Error("the member is not asked again after its slow sync ended")
	}
}
