package p2p

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/identity"
	"github.com/LAB32-AI/PiedPeer/internal/store"
)

// Finding 3 of the 2-hour run: the status of a node behind a relay never
// said that it holds a slot there ("Reserved" false in 4,732 samples),
// while members reached it through that relay. RelayStates looked for
// the relay among the host's own addresses, and the library puts a relay
// there only when the relay's address is a public one: never with a
// relay on 127.0.0.1 or in the same home network.
//
// Here, on loopback: a node holds a slot on a relay that lists the node's
// group; the relay goes away; a relay with the same key and address comes
// back that gives this node no slot (it serves another group); then the
// first one again. (Until 2026-12-29 the first relay was an "open" one;
// that mode is gone, and what is looked at is the same.)
func TestRelayStateSaysWhetherASlotIsHeld(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listen := fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", ln.Addr().(*net.TCPAddr).Port)
	ln.Close()
	relayID, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	other, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	startRelay := func(owner *identity.Identity) *RelayServer {
		t.Helper()
		opts := RelayOptions{Prefix: "piedpeer-test", Listen: []string{listen}, Groups: []string{owner.ID.String()},
			MaxReservations: 16, MaxReservationsPerIP: 16, MaxCircuitsPerPeer: 4, ConnDuration: time.Minute, ConnData: 1 << 20}
		r, err := NewRelay(relayID, opts, log)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { r.Close() })
		return r
	}
	dir := t.TempDir()
	id, err := identity.LoadOrCreate(dir)
	if err != nil {
		t.Fatal(err)
	}
	relay := startRelay(id)
	st, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	set, err := group.Load(id, st, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The node's own group: its member list is what gets it a slot.
	if _, err := set.Create("g", "node", nil); err != nil {
		t.Fatal(err)
	}
	h, err := New(id, Options{Prefix: "piedpeer-test", Listen: []string{"/ip4/127.0.0.1/tcp/0"}, ForcePrivate: true,
		Relays: []string{listen + "/p2p/" + relayID.ID.String()}}, set, st, nil, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })

	state := func() RelayState {
		t.Helper()
		rs := h.RelayStates()
		if len(rs) != 1 || rs[0].ID != relayID.ID.String() {
			t.Fatalf("relays: %+v", rs)
		}
		return rs[0]
	}
	wait := func(what string, ok func(RelayState) bool) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for !ok(state()) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: not after 30 s; state %+v", what, state())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	// What the relay itself says: the library's relay marks a peer that
	// holds a slot with this tag.
	holdsSlot := func(r *RelayServer) bool {
		info := r.H.ConnManager().GetTagInfo(id.ID)
		return info != nil && info.Tags["relay-reservation"] > 0
	}

	wait("the node holds a slot on the relay", func(RelayState) bool { return holdsSlot(relay) })
	wait("Reserved once the relay gave a slot", func(s RelayState) bool { return s.Connected && s.Reserved })

	relay.Close()
	wait("not Reserved after the relay went away", func(s RelayState) bool { return !s.Connected && !s.Reserved })

	// The same relay, back, but with no slot for this node: connected is
	// not reserved. The node asks again every relayRetry.
	relay = startRelay(other)
	wait("connected to the relay that came back", func(s RelayState) bool { return s.Connected })
	for end := time.Now().Add(relayRetry + 2*time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if s := state(); s.Reserved {
			t.Fatalf("Reserved though the relay gives this node no slot (the relay says it holds one: %v)", holdsSlot(relay))
		}
	}
	relay.Close()
	wait("not connected after the second relay went away", func(s RelayState) bool { return !s.Connected })

	relay = startRelay(id)
	wait("Reserved again", func(s RelayState) bool { return s.Connected && s.Reserved && holdsSlot(relay) })
}
