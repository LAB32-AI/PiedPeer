package p2p

// Repairs after the second security review, area GROUP (rosters): the
// checks that walk a message's bytes before it is decoded.

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// fix2RosterSplit returns the bytes of a message in which a list of
// strings, bytes or messages has per entries and a field that holds one
// message is given parts times, each time filled like this: a decoder
// merges the parts into one message and joins their lists. (The same
// helper is in internal/group for the checks of that package.)
func fix2RosterSplit(t testing.TB, md protoreflect.MessageDescriptor, per, parts, depth int) []byte {
	var raw []byte
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		num := f.Number()
		text := f.Kind() == protoreflect.StringKind || f.Kind() == protoreflect.BytesKind
		msg := f.Kind() == protoreflect.MessageKind
		var in []byte
		if msg && depth > 0 {
			in = fix2RosterSplit(t, f.Message(), per, min(parts, 3), depth-1) // deeper down, a few parts
		}
		n := 0
		switch {
		case f.IsMap() || f.IsList() && !text && !msg:
			t.Fatalf("field %s: a map or a list of numbers; this test does not build one yet", f.FullName())
		case f.IsList() && md.Name() == "NoteSyncRequest":
			in, n = make([]byte, NoteIDLen), per // checkNoteSync wants IDs of this length
		case f.IsList():
			n = per
		case msg:
			n = parts
		}
		for ; n > 0; n-- {
			raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), in)
		}
	}
	return raw
}

// fix2RosterEntries counts the entries of every list in a decoded
// message, at every depth.
func fix2RosterEntries(m protoreflect.Message) (n int) {
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case f.IsList():
			l := v.List()
			n += l.Len()
			if f.Kind() == protoreflect.MessageKind {
				for i := 0; i < l.Len(); i++ {
					n += fix2RosterEntries(l.Get(i).Message())
				}
			}
		case f.Kind() == protoreflect.MessageKind && !f.IsMap():
			n += fix2RosterEntries(v.Message())
		}
		return true
	})
	return n
}

// R2-GROUP-1 and its class of mistake, for the checks of this package: a
// check that walks the bytes of a message before they are decoded must
// count what the decoder will make of them, also when a field that holds
// one message is given in many parts. Every message type of the wire
// format goes through countEntries (the count behind "counted"); a sync
// request for notes through checkNoteSync; a RosterSync through
// group.CheckSync, as readSync takes it.
func TestSecurityFix2_Roster_CountsAgreeWithDecoding(t *testing.T) {
	msgs := (&pb.RosterSync{}).ProtoReflect().Descriptor().ParentFile().Messages()
	for _, c := range []struct{ per, parts int }{{1, 1}, {3, 1}, {2, 5}, {3, 7}, {1, 40}} {
		for i := 0; i < msgs.Len(); i++ {
			md := msgs.Get(i)
			raw := fix2RosterSplit(t, md, c.per, c.parts, 3)
			m := fix2RosterNew(t, md)
			if err := proto.Unmarshal(raw, m.Interface()); err != nil {
				t.Fatalf("%s %v: %v", md.Name(), c, err)
			}
			decoded := fix2RosterEntries(m)
			const much = 1 << 40
			left := much
			if err := countEntries(md, raw, &left, 0); err != nil {
				t.Fatalf("%s %v: %v", md.Name(), c, err)
			}
			if seen := much - left; seen < decoded {
				t.Errorf("%s with lists of %d and messages in %d parts: countEntries saw %d entries, decoding gives %d", md.Name(), c.per, c.parts, seen, decoded)
			}
			// The limit itself: one below what decoding gives is refused.
			if decoded > 0 && counted(m.Interface(), decoded-1)(raw) == nil {
				t.Errorf("%s %v: %d entries when decoded passed a limit of %d", md.Name(), c, decoded, decoded-1)
			}
		}
	}
	// checkNoteSync: whatever it lets through decodes into no more than
	// its limits.
	for _, per := range []int{1, MaxNoteWants, MaxNoteWants + 1, MaxNoteHaves, MaxNoteHaves + 1} {
		raw := fix2RosterSplit(t, (&pb.NoteSyncRequest{}).ProtoReflect().Descriptor(), per, 3, 3)
		err := checkNoteSync(raw)
		var req pb.NoteSyncRequest
		if e := proto.Unmarshal(raw, &req); e != nil {
			t.Fatal(e)
		}
		if len(req.Have) != per || len(req.Want) != per {
			t.Fatalf("decoded into %d and %d IDs, want %d", len(req.Have), len(req.Want), per)
		}
		if over := len(req.Have) > MaxNoteHaves || len(req.Want) > MaxNoteWants; over != (err != nil) {
			t.Errorf("a sync request that decodes into %d held and %d wanted IDs: checkNoteSync says %v", len(req.Have), len(req.Want), err)
		}
	}
	// group.CheckSync, the check of readSync.
	for _, c := range []struct{ per, parts int }{{3, 7}, {1, group.MaxMembers}, {1, group.MaxMembers + 1}, {group.MaxMembers/2 + 1, 2}, {group.MaxMembers, 16}} {
		raw := fix2RosterSplit(t, (&pb.RosterSync{}).ProtoReflect().Descriptor(), c.per, c.parts, 3)
		err := group.CheckSync(raw)
		var in pb.RosterSync
		if e := proto.Unmarshal(raw, &in); e != nil {
			t.Fatal(e)
		}
		a, r := len(in.GetDelta().GetAdded()), len(in.GetDelta().GetRemoved())
		if a != c.per*c.parts || r != c.per*c.parts {
			t.Fatalf("decoded into %d and %d entries, want %d", a, r, c.per*c.parts)
		}
		if over := a > group.MaxMembers || r > group.MaxMembers; over != (err != nil) {
			t.Errorf("a RosterSync whose delta decodes into %d added and %d removed entries: CheckSync says %v", a, r, err)
		}
	}
}

// fix2RosterNew returns an empty message of a type of this project's
// wire format.
func fix2RosterNew(t testing.TB, md protoreflect.MessageDescriptor) protoreflect.Message {
	mt, err := protoregistry.GlobalTypes.FindMessageByName(md.FullName())
	if err != nil {
		t.Fatal(err)
	}
	return mt.New()
}

// fix2RosterHost is a plain libp2p host on loopback.
func fix2RosterHost(t *testing.T) host.Host {
	t.Helper()
	h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"), libp2p.DisableRelay())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

// The second review's "to check" about askOne: it closed the connection
// it had opened to ask for a roster without looking at what the other
// side did with it. mineAndUnused is the question it asks now: only the
// side that opened the connection may close it, and not while a stream
// is open on it.
func TestSecurityFix2_Roster_AskedConnectionInUseIsNotClosed(t *testing.T) {
	asker, member := fix2RosterHost(t), fix2RosterHost(t)
	member.SetStreamHandler("/test/hold", func(s network.Stream) {})
	asker.SetStreamHandler("/test/hold", func(s network.Stream) {})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := asker.Connect(ctx, peer.AddrInfo{ID: member.ID(), Addrs: member.Addrs()}); err != nil {
		t.Fatal(err)
	}
	quiet := func(h host.Host, p peer.ID) bool { // the streams of the handshake are over
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			n := 0
			for _, c := range h.Network().ConnsToPeer(p) {
				n += c.Stat().NumStreams
			}
			if n == 0 {
				return true
			}
		}
		return false
	}
	if !quiet(asker, member.ID()) || !quiet(member, asker.ID()) {
		t.Fatal("the connection did not become quiet")
	}
	if !mineAndUnused(asker.Network(), member.ID()) {
		t.Fatal("the side that opened an unused connection may not close it")
	}
	if mineAndUnused(member.Network(), asker.ID()) {
		t.Fatal("the side that did not open the connection may close it")
	}
	// The member begins to use the connection.
	s, err := member.NewStream(ctx, asker.ID(), "/test/hold")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); mineAndUnused(asker.Network(), member.ID()); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("a connection on which the other side has a stream open may be closed")
		}
	}
	_ = s.Reset()
	if mineAndUnused(asker.Network(), fix2RosterHost(t).ID()) {
		t.Fatal("no connection, and it may be closed")
	}
}
