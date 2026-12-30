package p2p

import (
	"runtime"
	"slices"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// decodedFlood is one way to fill a message with the smallest entries of
// one repeated field, however deep it sits: build gives the bytes of a
// message with n such entries.
type decodedFlood struct {
	path  string
	build func(n int) []byte
}

// decodedFloods returns one flood for every repeated field that can be
// reached in a message, depth levels deep.
func decodedFloods(md protoreflect.MessageDescriptor, depth int) []decodedFlood {
	var out []decodedFlood
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		num := f.Number()
		name := string(f.Name())
		switch {
		case f.IsList() && (f.Kind() == protoreflect.BytesKind || f.Kind() == protoreflect.StringKind || f.Kind() == protoreflect.MessageKind):
			out = append(out, decodedFlood{name + "[] (empty entries)", func(n int) []byte {
				raw := make([]byte, 0, n*(protowire.SizeTag(num)+1))
				for ; n > 0; n-- {
					raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), nil)
				}
				return raw
			}})
		case f.IsList():
			// Numbers, packed: one byte each.
			out = append(out, decodedFlood{name + "[] (packed zeros)", func(n int) []byte {
				return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), make([]byte, n))
			}})
		}
		if f.Kind() == protoreflect.MessageKind && !f.IsMap() && depth > 0 {
			// One entry of this field that holds a flood of its own.
			for _, in := range decodedFloods(f.Message(), depth-1) {
				out = append(out, decodedFlood{name + "." + in.path, func(n int) []byte {
					return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), in.build(n))
				}})
				if f.IsList() {
					continue
				}
				// The same entries in parts: a field that holds one
				// message, given many times with 16 entries each.
				// Decoding merges the parts into one message and joins
				// their lists, so a check that counts each part by
				// itself lets any number through (finding R2-GROUP-1 of
				// the second review: 255 parts of 4,096 entries).
				out = append(out, decodedFlood{name + " (in parts)." + in.path, func(n int) []byte {
					var raw []byte
					for ; n > 0; n -= min(n, 16) {
						raw = protowire.AppendBytes(protowire.AppendTag(raw, num, protowire.BytesType), in.build(min(n, 16)))
					}
					return raw
				}})
			}
		}
	}
	return out
}

// decodedCase is one message this node decodes from a peer: the size
// limit of its read and the check that runs on the bytes before they are
// decoded (nil: none).
type decodedCase struct {
	name  string
	who   string
	m     proto.Message
	max   int
	check func([]byte) error
}

const decodedReq, decodedResp = "request (any member)", "answer to this node's request"

// The messages about notes, as their readers in notes.go take them.
var decodedNotes = []decodedCase{
	{"NotePush", decodedReq, &pb.NotePush{}, notePushMsg, counted(&pb.NotePush{}, notePushEntries)},
	{"NoteAck", decodedResp, &pb.NoteAck{}, MaxNotesPerPush*(NoteIDLen+2) + 1024, counted(&pb.NoteAck{}, noteAckEntries)},
	{"NoteSyncRequest", decodedReq, &pb.NoteSyncRequest{}, noteSyncReqMsg, checkNoteSync},
	{"NoteSyncResponse", decodedResp, &pb.NoteSyncResponse{}, noteSyncRespMsg, counted(&pb.NoteSyncResponse{}, noteSyncRespEntries)},
}

// decodedSizes fills each message with the smallest entries of each of
// its repeated fields, as many as the size limit and the check before
// decoding let through, and measures what decoding allocates.
//
// What should hold: nothing a peer sends costs more than 16 times its
// size in memory before it is looked at. Below 2 MiB for one message the
// factor is written down and not judged: a reader and its stream cost
// more than that.
func decodedSizes(t *testing.T, cases []decodedCase) {
	for _, c := range cases {
		floods := decodedFloods(c.m.ProtoReflect().Descriptor(), 3)
		if len(floods) == 0 {
			t.Logf("%-28s no repeated field  [%s, at most %d bytes]", c.name, c.who, c.max)
		}
		for _, f := range floods {
			passes := func(n int) bool {
				raw := f.build(n)
				return len(raw) <= c.max && (c.check == nil || c.check(raw) == nil)
			}
			// The most entries that are let through.
			lo, hi := 0, c.max
			for lo < hi {
				mid := (lo + hi + 1) / 2
				if passes(mid) {
					lo = mid
				} else {
					hi = mid - 1
				}
			}
			raw := f.build(lo)
			m := c.m.ProtoReflect().New().Interface()
			var a, b runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&a)
			if err := proto.Unmarshal(raw, m); err != nil {
				t.Fatalf("%s, %s: %v", c.name, f.path, err)
			}
			runtime.ReadMemStats(&b)
			got := b.TotalAlloc - a.TotalAlloc
			times := float64(got) / float64(max(len(raw), 1))
			t.Logf("%-28s %-36s at most %6d entries in %8d bytes (limit %8d): %9d allocated, %5.1f times  [%s]",
				c.name, f.path, lo, len(raw), c.max, got, times, c.who)
			if times > 16 && got > 2<<20 {
				t.Errorf("%s: %d bytes with %s cost %d bytes when decoded, %.0f times their size, before any check", c.name, len(raw), f.path, got, times)
			}
		}
	}
}

// Every other message a node or a relay server reads from a stream, as
// its reader in protocols.go, host.go or relayserver.go takes it.
var decodedOthers = []decodedCase{
	{"JoinRequest", "request (anyone, while an invite is open)", &pb.JoinRequest{}, smallMsg, nil},
	{"JoinResponse", decodedResp, &pb.JoinResponse{}, group.MaxRosterBytes + 1024, nil},
	{"RosterSync", decodedReq + " and answer", &pb.RosterSync{}, group.MaxRosterBytes + 1024, group.CheckSync},
	{"RosterSync (confirmation)", decodedResp, &pb.RosterSync{}, smallMsg, group.CheckSync},
	{"RelayAuthRequest", "request to a relay server (anyone)", &pb.RelayAuthRequest{}, group.MaxMemberListBytes + 1024, nil},
	{"RelayAuthResponse", decodedResp, &pb.RelayAuthResponse{}, 4096, nil},
	{"CapsRequest", decodedReq, &pb.CapsRequest{}, smallMsg, counted(&pb.CapsRequest{}, capsWantEntries)},
	{"CapsResponse", decodedResp, &pb.CapsResponse{}, capsMsg, counted(&pb.CapsResponse{}, capsEntries)},
	{"InferRequest", decodedReq, &pb.InferRequest{}, 4<<20 + smallMsg, nil},
	{"InferFrame", decodedResp, &pb.InferFrame{}, frameMsg, nil},
	{"ManifestRequest", decodedReq, &pb.ManifestRequest{}, smallMsg, nil},
	{"ManifestResponse", decodedResp, &pb.ManifestResponse{}, manifest.MaxManifestBytes + smallMsg, counted(&pb.ManifestResponse{}, manifestSigEntries)},
	{"WeightsRequest", decodedReq, &pb.WeightsRequest{}, smallMsg, nil},
	{"WeightsResponse", decodedResp, &pb.WeightsResponse{}, manifest.MaxPieceTable + smallMsg, nil},
}

func TestSecurityReview_P2P_DecodedSizeOfEveryMessage(t *testing.T) {
	decodedSizes(t, decodedOthers)
	// Every message type of the wire format is in one of the two lists
	// or named here with the reason: a new message with a repeated
	// field does not go unmeasured.
	elsewhere := map[string]string{
		"Member":           "inside a roster; counted by group.verifyRoster before decoding",
		"Roster":           "counted by group.verifyRoster before decoding",
		"SignedRoster":     "holds the roster as bytes",
		"MemberList":       "counted by group.verifyMemberList before decoding",
		"SignedMemberList": "holds the list as bytes",
		"Invite":           "a token of at most 4,096 characters",
		"SignedInvite":     "a token of at most 4,096 characters",
		"RelayState":       "the relay server's own file",
		"RelayFloor":       "inside RelayState, the relay server's own file",
		"RosterDelta":      "inside RosterSync; counted by group.CheckSync",
		"ModelInfo":        "inside CapsResponse",
		"KnownPeer":        "inside CapsResponse",
		"InferHead":        "inside InferFrame",
		"InferError":       "inside InferFrame",
		"InferDone":        "inside InferFrame",
		"InferAccepted":    "inside InferFrame",
		"Signature":        "inside ManifestResponse",
		"Note":             "inside a SignedNote of at most 4 kB; no repeated field",
		"SignedNote":       "inside NotePush and NoteSyncResponse",
		"NoteOffer":        "inside NotePush",
	}
	listed := map[string]bool{}
	for _, c := range append(slices.Clone(decodedNotes), decodedOthers...) {
		listed[string(c.m.ProtoReflect().Descriptor().Name())] = true
	}
	msgs := (&pb.RosterSync{}).ProtoReflect().Descriptor().ParentFile().Messages()
	for i := 0; i < msgs.Len(); i++ {
		name := string(msgs.Get(i).Name())
		if !listed[name] && elsewhere[name] == "" {
			t.Errorf("message %s is in neither list of this test", name)
		}
	}
}

func TestSecurityReview_P2P_DecodedSizeOfNotesMessages(t *testing.T) {
	decodedSizes(t, decodedNotes)
}

// countEntries counts what decoding would make: for a message with
// entries at every depth the count is the number of entries.
func TestCountEntries(t *testing.T) {
	push := &pb.NotePush{
		Notes:  []*pb.SignedNote{{Note: []byte{1}}, {}, {Signature: []byte{2}}},
		Offers: []*pb.NoteOffer{{GroupId: "g", Ids: [][]byte{{1}, {2}, nil}}, {Ids: [][]byte{{3}}}},
	}
	raw, err := proto.Marshal(push)
	if err != nil {
		t.Fatal(err)
	}
	const entries = 3 + 2 + 3 + 1
	if err := counted(push, entries)(raw); err != nil {
		t.Fatalf("%d entries, limit %d: %v", entries, entries, err)
	}
	if err := counted(push, entries-1)(raw); err == nil {
		t.Fatalf("%d entries passed a limit of %d", entries, entries-1)
	}
	// Unknown fields and fields that are not repeated are not counted.
	raw = protowire.AppendVarint(protowire.AppendTag(raw, 99, protowire.VarintType), 7)
	raw = protowire.AppendBytes(protowire.AppendTag(raw, 98, protowire.BytesType), []byte("x"))
	if err := counted(push, entries)(raw); err != nil {
		t.Fatal(err)
	}
	// Bytes that are no message are refused.
	for _, bad := range [][]byte{{0x0a}, {0x0a, 0x05, 0x00}, {0x12, 0x02, 0x12, 0x05}, {0xff}} {
		if counted(push, 100)(bad) == nil {
			t.Fatalf("% x passed", bad)
		}
	}
	// Numbers packed into one field.
	varints := protowire.AppendBytes(nil, []byte{1, 0x80, 0x01, 2, 0xff, 0x7f})
	if n := packedEntries(protoreflect.Uint32Kind, varints); n != 4 {
		t.Fatalf("4 packed varints counted as %d", n)
	}
	if n := packedEntries(protoreflect.Fixed64Kind, protowire.AppendBytes(nil, make([]byte, 24))); n != 3 {
		t.Fatalf("3 packed fixed64 counted as %d", n)
	}
}

// checkNoteSync lets through what validSync lets through and nothing
// with too many IDs or an ID of another length; a full, valid request
// costs a few times its size.
func TestCheckNoteSync(t *testing.T) {
	ids := func(n, size int) [][]byte {
		out := make([][]byte, n)
		for i := range out {
			out[i] = make([]byte, size)
		}
		return out
	}
	for _, c := range []struct {
		name string
		req  *pb.NoteSyncRequest
		ok   bool
	}{
		{"empty", &pb.NoteSyncRequest{GroupId: "g"}, true},
		{"full", &pb.NoteSyncRequest{GroupId: "g", Have: ids(MaxNoteHaves, NoteIDLen), SinceUnixMs: 5}, true},
		{"one too many held", &pb.NoteSyncRequest{Have: ids(MaxNoteHaves+1, NoteIDLen)}, false},
		{"wanted", &pb.NoteSyncRequest{Want: ids(MaxNoteWants, NoteIDLen)}, true},
		{"one too many wanted", &pb.NoteSyncRequest{Want: ids(MaxNoteWants+1, NoteIDLen)}, false},
		{"a short ID held", &pb.NoteSyncRequest{Have: ids(1, NoteIDLen-1)}, false},
		{"an empty ID wanted", &pb.NoteSyncRequest{Want: ids(1, 0)}, false},
		{"a long ID wanted", &pb.NoteSyncRequest{Want: ids(1, NoteIDLen+1)}, false},
	} {
		raw, err := proto.Marshal(c.req)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNoteSync(raw); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
		if c.ok != validSync(c.req) {
			t.Errorf("%s: validSync says %v", c.name, !c.ok)
		}
		if c.name == "full" {
			if len(raw) > noteSyncReqMsg {
				t.Fatalf("a full request is %d bytes, above the limit of %d", len(raw), noteSyncReqMsg)
			}
			var a, b runtime.MemStats
			var m pb.NoteSyncRequest
			runtime.GC()
			runtime.ReadMemStats(&a)
			if err := proto.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			runtime.ReadMemStats(&b)
			got := b.TotalAlloc - a.TotalAlloc
			t.Logf("a full, valid sync request: %d bytes, %d allocated when decoded, %.1f times", len(raw), got, float64(got)/float64(len(raw)))
			if got > uint64(16*len(raw)) {
				t.Errorf("a full request of %d bytes cost %d bytes", len(raw), got)
			}
		}
	}
	if checkNoteSync([]byte{0x0a}) == nil || checkNoteSync([]byte{0x0a, 0x11, 0x00}) == nil {
		t.Error("bytes that are no message passed")
	}
}
