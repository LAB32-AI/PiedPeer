package node

import (
	"testing"
	"time"

	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	circuitproto "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/proto"
	"github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/util"
	"github.com/multiformats/go-varint"
	"google.golang.org/protobuf/proto"
)

// fix2RelayRaw sends raw to the relay on a new stream of a source on no
// member list and returns the status the relay answers and how long the
// answer took.
func fix2RelayRaw(t *testing.T, relayAddrs []string, raw []byte) (st pbv2.Status, after time.Duration) {
	t.Helper()
	stranger, relayID := reviewRelayStranger(t, relayAddrs)
	s, err := stranger.NewStream(ctxT(t), relayID, circuitproto.ProtoIDv2Hop)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Reset()
	start := time.Now()
	if _, err := s.Write(raw); err != nil {
		t.Fatal(err)
	}
	_ = s.SetReadDeadline(time.Now().Add(30 * time.Second))
	var resp pbv2.HopMessage
	rd := util.NewDelimitedReader(s, 4096)
	defer rd.Close()
	if err := rd.ReadMsg(&resp); err != nil {
		t.Fatalf("no answer from the relay: %v", err)
	}
	return resp.GetStatus(), time.Since(start)
}

func fix2RelayFrame(t *testing.T, msg *pbv2.HopMessage) []byte {
	t.Helper()
	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return append(varint.ToUvarint(uint64(len(body))), body...)
}

// R2-RELAY-1: a stream of a source on no member list reaches the library
// only with one whole request that the relay has read. Everything else is
// answered by the relay itself, with the status the library gives.
func TestRelayAnswersUnlistedSourcesItself(t *testing.T) {
	alice := newNode(t, "alice", 0, natted)
	rs, relayAddrs := reviewRelayWithDefaults(t, alice.ID.ID.String())
	if err := alice.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	if err := alice.GroupRelayAdd(relayAddrs); err != nil {
		t.Fatal(err)
	}
	waitLong(t, "the relay to serve alice", func() bool { return rs.Serves(alice.ID.ID) })
	connect := fix2RelayFrame(t, &pbv2.HopMessage{Type: pbv2.HopMessage_CONNECT.Enum(), Peer: &pbv2.Peer{Id: []byte(alice.ID.ID)}})
	other, _ := reviewRelayStranger(t, relayAddrs)

	for _, c := range []struct {
		name string
		raw  []byte
		want pbv2.Status
		wait bool // the relay waits for the rest first
	}{
		{"half a request", connect[:len(connect)/2], pbv2.Status_MALFORMED_MESSAGE, true},
		{"a request longer than 4 KiB", varint.ToUvarint(4097), pbv2.Status_MALFORMED_MESSAGE, false},
		{"a request that is no message", []byte{3, 0xff, 0xff, 0xff}, pbv2.Status_MALFORMED_MESSAGE, false},
		{"a connection to nobody", fix2RelayFrame(t, &pbv2.HopMessage{Type: pbv2.HopMessage_CONNECT.Enum(), Peer: &pbv2.Peer{Id: []byte("x")}}),
			pbv2.Status_MALFORMED_MESSAGE, false},
		{"a connection to a peer the relay does not serve", fix2RelayFrame(t, &pbv2.HopMessage{Type: pbv2.HopMessage_CONNECT.Enum(), Peer: &pbv2.Peer{Id: []byte(other.ID())}}),
			pbv2.Status_PERMISSION_DENIED, false},
		{"a slot for itself", fix2RelayFrame(t, &pbv2.HopMessage{Type: pbv2.HopMessage_RESERVE.Enum()}), pbv2.Status_PERMISSION_DENIED, false},
		{"an answer instead of a request", fix2RelayFrame(t, &pbv2.HopMessage{Type: pbv2.HopMessage_STATUS.Enum()}), pbv2.Status_MALFORMED_MESSAGE, false},
	} {
		st, after := fix2RelayRaw(t, relayAddrs, c.raw)
		if st != c.want {
			t.Errorf("%s: answered %v, want %v", c.name, st, c.want)
		}
		if c.wait && (after < 5*time.Second || after > 25*time.Second) {
			t.Errorf("%s: answered after %v, want about 10 s", c.name, after.Round(time.Second))
		}
		if !c.wait && after > 5*time.Second {
			t.Errorf("%s: answered after %v, want at once", c.name, after.Round(time.Second))
		}
	}
	if n := rs.UnlistedTo(alice.ID.ID); n != 0 {
		t.Errorf("%d connections to alice are counted, want 0", n)
	}
}
