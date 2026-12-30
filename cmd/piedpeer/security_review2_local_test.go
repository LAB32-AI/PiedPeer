package main

import (
	"encoding/base64"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// rev2LocalToken builds a token the way group.CreateInvite does (the
// signature is 64 bytes of nothing: only the length matters here).
func rev2LocalToken(t *testing.T, addrs, relays []string) string {
	t.Helper()
	const owner = "12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"
	for i := range addrs {
		addrs[i] += "/p2p/" + owner
	}
	inv, err := proto.Marshal(&pb.Invite{GroupId: owner + ".0123456789abcdef", InviteId: make([]byte, 16), ExpiresUnix: 1798500000,
		MaxUses: 1, OwnerAddrs: addrs, GroupName: "Family", Relays: relays})
	if err != nil {
		t.Fatal(err)
	}
	tok, err := proto.Marshal(&pb.SignedInvite{Invite: inv, Signature: make([]byte, 64)})
	if err != nil {
		t.Fatal(err)
	}
	return "inv1." + base64.RawURLEncoding.EncodeToString(tok)
}

// R2-LOCAL-3. The fix of S24 teaches "group join" with the token pasted at
// a prompt. The terminal is left in its usual line mode, and on macOS a
// line of that mode holds 1,023 characters: what is pasted after them is
// dropped, the Enter key included, so the command waits for ever (measured
// on this computer with a pseudo-terminal, see the review report). Tokens
// of ordinary owners are longer than that: the owner's every listen
// address goes into the token (node.GroupInvite -> Host.Addrs), and the
// group's relays.
func TestSecurityReview2_LOCAL_OrdinaryTokensDoNotFitATerminalLine(t *testing.T) {
	const relay = "/dns4/relay.example.org/tcp/4802/p2p/12D3KooWRelayRelayRelayRelayRelayRelayRelayRelayRelayAb"
	const macLine = 1023
	for _, c := range []struct {
		name   string
		addrs  []string
		relays []string
	}{
		{"owner with loopback and one network, no relay",
			[]string{"/ip4/127.0.0.1/tcp/4801", "/ip4/127.0.0.1/udp/4801/quic-v1", "/ip4/192.168.1.23/tcp/4801", "/ip4/192.168.1.23/udp/4801/quic-v1"}, nil},
		{"owner with four IPv4 addresses (this computer has four), no relay",
			[]string{"/ip4/127.0.0.1/tcp/4801", "/ip4/127.0.0.1/udp/4801/quic-v1", "/ip4/192.168.1.23/tcp/4801", "/ip4/192.168.1.23/udp/4801/quic-v1",
				"/ip4/100.101.102.103/tcp/4801", "/ip4/100.101.102.103/udp/4801/quic-v1", "/ip4/192.168.64.1/tcp/4801", "/ip4/192.168.64.1/udp/4801/quic-v1"}, nil},
		{"owner with loopback and one network, two relays",
			[]string{"/ip4/127.0.0.1/tcp/4801", "/ip4/127.0.0.1/udp/4801/quic-v1", "/ip4/192.168.1.23/tcp/4801", "/ip4/192.168.1.23/udp/4801/quic-v1"},
			[]string{relay, strings.Replace(relay, "relay.", "relay2.", 1)}},
	} {
		// The one change to this test (R2-LOCAL-3 fix): it built the token
		// from every address the owner has, as CreateInvite did, without
		// calling it. CreateInvite now takes the addresses that InviteAddrs
		// chooses, and so does the test, or it would measure a token that
		// the node no longer makes. (The helper puts "/p2p/<owner>" back
		// at each address, which the node now leaves out: the real tokens
		// are shorter than the ones measured here.)
		tok := rev2LocalToken(t, group.InviteAddrs(c.addrs), c.relays)
		t.Logf("%s: token of %d characters", c.name, len(tok))
		if len(tok) > group.MaxTokenLen {
			t.Fatalf("%s: not a token", c.name)
		}
		if len(tok) > macLine {
			t.Errorf("%s: the token has %d characters, a terminal line on macOS takes %d", c.name, len(tok), macLine)
		}
	}
}

// What the user sees when a token was cut (Ctrl-D after the paste hung, or
// a paste cut some other way): joinToken passes the cut token on, and the
// node's answer does not say that the token is incomplete.
func TestSecurityReview2_LOCAL_ACutTokenGivesNoHint(t *testing.T) {
	tok := rev2LocalToken(t, []string{"/ip4/127.0.0.1/tcp/4801", "/ip4/127.0.0.1/udp/4801/quic-v1", "/ip4/192.168.1.23/tcp/4801", "/ip4/192.168.1.23/udp/4801/quic-v1",
		"/ip4/100.101.102.103/tcp/4801", "/ip4/100.101.102.103/udp/4801/quic-v1", "/ip4/192.168.64.1/tcp/4801", "/ip4/192.168.64.1/udp/4801/quic-v1"}, nil)
	for _, cut := range []int{1024, 1023, 1022, 1021} {
		got, err := joinToken(nil, strings.NewReader(tok[:cut]), nil)
		if err != nil || got != tok[:cut] {
			t.Fatalf("joinToken: %v", err)
		}
		_, _, perr := group.ParseInvite(got)
		t.Logf("token of %d characters cut at %d: %v", len(tok), cut, perr)
		if perr == nil {
			t.Errorf("a cut token was accepted")
		} else if strings.Contains(perr.Error(), "inv1.") || strings.Contains(perr.Error(), got[5:40]) {
			t.Errorf("the error holds a part of the token")
		}
	}
}
