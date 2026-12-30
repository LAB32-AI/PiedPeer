package group

import (
	"encoding/base64"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

const fix2LocalOwner = "12D3KooWQYhTNQdmr3ArTeUHRYzFg94BKyTkoWBDWez9kSCVe2Xo"

func TestInviteAddrs(t *testing.T) {
	p := "/p2p/" + fix2LocalOwner
	for _, c := range []struct {
		name     string
		in, want []string
	}{
		{"nothing", nil, nil},
		{"loopback goes when there is another address",
			[]string{"/ip4/127.0.0.1/tcp/4801" + p, "/ip4/127.0.0.1/udp/4801/quic-v1" + p, "/ip4/192.168.1.23/tcp/4801" + p, "/ip4/192.168.1.23/udp/4801/quic-v1" + p, "/ip6/::1/tcp/4801" + p},
			[]string{"/ip4/192.168.1.23/tcp/4801", "/ip4/192.168.1.23/udp/4801/quic-v1"}},
		{"loopback stays when it is all there is: two nodes on one computer",
			[]string{"/ip4/127.0.0.1/tcp/4801" + p, "/ip6/fe80::1/tcp/4801" + p, "/ip4/0.0.0.0/tcp/4801" + p},
			[]string{"/ip4/127.0.0.1/tcp/4801"}},
		{"each once, with or without the owner at the end",
			[]string{"/ip4/192.168.1.23/tcp/4801" + p, "/ip4/192.168.1.23/tcp/4801", "/ip4/192.168.1.23/tcp/4801" + p},
			[]string{"/ip4/192.168.1.23/tcp/4801"}},
		{"the first way to every address before the second ways",
			[]string{"/ip4/192.168.1.23/tcp/4801" + p, "/ip4/192.168.1.23/udp/4801/quic-v1" + p, "/ip4/100.101.102.103/tcp/4801" + p, "/ip4/100.101.102.103/udp/4801/quic-v1" + p,
				"/ip6/2001:db8::5/tcp/4801" + p, "/dns4/node.example.org/tcp/4801" + p},
			[]string{"/ip4/192.168.1.23/tcp/4801", "/ip4/100.101.102.103/tcp/4801", "/ip6/2001:db8::5/tcp/4801", "/dns4/node.example.org/tcp/4801",
				"/ip4/192.168.1.23/udp/4801/quic-v1", "/ip4/100.101.102.103/udp/4801/quic-v1"}},
		{"not through a relay, not link-local, not what is no address",
			[]string{"/ip4/203.0.113.9/tcp/4802/p2p/12D3KooWRelayRelayRelayRelayRelayRelayRelayRelayRelayAb/p2p-circuit" + p, "/ip6/fe80::1/tcp/4801" + p,
				"not an address", "", "/ip4/192.168.1.23/tcp/4801" + p},
			[]string{"/ip4/192.168.1.23/tcp/4801"}},
	} {
		if got := InviteAddrs(c.in); !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got %q\nwant %q", c.name, got, c.want)
		}
	}
	var many []string
	for i := 0; i < 20; i++ {
		many = append(many, "/ip4/10.0.0."+string(rune('1'+i%9))+"/tcp/"+string(rune('1'+i/9))+"000"+p)
	}
	if got := InviteAddrs(many); len(got) != maxInviteAddrs {
		t.Errorf("%d addresses of 20, want %d", len(got), maxInviteAddrs)
	}
}

// The tokens that CreateInvite makes fit a terminal line, the owner's
// addresses in them are those of InviteAddrs, and addresses are left out,
// last first, when the group's relays make the token long.
func TestInviteFitsATerminalLine(t *testing.T) {
	set, _ := newGroup(t)
	g, err := set.Create("Family", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	p := "/p2p/" + g.self.ID.String()
	var addrs []string
	for _, ip := range []string{"127.0.0.1", "192.168.1.23", "100.101.102.103", "192.168.64.1", "10.8.0.2", "172.16.5.4"} {
		addrs = append(addrs, "/ip4/"+ip+"/tcp/4801"+p, "/ip4/"+ip+"/udp/4801/quic-v1"+p)
	}
	invite := func() (string, *pb.Invite) {
		t.Helper()
		tok, _, err := g.CreateInvite(time.Hour, 1, addrs)
		if err != nil {
			t.Fatal(err)
		}
		_, inv, err := ParseInvite(tok)
		if err != nil {
			t.Fatal(err)
		}
		return tok, inv
	}
	tok, inv := invite()
	t.Logf("five networks, no relay: %d characters, %d addresses", len(tok), len(inv.OwnerAddrs))
	if len(tok) > inviteLine || !slices.Equal(inv.OwnerAddrs, InviteAddrs(addrs)) || len(inv.OwnerAddrs) != maxInviteAddrs {
		t.Errorf("token of %d characters with %q", len(tok), inv.OwnerAddrs)
	}
	var relays []string
	for i := 0; i < 4; i++ {
		relays = append(relays, "/dns4/relay"+string(rune('1'+i))+".example.org/tcp/4802/p2p/"+fix2LocalRelayID(t))
		if err := g.SetRelays(relays); err != nil {
			t.Fatal(err)
		}
		tok, inv = invite()
		t.Logf("five networks, %d relays: %d characters, %d addresses", i+1, len(tok), len(inv.OwnerAddrs))
		want := InviteAddrs(addrs)[:len(inv.OwnerAddrs)]
		if len(tok) > inviteLine || len(inv.OwnerAddrs) < minInviteAddrs || !slices.Equal(inv.OwnerAddrs, want) || len(inv.Relays) != i+1 {
			t.Errorf("%d relays: token of %d characters with %q", i+1, len(tok), inv.OwnerAddrs)
		}
	}
	if len(inv.OwnerAddrs) >= maxInviteAddrs {
		t.Error("no address was left out for four relays: the test does not reach the limit")
	}
}

func fix2LocalRelayID(t *testing.T) string {
	t.Helper()
	_, id := newGroup(t)
	return id.ID.String()
}

// A token made before this change (every address, loopback too, each
// with the owner at its end) is still read.
func TestOldInviteStillParses(t *testing.T) {
	set, _ := newGroup(t)
	g, err := set.Create("Family", "owner", nil)
	if err != nil {
		t.Fatal(err)
	}
	p := "/p2p/" + g.self.ID.String()
	var addrs []string
	for _, ip := range []string{"127.0.0.1", "192.168.1.23", "100.101.102.103", "192.168.64.1"} {
		addrs = append(addrs, "/ip4/"+ip+"/tcp/4801"+p, "/ip4/"+ip+"/udp/4801/quic-v1"+p)
	}
	raw, err := proto.Marshal(&pb.Invite{GroupId: g.id, InviteId: make([]byte, 16), ExpiresUnix: time.Now().Add(time.Hour).Unix(),
		MaxUses: 1, OwnerAddrs: addrs, GroupName: "Family"})
	if err != nil {
		t.Fatal(err)
	}
	sig, err := g.self.Sign(inviteDomain, raw)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := proto.Marshal(&pb.SignedInvite{Invite: raw, Signature: sig})
	tok := tokenPrefix + base64.RawURLEncoding.EncodeToString(b)
	_, inv, err := ParseInvite(tok)
	if err != nil || !slices.Equal(inv.OwnerAddrs, addrs) {
		t.Fatalf("an old token of %d characters: %v", len(tok), err)
	}
	if len(tok) <= 1023 || !strings.HasPrefix(tok, tokenPrefix) {
		t.Errorf("the old token has %d characters: the test should show one that did not fit", len(tok))
	}
}
