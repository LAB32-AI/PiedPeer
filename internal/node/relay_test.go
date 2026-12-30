package node

import (
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/engine"
)

// Alice and Bob cannot accept incoming connections (as behind strict NATs).
// They reach each other only through Rita's relay. Inference must work through the
// relay, and so must model files.
func TestInferenceThroughRelay(t *testing.T) {
	rita := newNode(t, "rita", 0, func(c *config.Config, o *Options) { c.P2P.RelayService = true })
	relayAddr := rita.Host.Addrs()[0]
	alice := newNode(t, "alice", 5*time.Millisecond, func(c *config.Config, o *Options) {
		c.P2P.Listen = nil // no listening address at all
		c.P2P.Relays = []string{relayAddr}
		o.ForcePrivate = true
	})
	// Bob is behind a NAT too, so neither side can dial the other directly.
	bob := newNode(t, "bob", 0, func(c *config.Config, o *Options) {
		c.P2P.Listen = nil
		c.P2P.Relays = []string{relayAddr}
		o.ForcePrivate = true
	})
	importModel(t, alice, "tiny", 64<<10, true)
	join(t, rita, alice)
	join(t, rita, bob)
	joined := time.Now()
	var aliceReserved time.Time

	// Alice's node retries its relay reservation every few seconds; the
	// first attempt was refused because she had not joined the group yet.
	deadline := time.Now().Add(60 * time.Second)
	for {
		bob.Host.ConnectMembers()
		c := bob.Host.H.Network().Connectedness(alice.ID.ID)
		if c == network.Connected || c == network.Limited {
			break
		}
		if hasCircuit(alice) && aliceReserved.IsZero() {
			aliceReserved = time.Now()
			t.Logf("alice got her relay reservation after %s", time.Since(joined).Round(100*time.Millisecond))
		}
		if time.Now().After(deadline) {
			t.Fatalf("bob could not reach alice through the relay; alice's addresses: %v", alice.Host.Addrs())
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("relayed connection established %s after both had joined", time.Since(joined).Round(100*time.Millisecond))
	if !bob.Host.IsRelayed(alice.ID.ID) {
		t.Fatal("expected bob's only path to alice to be through the relay")
	}
	for _, c := range bob.Host.H.Network().ConnsToPeer(alice.ID.ID) {
		t.Logf("bob -> alice via %s", c.RemoteMultiaddr())
	}

	// Token streaming through the relay.
	start := time.Now()
	res, out, err := chat(t, bob, "tiny", []byte(`{"model":"tiny","stream":true,"max_tokens":200,"messages":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if res.ServedBy != alice.ID.ID.String() || !strings.Contains(out, "tok199") || !strings.Contains(out, "[DONE]") {
		t.Fatalf("relayed stream: served by %s, %d bytes", res.ServedBy, len(out))
	}
	t.Logf("200 tokens (%d bytes) streamed through the relay in %s", len(out), time.Since(start).Round(time.Millisecond))

	// Cancel still reaches the serving node through the relay.
	res2, err := bob.Route(ctxT(t), RouteRequest{Model: "tiny", Endpoint: engine.ChatCompletions,
		Body: []byte(`{"model":"tiny","stream":true,"max_tokens":4000,"messages":[]}`)})
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	_, _ = res2.Body.Read(buf)
	res2.Body.Close()
	var id string
	for k := range alice.fakes {
		id = string(k)
	}
	waitFor(t, "alice to stop generating after a relayed cancel", func() bool { return alice.fake(id).Active.Load() == 0 })

	// Model files go through the relay as well. Until 2026-12-26 this was
	// refused by default and this test checked the refusal; the owner then
	// decided that a relay carries files when there is no direct path. The
	// refusal is still there for a node whose user switches it off: see
	// TestRelayedWeightsCanBeSwitchedOff.
	if err = bob.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatalf("weights through a relay: %v", err)
	}
	if !bob.Host.IsRelayed(alice.ID.ID) {
		t.Fatal("the download should have gone through the relay")
	}
	if rec, err := bob.Store.GetModel(id); err != nil || !rec.Complete {
		t.Fatalf("bob's copy is not complete: %v", err)
	}
}

// A relay only serves its own group.
func TestRelayRefusesStrangers(t *testing.T) {
	rita := newNode(t, "rita", 0, func(c *config.Config, o *Options) { c.P2P.RelayService = true })
	if err := rita.GroupCreate("friends"); err != nil {
		t.Fatal(err)
	}
	relayAddr := rita.Host.Addrs()[0]
	// Mallory configures Rita as her relay but is not in the group.
	mallory := newNode(t, "mallory", 0, func(c *config.Config, o *Options) {
		c.P2P.Listen = nil
		c.P2P.Relays = []string{relayAddr}
		o.ForcePrivate = true
	})
	time.Sleep(1500 * time.Millisecond)
	if n := len(rita.Host.H.Network().ConnsToPeer(mallory.ID.ID)); n != 0 {
		t.Fatalf("relay kept %d connection(s) to a stranger", n)
	}
	for _, a := range mallory.Host.Addrs() {
		if strings.Contains(a, "p2p-circuit") {
			t.Fatalf("a stranger got a relay reservation: %s", a)
		}
	}
}

func hasCircuit(n *testNode) bool {
	for _, a := range n.Host.Addrs() {
		if strings.Contains(a, "p2p-circuit") {
			return true
		}
	}
	return false
}
