package p2p

import (
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Uploads through a relay get a part of the slots only, and a member that
// finds no slot is told a wait that grows with the number of members that
// wait, within its bounds.
func TestUploadSlots(t *testing.T) {
	u := newUploads(8, 0)
	p := func(i int) peer.ID { return peer.ID(string(rune('a' + i))) }
	// Through a relay a member gets one piece at a time.
	if _, ok := u.take(p(0), true); !ok {
		t.Fatal("the first relayed upload found no slot")
	}
	if _, ok := u.take(p(0), true); ok {
		t.Fatal("one member got two uploads through a relay at once")
	}
	for i := 1; i < u.relaySlots(); i++ {
		if _, ok := u.take(p(i), true); !ok {
			t.Fatalf("relayed upload %d found no slot", i)
		}
	}
	if _, ok := u.take(p(20), true); ok {
		t.Fatal("a third upload through a relay got a slot of 8")
	}
	// The other slots stay for members that are reached directly.
	for i := 0; i < 8-u.relaySlots(); i++ {
		if _, ok := u.take(p(30+i), false); !ok {
			t.Fatalf("direct upload %d found no slot", i)
		}
	}
	first, ok := u.take(p(50), false)
	if ok || first < busyWaitMin || first > busyWaitMax {
		t.Fatalf("with every slot taken: ok=%v, wait %s", ok, first)
	}
	// One piece takes 2 s here, and 40 members wait for 8 slots.
	u.release(p(30), false, 2*time.Second, true)
	if _, ok := u.take(p(30), false); !ok {
		t.Fatal("the slot that was given back is not free")
	}
	var wait time.Duration
	for i := 0; i < 40; i++ {
		wait, _ = u.take(p(60+i), false)
	}
	if wait <= first || wait > busyWaitMax {
		t.Fatalf("40 members wait and a piece takes 2 s: told to wait %s (one member: %s)", wait, first)
	}
	// Given back, relayed slots are free again.
	u.release(p(0), true, time.Second, true)
	if _, ok := u.take(p(21), true); !ok {
		t.Fatal("a relayed slot that was given back is not free")
	}
}
