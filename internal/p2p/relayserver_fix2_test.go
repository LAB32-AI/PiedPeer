package p2p

import (
	"testing"
	"time"
)

// R2-RELAY-4: the library's limit for the slots of one network operator
// (32) must not sit below the relay's own maximum.
func TestRelayResourcesFollowTheOptions(t *testing.T) {
	res := relayResources(RelayOptions{MaxReservations: 2048, MaxReservationsPerIP: 8, MaxCircuitsPerPeer: 128,
		ConnDuration: 30 * time.Minute, ConnData: 64 << 20})
	if res.MaxReservations != 2048 || res.MaxReservationsPerIP != 8 || res.MaxCircuits != 128 {
		t.Fatalf("slots %d, for one IP address %d, connections for one peer %d; want 2048, 8, 128",
			res.MaxReservations, res.MaxReservationsPerIP, res.MaxCircuits)
	}
	if res.MaxReservationsPerASN != res.MaxReservations {
		t.Fatalf("one network operator may have %d of %d slots, want all of them", res.MaxReservationsPerASN, res.MaxReservations)
	}
	if res.Limit == nil || res.Limit.Duration != 30*time.Minute || res.Limit.Data != 64<<20 {
		t.Fatalf("limits of a relayed connection: %+v", res.Limit)
	}
}
