package p2p

import (
	"testing"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// The place from which a room sync is answered (after_unix_ms, after_id)
// is a time and a note ID or neither, and goes with the list only. A
// request without it is valid as before.
func TestSyncPlaceIsChecked(t *testing.T) {
	id := make([]byte, NoteIDLen)
	salt := make([]byte, NoteSaltLen)
	for _, c := range []struct {
		name string
		req  *pb.NoteSyncRequest
		ok   bool
	}{
		{"no place", &pb.NoteSyncRequest{Have: [][]byte{id}}, true},
		{"place with the list", &pb.NoteSyncRequest{Have: [][]byte{id}, AfterUnixMs: 7, AfterId: id}, true},
		{"place at time 0", &pb.NoteSyncRequest{AfterId: id}, true},
		{"place with the list of some buckets", &pb.NoteSyncRequest{Salt: salt, Buckets: 16, Differ: []byte{1, 0}, AfterUnixMs: 7, AfterId: id}, true},
		{"time without ID", &pb.NoteSyncRequest{AfterUnixMs: 7}, false},
		{"short ID", &pb.NoteSyncRequest{AfterUnixMs: 7, AfterId: id[:8]}, false},
		{"long ID", &pb.NoteSyncRequest{AfterUnixMs: 7, AfterId: append(id, 0)}, false},
		{"place with a summary", &pb.NoteSyncRequest{Salt: salt, Buckets: 16, Prints: make([]byte, 16*NotePrintLen), AfterId: id}, false},
		{"place with notes by ID", &pb.NoteSyncRequest{Want: [][]byte{id}, AfterId: id}, false},
	} {
		if got := validSync(c.req); got != c.ok {
			t.Errorf("%s: valid=%v, want %v", c.name, got, c.ok)
		}
	}
}
