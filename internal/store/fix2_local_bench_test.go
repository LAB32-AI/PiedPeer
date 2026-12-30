package store

import (
	"fmt"
	"testing"
	"time"
)

// What secure_delete and the checkpoint after a delete cost (R2-LOCAL-2):
//
//	go test ./internal/store/ -run xxx -bench 'PutNote|DeletePeers|ClearNotes' -benchtime 2000x
//
// PutNote/keep-all never deletes; PutNote/keep-200 drops the author's
// oldest note with every new one, as a full room does; DeletePeers and
// ClearNotes are followed by a checkpoint.
func BenchmarkPutNote(b *testing.B) {
	for _, c := range []struct {
		name string
		max  int
	}{{"keep-all", 1 << 30}, {"keep-200", 200}} {
		b.Run(c.name, func(b *testing.B) {
			s := benchStore(b)
			benchRoom(b, s, 2000, 0)
			now := time.Now().UnixMilli()
			raw := make([]byte, 300)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := s.PutNote(Note{ID: noteID(100000 + i), Group: "g", Conv: RoomConv, Sender: "member1",
					SentMs: now + int64(i), Text: "a message of ordinary length, about this long", Raw: raw}, c.max); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDeletePeers(b *testing.B) {
	s := benchStore(b)
	for i := 0; i < 200; i++ {
		if err := s.PutPeerAddrs(fmt.Sprint("12D3KooWMember", i), []string{"/ip4/192.0.2.1/tcp/4001", "/ip4/192.0.2.1/udp/4001/quic-v1"}); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprint("12D3KooWFormer", i)
		b.StopTimer()
		if err := s.PutPeerAddrs(id, []string{"/ip4/203.0.113.77/tcp/4001"}); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := s.DeletePeers([]string{id}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClearNotes(b *testing.B) {
	s := benchStore(b)
	benchRoom(b, s, 2000, 0)
	now := time.Now().UnixMilli()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conv := fmt.Sprint("member", i)
		b.StopTimer()
		var batch []Note
		for j := 0; j < 100; j++ {
			batch = append(batch, Note{ID: noteID(1000000 + i*100 + j), Group: "g", Conv: conv, Sender: conv,
				SentMs: now + int64(j), Text: "a message of ordinary length, about this long", Raw: make([]byte, 300)})
		}
		if _, err := s.PutNotes(batch, 1<<30); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err := s.ClearNotes("g", conv, now+1000); err != nil {
			b.Fatal(err)
		}
	}
}
