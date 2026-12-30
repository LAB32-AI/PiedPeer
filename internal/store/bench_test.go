package store

import (
	"crypto/sha256"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// Benchmarks of what a node asks of its database while it serves a group:
//
//	go test ./internal/store/ -run xxx -bench . -benchmem
//
// They use the database as a real node opens it (one connection, every
// commit forced to disk); the simulation uses a faster mode
// (ManyOnOneMachine), so it does not show the cost of a commit.

func benchStore(b *testing.B) *Store {
	b.Helper()
	s, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	return s
}

func noteID(i int) []byte {
	h := sha256.Sum256([]byte(fmt.Sprint("note", i)))
	return h[:16]
}

// benchRoom fills a group's room with n notes of 50 members, own of them
// written by this node, 2,000 notes to a batch.
func benchRoom(b *testing.B, s *Store, n, own int) {
	b.Helper()
	now := time.Now().UnixMilli()
	raw := make([]byte, 300)
	for i := 0; i < n; i += 2000 {
		var batch []Note
		for j := i; j < min(i+2000, n); j++ {
			batch = append(batch, Note{ID: noteID(j), Group: "g", Conv: RoomConv, Sender: fmt.Sprint("member", j%50),
				SentMs: now - int64(n-j), Text: "a message of ordinary length, about this long", Raw: raw, Mine: j < own})
		}
		if _, err := s.PutNotes(batch, 1<<30); err != nil {
			b.Fatal(err)
		}
	}
}

// A counter update is one transaction. A served piece of a model file
// costs two of them (Count and CountGroup), a served request three.
func BenchmarkCount(b *testing.B) {
	s := benchStore(b)
	add := map[string]int64{"pieces_sent": 1, "bytes_sent": 4 << 20}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.Count(add); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCountGroup(b *testing.B) {
	s := benchStore(b)
	add := map[string]int64{"pieces_sent": 1, "bytes_sent": 4 << 20}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.CountGroup("g", add); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAddServed(b *testing.B) {
	s := benchStore(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.AddServed("g", "peer", 1, 100); err != nil {
			b.Fatal(err)
		}
	}
}

// The same counter update in the mode the simulation uses: a commit is not
// forced to disk each time.
func BenchmarkCountNotForced(b *testing.B) {
	ManyOnOneMachine = true
	defer func() { ManyOnOneMachine = false }()
	s := benchStore(b)
	add := map[string]int64{"pieces_sent": 1, "bytes_sent": 4 << 20}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.Count(add); err != nil {
			b.Fatal(err)
		}
	}
}

// A read with nothing else going on, and the same read while another
// goroutine writes: there is one connection, so the read waits its turn.
func BenchmarkHasNote(b *testing.B) {
	s := benchStore(b)
	benchRoom(b, s, 20000, 0)
	b.Run("alone", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			s.HasNote(noteID(i % 40000))
		}
	})
	b.Run("while-writing", func(b *testing.B) {
		var stop atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; !stop.Load(); i++ {
				_ = s.Count(map[string]int64{"x": 1})
			}
		}()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s.HasNote(noteID(i % 40000))
		}
		b.StopTimer()
		stop.Store(true)
		<-done
	})
}

// What the node asks every 30 seconds for every link (UndeliveredNotes),
// once for all (WaitingNotes), what the control page asks for the messages
// view (NoteConvs), and what a room sync reads (RoomNotes).
func BenchmarkNoteQueries(b *testing.B) {
	for _, n := range []int{2000, 20000, 60000} {
		s := benchStore(b)
		benchRoom(b, s, n, 100)
		since := time.Now().Add(-30 * 24 * time.Hour).UnixMilli()
		// The 100 own notes are held by this member.
		var ids [][]byte
		for i := 0; i < 100; i++ {
			ids = append(ids, noteID(i))
		}
		if _, err := s.MarkNotesDelivered("g", ids, "link"); err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("UndeliveredNotes/room=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := s.UndeliveredNotes("g", "link", true, since, 64); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("WaitingNotes/room=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := s.WaitingNotes(since, 64); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("NoteConvs/room=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := s.NoteConvs("g"); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("RoomNoteIDs/room=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if ids, err := s.RoomNoteIDs("g", since); err != nil || len(ids) != n {
					b.Fatal(err, len(ids))
				}
			}
		})
		b.Run(fmt.Sprintf("RoomNotes/room=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				k := 0
				if err := s.RoomNotes("g", since, func(id, raw []byte, sender string) bool { k++; return true }); err != nil || k != n {
					b.Fatal(err, k)
				}
			}
		})
		// The other side of a room sync: the asking member's list of what
		// it holds is recorded, one statement per note.
		b.Run(fmt.Sprintf("MarkNotesDelivered/have=%d", n), func(b *testing.B) {
			all := make([][]byte, n)
			for i := range all {
				all[i] = noteID(i)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := s.MarkNotesDelivered("g", all, fmt.Sprint("peer", i)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The query plans of the note queries, printed with -v.
func TestNoteQueryPlans(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for name, q := range map[string]string{
		"UndeliveredNotes": `SELECT ` + noteCols + `, 0 FROM notes n INDEXED BY notes_mine WHERE n.group_id='g' AND n.mine=1 AND n.conv IN ('room', 'p') AND n.sent_ms > 0
			AND NOT EXISTS (SELECT 1 FROM note_delivery d WHERE d.id = n.id AND d.peer_id = 'p') ORDER BY n.sent_ms, n.id LIMIT 64`,
		"WaitingNotes": `SELECT DISTINCT n.group_id, n.conv FROM notes n WHERE n.mine=1 AND n.conv != 'room' AND n.sent_ms > 0
			AND NOT EXISTS (SELECT 1 FROM note_delivery d WHERE d.id = n.id AND d.peer_id = n.conv) LIMIT 64`,
		"ownNotes":          `SELECT 1 FROM notes WHERE mine=1 LIMIT 1`,
		"prune deliveries":  `DELETE FROM note_delivery WHERE id NOT IN (SELECT id FROM notes)`,
		"UsageTotals":       `SELECT group_id, peer_id, SUM(served_requests) FROM gusage GROUP BY group_id, peer_id`,
		"ServedTokensToday": `SELECT served_tokens FROM gusage WHERE group_id='g' AND peer_id='p' AND day='2026-12-26'`,
	} {
		rows, err := s.db.Query("EXPLAIN QUERY PLAN " + q)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				t.Fatal(err)
			}
			t.Logf("%-18s %s", name, detail)
		}
		rows.Close()
	}
}
