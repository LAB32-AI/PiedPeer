package store

import (
	"math"
	"testing"
	"time"
)

func TestCountersIgnoreNegativesAndCannotOverflow(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	add := func(m map[string]int64) {
		t.Helper()
		if err := s.Count(m); err != nil {
			t.Fatal(err)
		}
	}
	add(map[string]int64{"a": 5, "b": -7, "c": 0})
	add(map[string]int64{"a": 2, "b": math.MinInt64})
	// A hostile or broken source reports absurd numbers, repeatedly.
	add(map[string]int64{"big": math.MaxInt64})
	add(map[string]int64{"big": math.MaxInt64})
	add(map[string]int64{"big": 1})

	tot, err := s.CounterTotals()
	if err != nil {
		t.Fatal(err)
	}
	if tot["a"] != 7 || tot["b"] != 0 || tot["c"] != 0 || tot["big"] != MaxCounter {
		t.Fatalf("totals: %+v", tot)
	}
	days, err := s.CountersSince(time.Now().AddDate(0, 0, -1))
	if err != nil || len(days) != 1 {
		t.Fatalf("days: %v %+v", err, days)
	}
	for _, c := range days {
		if c["a"] != 7 || c["big"] != MaxCounter {
			t.Fatalf("today: %+v", c)
		}
		if _, ok := c["b"]; ok {
			t.Fatalf("a negative addition was stored: %+v", c)
		}
	}
	// One huge value on an earlier day must not break the totals of the others.
	if _, err := s.db.Exec(`INSERT INTO counters (day, k, n) VALUES ('2000-01-01','big',?), ('2000-01-01','a',1), ('2000-01-02','neg',-5)`, int64(math.MaxInt64)); err != nil {
		t.Fatal(err)
	}
	tot, err = s.CounterTotals()
	if err != nil || tot["big"] != MaxCounter || tot["a"] != 8 || tot["neg"] != 0 {
		t.Fatalf("totals with an old huge row: %v %+v", err, tot)
	}
}

// Reads go to connections beside the one that writes. They must see every
// write that has returned, and must not be able to write themselves.
func TestReadersSeeWritesAndCannotWrite(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.rd == s.db {
		t.Fatal("a real node's database has no connections for reading")
	}
	for i := 0; i < 200; i++ {
		id := []byte{byte(i), byte(i >> 8), 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}
		if s.HasNote(id) {
			t.Fatalf("note %d is there before it was written", i)
		}
		if _, err := s.PutNote(Note{ID: id, Group: "g", Conv: RoomConv, Sender: "p", SentMs: int64(i + 1), Text: "x", Raw: []byte("r"), Mine: i%2 == 0}, 1000); err != nil {
			t.Fatal(err)
		}
		if !s.HasNote(id) {
			t.Fatalf("note %d was written and a read right after does not see it", i)
		}
	}
	if _, err := s.rd.Exec(`DELETE FROM notes`); err == nil {
		t.Fatal("a connection for reading accepted a write")
	}
	if ids, err := s.RoomNoteIDs("g", 0); err != nil || len(ids) != 200 {
		t.Fatalf("room note IDs: %d, %v", len(ids), err)
	}
}

// Delivery is recorded for this node's own notes of the group only,
// whatever the member lists.
func TestDeliveryIsRecordedForOwnNotesOnly(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := func(b byte) []byte { return []byte{b, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14} }
	put := func(b byte, group string, mine bool) {
		if _, err := s.PutNote(Note{ID: id(b), Group: group, Conv: RoomConv, Sender: "p", SentMs: int64(b) + 1, Text: "x", Raw: []byte("r"), Mine: mine}, 1000); err != nil {
			t.Fatal(err)
		}
	}
	put(1, "g", true)
	put(2, "g", false)
	put(3, "other", true)
	changed, err := s.MarkNotesDelivered("g", [][]byte{id(1), id(2), id(3), id(9)}, "member")
	if err != nil || !changed {
		t.Fatalf("own note of the group: changed=%v err=%v", changed, err)
	}
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM note_delivery`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("%d deliveries recorded, want 1 (the own note of this group): %v", n, err)
	}
	if changed, _ := s.MarkNotesDelivered("g", [][]byte{id(1), id(2)}, "member"); changed {
		t.Fatal("the same delivery counted as new twice")
	}
	if pending, err := s.UndeliveredNotes("g", "member", true, 0, 10); err != nil || len(pending) != 0 {
		t.Fatalf("undelivered after delivery: %d, %v", len(pending), err)
	}
	if pending, err := s.UndeliveredNotes("g", "someone-else", true, 0, 10); err != nil || len(pending) != 1 {
		t.Fatalf("undelivered for a member that has nothing: %d, %v", len(pending), err)
	}
}

// Additions to the activity counters wait in memory and are written by a
// read, by the timer and when the database is closed.
func TestCountsAreWrittenLater(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if err := s.Count(map[string]int64{"a": 2}); err != nil {
			t.Fatal(err)
		}
		if err := s.CountGroup("g", map[string]int64{"a": 3, "skip": -1}); err != nil {
			t.Fatal(err)
		}
	}
	var rows int
	if err := s.db.QueryRow(`SELECT (SELECT COUNT(*) FROM counters) + (SELECT COUNT(*) FROM gcounters)`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("%d rows written before a read, the timer or Close", rows)
	}
	tot, err := s.CounterTotals()
	if err != nil || tot["a"] != 200 {
		t.Fatalf("totals after a read: %v %v", tot, err)
	}
	gt, err := s.GroupCounterTotals()
	if err != nil || gt["g"]["a"] != 300 || len(gt["g"]) != 1 {
		t.Fatalf("group totals after a read: %v %v", gt, err)
	}
	// What waits when the database is closed is written.
	if err := s.Count(map[string]int64{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if tot, _ := s.CounterTotals(); tot["a"] != 201 {
		t.Fatalf("after Close and Open: %v", tot)
	}
	// A counter stops at MaxCounter, also while it waits.
	_ = s.Count(map[string]int64{"big": MaxCounter})
	_ = s.Count(map[string]int64{"big": MaxCounter})
	if tot, _ := s.CounterTotals(); tot["big"] != MaxCounter {
		t.Fatalf("big: %d", tot["big"])
	}
}

// Deleting a conversation sets "deleted up to" to the time of deleting,
// not to the time of a note dated ahead: what is written afterwards is
// stored. The deleted notes do not come back, the ones dated ahead
// neither (finding S13 of the security review).
func TestDeletedNotesDatedAheadStayDeleted(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	note := func(b byte, sent int64) Note {
		return Note{ID: []byte{b, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, Group: "g", Conv: RoomConv, Sender: "p", SentMs: sent, Text: "x", Raw: []byte("r")}
	}
	put := func(n Note) int {
		st, err := s.PutNotes([]Note{n}, 1000)
		if err != nil {
			t.Fatal(err)
		}
		return st[0]
	}
	gone := func() (n int) {
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM note_gone`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	const now = 1_000_000
	old, same, ahead := note(1, now-10), note(2, now), note(3, now+600_000)
	if put(old) != NoteNew || put(same) != NoteNew || put(ahead) != NoteNew {
		t.Fatal("notes not stored")
	}
	if err := s.ClearNotes("g", RoomConv, now); err != nil {
		t.Fatal(err)
	}
	if got := s.NotesClearedMs("g", RoomConv); got != now-1 {
		t.Fatalf("deleted up to %d, want everything before the time of deleting %d", got, now)
	}
	if put(old) != NoteRefused {
		t.Error("a deleted note came back")
	}
	if put(same) != NoteRefused {
		t.Error("a deleted note dated at the moment of deleting came back")
	}
	if put(ahead) != NoteRefused {
		t.Error("a deleted note dated ahead came back")
	}
	if put(note(4, now)) != NoteNew || put(note(5, now+5)) != NoteNew {
		t.Error("a note written after the deletion was not stored")
	}
	// The deleted notes dated ahead are named as held, so that members do
	// not send them again: the two new notes and those two.
	if ids, err := s.RoomNoteIDs("g", s.NotesClearedMs("g", RoomConv)); err != nil || len(ids) != 4 {
		t.Errorf("%d notes named as held, want 4: %v", len(ids), err)
	}
	// A second deletion before the note's time keeps it out; one after
	// its time covers it, and its ID is no longer needed.
	if err := s.ClearNotes("g", RoomConv, now+100); err != nil {
		t.Fatal(err)
	}
	if put(ahead) != NoteRefused {
		t.Error("a deleted note dated ahead came back after a second deletion")
	}
	if err := s.ClearNotes("g", RoomConv, now+700_000); err != nil {
		t.Fatal(err)
	}
	if n := gone(); n != 0 {
		t.Errorf("%d notes still remembered by ID after a deletion that covers them", n)
	}
	if put(ahead) != NoteRefused {
		t.Error("a deleted note came back once the time of deleting covers it")
	}
	// IDs of notes older than notes are kept are forgotten, and a
	// group's IDs go with the group's notes.
	if put(note(6, now+900_000)) != NoteNew {
		t.Fatal("note not stored")
	}
	if err := s.ClearNotes("g", RoomConv, now+800_000); err != nil {
		t.Fatal(err)
	}
	if n := gone(); n != 1 {
		t.Fatalf("%d notes remembered by ID, want 1", n)
	}
	if _, err := s.PruneOldNotes(now + 900_001); err != nil {
		t.Fatal(err)
	}
	if n := gone(); n != 0 {
		t.Errorf("%d notes remembered by ID that are older than notes are kept", n)
	}
	if put(note(7, now+2_000_000)) != NoteNew {
		t.Fatal("note not stored")
	}
	if err := s.ClearNotes("g", RoomConv, now+1_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResetGroupNotes("g", "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if n := gone(); n != 0 {
		t.Errorf("%d notes remembered by ID for a group whose notes were reset", n)
	}
}

// The room is handed out in the order of time, then ID, and can be read
// on from any place in that order: also from the middle of one moment,
// and from the place of a note that is not stored.
func TestRoomNotesFromAPlace(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id := func(b byte) []byte { return []byte{b, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14} }
	// Three notes of one moment, one before and one after.
	for _, n := range []struct {
		b    byte
		sent int64
	}{{9, 100}, {5, 200}, {3, 200}, {7, 200}, {1, 300}} {
		if _, err := s.PutNote(Note{ID: id(n.b), Group: "g", Conv: RoomConv, Sender: "p", SentMs: n.sent, Text: "x", Raw: []byte{n.b}}, 1000); err != nil {
			t.Fatal(err)
		}
	}
	read := func(since int64, after NotePlace) (out []byte) {
		if err := s.RoomNotesAfter("g", since, after, func(id, _ []byte, _ string) bool { out = append(out, id[0]); return true }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	byID := func(since int64, after NotePlace) (out []byte) {
		all := [][]byte{id(9), id(3), id(5), id(7), id(1), id(2)}
		if err := s.RoomNotesByID("g", since, after, all, func(raw []byte, _ string) bool { out = append(out, raw[0]); return true }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for _, c := range []struct {
		since int64
		after NotePlace
		want  string
	}{
		{0, NotePlace{}, "\x09\x03\x05\x07\x01"},
		{100, NotePlace{}, "\x03\x05\x07\x01"},
		{0, NotePlace{Ms: 100, ID: id(9)}, "\x03\x05\x07\x01"},
		{0, NotePlace{Ms: 200, ID: id(3)}, "\x05\x07\x01"},
		{0, NotePlace{Ms: 200, ID: id(4)}, "\x05\x07\x01"}, // a note that is not stored
		{0, NotePlace{Ms: 200, ID: id(7)}, "\x01"},
		{0, NotePlace{Ms: 300, ID: id(1)}, ""},
		{250, NotePlace{Ms: 200, ID: id(3)}, "\x01"}, // the later of the two counts
		{-5, NotePlace{Ms: -9, ID: id(3)}, "\x09\x03\x05\x07\x01"},
	} {
		if got := string(read(c.since, c.after)); got != c.want {
			t.Errorf("since %d, after %d/%d: read %q, want %q", c.since, c.after.Ms, c.after.ID[:min(1, len(c.after.ID))], got, c.want)
		}
		if got := string(byID(c.since, c.after)); got != c.want {
			t.Errorf("since %d, after %d/%d: read by ID %q, want %q", c.since, c.after.Ms, c.after.ID[:min(1, len(c.after.ID))], got, c.want)
		}
	}
}
